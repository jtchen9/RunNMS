"""Assumption-based beacon normalization for AX210 monitor-survey summaries.

Raw observations are preserved. Never use SSID to identify an AP, never fill a
missing receive chain, and never infer a legacy rate-code mapping from row order.
"""
import copy
import math
from pathlib import Path
import json
import re

from tools.ap_txpower import digest, load_snapshot, require

ROOT = Path(__file__).resolve().parents[1]
DBM_STATS = ('mean_power_dbm', 'median_dbm', 'min_dbm', 'max_dbm')
RATES = {'CCK': {1, 2, 5.5, 11}, 'OFDM': {6, 9, 12, 18, 24, 36, 48, 54}}


def number(value):
    if isinstance(value, bool) or value in ('', None):
        return None
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def mac(value):
    value = str(value or '').lower()
    require(re.fullmatch(r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', value), 'Invalid BSSID')
    return value


class BeaconCatalog:
    def __init__(self, directory=None):
        self.directory = Path(directory or ROOT / 'data/ap_txpower')
        self.snapshots = {}
        self.bindings = {}
        self.profiles = {}
        for path in sorted(self.directory.glob('AP[1-6].json')):
            snapshot = load_snapshot(path)
            ap = snapshot['document']['ap_id']
            require(path.stem == ap, 'Snapshot filename/AP identity mismatch')
            self.snapshots[ap] = snapshot
            for radio in snapshot['radios']:
                for interface in radio['interfaces']:
                    if interface['type'] == 'AP':
                        self.add(ap, interface['mac'], snapshot, radio, 'direct_snapshot')
        require(self.snapshots, 'No AP snapshots installed')
        path = self.directory / 'shared_assignments.json'
        self.assignments = json.loads(path.read_text()) if path.exists() else {'schema_version': 1, 'assignments': []}
        require(self.assignments.get('schema_version') == 1, 'Unknown assignment schema')
        for assignment in self.assignments['assignments']:
            ap = assignment['ap_id']
            if ap in self.snapshots:
                continue  # A direct export always supersedes a shared reference.
            require(assignment.get('assume_same_configuration') is True,
                    'Shared AP assignment requires explicit configuration assumption')
            source = self.snapshots[assignment['reference_ap']]
            require(source['document']['role'] == assignment['role'], 'Shared reference role mismatch')
            for binding in assignment['radios']:
                matches = [r for r in source['radios'] if r['primary_mhz'] == binding['primary_mhz']]
                require(len(matches) == 1, 'Shared reference frequency changed; review assignment')
                radio = matches[0]
                require(all(i['width_mhz'] == binding['width_mhz'] and
                            i['center1_mhz'] == binding['center1_mhz'] for i in radio['interfaces']),
                        'Shared reference channel configuration changed; review assignment')
                for bssid in binding['bssids']:
                    self.add(ap, bssid, source, radio, 'shared_reference_assumption')

    def add(self, ap, bssid, snapshot, radio, provenance):
        bssid = mac(bssid)
        require(bssid not in self.bindings, 'BSSID assigned more than once')
        legacy = [r for r in radio['rows'] if r['preamble'] in RATES]
        # Deduplicate values only. Each binding still retains its own context.
        values = {'band': radio['band'], 'assumed_tx_chains': 4,
                  'rows': [{'preamble': r['preamble'], 'rate_code': r['rate_code'],
                            'per_chain_target_dbm': r['target_dbm_by_chain_count'][3]} for r in legacy]}
        profile = digest(values)
        self.profiles[profile] = values
        self.bindings[bssid] = {'ap_id': ap, 'snapshot': snapshot, 'radio': radio,
                                'beacon_lut_id': profile, 'provenance': provenance}

    def lookup(self, entry, *, controller_primaries=()):
        if entry.get('exclusion'):
            return None, 'excluded_raw_frame'
        if number(entry.get('subtype')) != 8:
            return None, 'not_beacon'
        if entry.get('phy') != 'legacy':
            return None, 'unsupported_beacon_phy'
        bssid = str(entry.get('bssid', '')).lower()
        transmitter = str(entry.get('transmitter') or bssid).lower()
        binding = self.bindings.get(transmitter)
        if not binding:
            return None, 'unknown_bssid'
        radio = binding['radio']
        if transmitter != bssid:
            index = entry.get('mbssid_index')
            indicator = entry.get('mbssid_max_indicator')
            if (type(indicator) is not int or not 1 <= indicator <= 8
                    or type(index) is not int or not 1 <= index < 1 << indicator):
                return None, 'mbssid_binding_mismatch'
            address = int(transmitter.replace(':', ''), 16)
            mask = (1 << indicator) - 1
            derived = ((address & ~mask) | ((address + index) & mask)).to_bytes(6, 'big').hex(':')
            advertised = self.bindings.get(bssid)
            if bssid != derived or (advertised is not None
                    and (advertised['ap_id'] != binding['ap_id'] or advertised['radio'] is not radio)):
                return None, 'mbssid_binding_mismatch'
        measured_primary = number(entry.get('reported_frequency_mhz'))
        profile_primary = number(entry.get('profile_primary_mhz'))
        table_primary = radio['primary_mhz']
        configuration_check = 'primary_frequency_checked_other_settings_assumed_unchanged'
        if measured_primary != table_primary or profile_primary != table_primary:
            interface = radio['interfaces'][0]
            width, center = interface['width_mhz'], interface['center1_mhz']
            subchannels = range(center - width // 2 + 10, center + width // 2, 20)
            if not (radio['band'] == '5G' and measured_primary == profile_primary
                    and measured_primary in controller_primaries
                    and number(entry.get('profile_width_mhz')) == 20
                    and measured_primary in subchannels and table_primary in subchannels):
                return None, 'primary_frequency_mismatch'
            configuration_check = 'controller_primary_same_table_block_target_assumed_unchanged'
        rate = number(entry.get('legacy_rate_mbps'))
        family = next((name for name, rates in RATES.items() if rate in rates), None)
        if not family or (family == 'CCK' and radio['band'] != '2.4G'):
            return None, 'unsupported_legacy_rate'
        rows = [r for r in radio['rows'] if r['preamble'] == family]
        values = {r['target_dbm_by_chain_count'][3] for r in rows}
        # Current beacon families have identical four-chain values at every
        # legacy rate. If a future table differs, demand a verified rate-code
        # mapping rather than incorrectly treating firmware code 0 as 6 Mbps.
        if len(values) != 1 or None in values:
            return None, 'rate_code_mapping_required'
        snapshot = binding['snapshot']
        if snapshot['document']['metadata']['configured_uci_txpower'].strip():
            return None, 'configured_power_limit_requires_review'
        per_chain = next(iter(values))
        return {'ap_id': binding['ap_id'], 'band': radio['band'], 'family': family,
                'transmitter_bssid': transmitter, 'advertised_bssid': bssid,
                'selection': 'uniform_four_chain_target_across_legacy_family',
                'candidate_rate_codes': [r['rate_code'] for r in rows],
                'assumed_tx_chains': 4, 'target_per_chain_dbm': per_chain,
                'assumed_total_target_dbm': per_chain + 10 * math.log10(4),
                'beacon_lut_id': binding['beacon_lut_id'],
                'source_ap': snapshot['document']['ap_id'],
                'source_snapshot_id': snapshot['snapshot_id'],
                'source_profile_id': snapshot['profile_id'],
                'source_captured_at_utc': snapshot['document']['captured_at_utc'],
                'assignment_provenance': binding['provenance'],
                'ap_configured_width_mhz': radio['interfaces'][0]['width_mhz'],
                'configuration_check': configuration_check,
                'measured_primary_mhz': measured_primary,
                'table_primary_mhz': table_primary,
                'power_basis': 'aggregate_target_not_measured_power_or_verified_eirp'}, ''


def shifted(stats, offset):
    require(isinstance(stats, dict), 'Missing per-chain statistics')
    result = copy.deepcopy(stats)
    count = number(stats.get('samples'))
    require(count is not None and count >= 0 and count.is_integer(), 'Invalid sample count')
    for key in DBM_STATS:
        value = number(stats.get(key))
        require(stats.get(key) is None or value is not None, 'Invalid RSSI statistic')
        require(count > 0 or value is None, 'RSSI present with zero samples')
        result[key] = value + offset if value is not None else None
    return result


def normalize_measurements(measurements, catalog, reference_total_dbm=20.0, *, controller_primaries=()):
    require(measurements.get('schema') == 'ax210-monitor-survey-1', 'Unsupported survey schema')
    require(measurements.get('normalization_applied') is False, 'Input must be raw measurements')
    reference = number(reference_total_dbm)
    require(reference is not None, 'Invalid reference transmit power')
    output = copy.deepcopy(measurements)
    output['schema'] = 'ax210-normalized-beacon-survey-1'
    counts = {}
    for row in output['entries']:
        if controller_primaries:
            target, reason = catalog.lookup(row, controller_primaries=controller_primaries)
        else:
            target, reason = catalog.lookup(row)
        status = reason or 'normalized'
        counts[status] = counts.get(status, 0) + 1
        row['normalization'] = {'status': status}
        row['normalized_rssi_0'] = row['normalized_rssi_1'] = None
        row['gain_0_db'] = row['gain_1_db'] = None
        if target:
            offset = reference - target['assumed_total_target_dbm']
            row['normalization'].update(target, reference_total_dbm=reference, offset_db=offset)
            for chain in (0, 1):
                stats = row[f'rssi_{chain}']
                row[f'normalized_rssi_{chain}'] = shifted(stats, offset)
                row[f'gain_{chain}_db'] = {key.removesuffix('_dbm') + '_db':
                    (number(stats.get(key)) - target['assumed_total_target_dbm']
                     if number(stats.get(key)) is not None else None) for key in DBM_STATS}
    output['normalization_applied'] = bool(counts.get('normalized'))
    output['normalization_summary'] = {'counts': counts, 'reference_total_dbm': reference,
        'formula': 'normalized_rssi_dbm = raw_rssi_dbm + reference_total_dbm - assumed_total_target_dbm',
        'assumptions': ['four active beacon transmit chains', 'per-chain firmware target semantics inferred',
                        'AP configuration unchanged from snapshot or explicit shared assignment',
                        'no unreported runtime power reduction'],
        'missing_policy': 'preserve null; never replace one receive chain with the other or scalar RSSI'}
    return output
