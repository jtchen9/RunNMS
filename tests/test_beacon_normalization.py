import copy
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools.ap_power_normalization import BeaconCatalog, normalize_measurements
from tools.normalize_monitor_survey import normalize_archive


def stats(value):
    return {'samples': 0 if value is None else 3, 'mean_power_dbm': value,
            'median_dbm': value, 'min_dbm': value, 'max_dbm': value,
            'std_db': None if value is None else 1.0}


def entry(freq=6115, bssid='ac:91:9b:ff:f8:d0'):
    return {'bssid': bssid, 'subtype': 8, 'phy': 'legacy', 'legacy_rate_mbps': 6,
            'reported_frequency_mhz': freq, 'profile_primary_mhz': freq,
            'profile_width_mhz': 160, 'rssi_0': stats(-56), 'rssi_1': stats(None)}


def measurements(row=None):
    return {'schema': 'ax210-monitor-survey-1', 'normalization_applied': False,
            'entries': [row or entry()], 'errors': [], 'counts': {}}


class BeaconNormalizationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.tables = self.root / 'tables'
        shutil.copytree(ROOT / 'data/ap_txpower', self.tables,
                        ignore=shutil.ignore_patterns('history', 'incoming'))
        self.catalog = BeaconCatalog(self.tables)

    def test_three_shared_luts_and_six_ap_assignments(self):
        self.assertEqual(len(self.catalog.profiles), 3)
        self.assertEqual({b['ap_id'] for b in self.catalog.bindings.values()},
                         {'AP1','AP2','AP3','AP4','AP5','AP6'})
        for radio in self.catalog.snapshots['AP2']['radios']:
            for ap in ('AP4','AP5','AP6'):
                other = next(r for r in self.catalog.snapshots[ap]['radios'] if r['band']==radio['band'])
                if radio['band']=='6G':
                    self.assertNotEqual(radio['rows'], other['rows'])

    def test_formula_raw_preservation_and_missing_chain(self):
        raw=measurements(); before=copy.deepcopy(raw)
        output=normalize_measurements(raw,self.catalog)
        row=output['entries'][0]
        total=3.75+10*math.log10(4)
        self.assertAlmostEqual(row['normalized_rssi_0']['mean_power_dbm'],-56+20-total)
        self.assertAlmostEqual(row['gain_0_db']['mean_power_db'],-56-total)
        self.assertIsNone(row['normalized_rssi_1']['mean_power_dbm'])
        self.assertEqual(row['normalized_rssi_1']['samples'],0)
        self.assertEqual(row['normalized_rssi_0']['std_db'],1)
        self.assertEqual(row['rssi_0'],before['entries'][0]['rssi_0'])
        self.assertEqual(raw,before)

    def test_all_bands_and_reference_change(self):
        cases=[(2412,'ae:91:9b:ff:fb:ce',1,23.5),(5180,'ae:91:9b:ff:fa:d0',6,18.25),
               (6115,'ac:91:9b:ff:f8:d0',6,3.75)]
        for freq,bssid,rate,target in cases:
            row=entry(freq,bssid);row['legacy_rate_mbps']=rate
            a=normalize_measurements(measurements(row),self.catalog,20)['entries'][0]
            b=normalize_measurements(measurements(row),self.catalog,30)['entries'][0]
            self.assertEqual(a['normalization']['target_per_chain_dbm'],target)
            self.assertAlmostEqual(b['normalized_rssi_0']['median_dbm']-a['normalized_rssi_0']['median_dbm'],10)
            self.assertEqual(a['gain_0_db'],b['gain_0_db'])

    def test_rejection_reasons_preserve_raw(self):
        cases=[({'bssid':'00:00:00:00:00:01'},'unknown_bssid'),
               ({'subtype':5},'not_beacon'),({'phy':'HE'},'unsupported_beacon_phy'),
               ({'reported_frequency_mhz':6135},'primary_frequency_mismatch'),
               ({'legacy_rate_mbps':7},'unsupported_legacy_rate')]
        for update,reason in cases:
            row=entry();row.update(update)
            out=normalize_measurements(measurements(row),self.catalog)['entries'][0]
            self.assertEqual(out['normalization']['status'],reason)
            self.assertIsNone(out['normalized_rssi_0'])
            self.assertEqual(out['rssi_0'],row['rssi_0'])

    def test_rate_dependent_family_requires_mapping(self):
        row=entry(2412,'ae:91:9b:ff:fb:ce')
        self.assertEqual(normalize_measurements(measurements(row),self.catalog)['entries'][0]
                         ['normalization']['status'],'rate_code_mapping_required')

    def test_caps_and_double_normalization(self):
        target=self.catalog.bindings['ac:91:9b:ff:f8:d0']
        target['snapshot']['document']['metadata']['configured_uci_txpower']='wireless.radio0.txpower=10'
        self.assertEqual(normalize_measurements(measurements(),self.catalog)['entries'][0]
                         ['normalization']['status'],'configured_power_limit_requires_review')
        raw=measurements();raw['normalization_applied']=True
        with self.assertRaises(ValueError): normalize_measurements(raw,self.catalog)

    def test_shared_reference_explicit_and_direct_export_overrides(self):
        row=entry(bssid='ac:91:9b:ff:f9:60')
        result=normalize_measurements(measurements(row),self.catalog)['entries'][0]['normalization']
        self.assertEqual(result['ap_id'],'AP3')
        self.assertEqual(result['source_ap'],'AP2')
        self.assertEqual(result['assignment_provenance'],'shared_reference_assumption')
        doc=copy.deepcopy(self.catalog.snapshots['AP2']['document'])
        doc['ap_id']='AP3'
        # A simulated direct export with its own MAC associations supersedes alias.
        doc['metadata']['hostname']='prplOS-fff958.lan'
        doc['metadata']['iw_dev']=doc['metadata']['iw_dev'].replace('ac:91:9b:ff:f8:d0','ac:91:9b:ff:f9:60')
        (self.tables/'AP3.json').write_text(json.dumps(doc))
        # Avoid duplicate other-band AP2 fixture BSSIDs in this simulated export.
        (self.tables/'AP2.json').unlink()
        assignments=json.loads((self.tables/'shared_assignments.json').read_text())
        assignments['assignments']=[a for a in assignments['assignments'] if a['ap_id']=='AP3']
        (self.tables/'shared_assignments.json').write_text(json.dumps(assignments))
        result=normalize_measurements(measurements(row),BeaconCatalog(self.tables))['entries'][0]['normalization']
        self.assertEqual(result['source_ap'],'AP3')
        self.assertEqual(result['assignment_provenance'],'direct_snapshot')

    def make_archive(self, corrupt=False, restored=True):
        path=self.root/'monitor_test.zip'
        packet=b'offline fixture payload'
        manifest={'schema':'ax210-monitor-survey-1','status':'completed','restore_ok':restored,
                  'captures':[{'tuning_verified':True,'capture_rc':0,'files':[{'file':'one.pcap',
                  'bytes':len(packet),'sha256':hashlib.sha256(packet).hexdigest()}]}]}
        row={k:v for k,v in entry().items() if not k.startswith('rssi_')}
        row.update(file='one.pcap',chain0_dbm=-56,chain1_dbm='',exclusion='',
                   fcs_crc_matches='True',bad_fcs_flag='False',retry='False')
        text=io.StringIO();w=csv.DictWriter(text,fieldnames=list(row));w.writeheader();w.writerow(row)
        with zipfile.ZipFile(path,'w') as z:
            z.writestr('manifest.json',json.dumps(manifest));z.writestr('measurements.json',json.dumps(measurements()))
            z.writestr('frames.csv',text.getvalue());z.writestr('one.pcap',b'wrong' if corrupt else packet)
        return path

    def test_archive_output_missing_chain_and_source_retained(self):
        source=self.make_archive();original=source.read_bytes()
        path,report=normalize_archive(source,self.tables,self.root/'out')
        self.assertEqual(source.read_bytes(),original)
        with zipfile.ZipFile(path) as z:
            rows=list(csv.DictReader(io.StringIO(z.read('frames.csv').decode())))
            self.assertEqual(rows[0]['normalized_chain1_dbm'],'')
            self.assertAlmostEqual(float(rows[0]['normalized_chain0_dbm']),-56+20-3.75-10*math.log10(4))
            self.assertEqual(len([n for n in z.namelist() if n.startswith('ap_snapshots/')]),4)

    def test_archive_rejects_bad_hash_and_failed_restore(self):
        for corrupt,restored in [(True,True),(False,False)]:
            with self.assertRaises(ValueError):
                normalize_archive(self.make_archive(corrupt,restored),self.tables,self.root/'out')
        self.assertFalse((self.root/'out').exists())


if __name__=='__main__':
    unittest.main()
