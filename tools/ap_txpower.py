"""Validate/install AP exports. No network access, service changes or RSSI writes.

Usage: python tools/ap_txpower.py check AP3_txpower.json
       python tools/ap_txpower.py install AP3_txpower.json [data-directory]
The future normalizer can import load_snapshot(). Its caller must match the
measurement's AP/BSSID and operating configuration, and handle power caps.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=True).encode()).hexdigest()


def parse_table(raw):
    require("powers are in 0.25 dBm steps" in raw, "Unexpected table units")
    require(re.search(r"\*+\s+SU\s+\*+", raw), "Expected SU table")
    def number(pattern, label):
        match = re.search(pattern, raw)
        require(match, f"Missing {label}")
        return int(match[1])
    freq = number(r"chan freq-\s*(\d+)", "table frequency")
    chains = number(r"No\.of tx chain-\s*(\d+)", "chain count")
    count = number(r"No\.of rates-\s*(\d+)", "rate count")
    require(chains == 4, "This schema expects four chain columns")
    require(re.search(r"1-Chain\s+2-Chain\s+3-Chain\s+4-Chain", raw),
            "Unexpected chain column order")
    rows = []
    indices = set()
    keys = set()
    for line in raw.splitlines():
        if not re.match(r"^\s*\d+\s", line):
            continue
        fields = line.split()
        require(len(fields) == 7, f"Malformed table row: {line[:100]}")
        idx, preamble, code, *values = fields
        require(re.fullmatch(r"0x[0-9a-fA-F]+", code), "Invalid rate code")
        require(all(v == "NA" or re.fullmatch(r"-?\d+", v) for v in values),
                "Invalid power value")
        index = int(idx)
        key = (preamble, int(code, 16))
        require(index >= 0 and index not in indices and key not in keys,
                "Duplicate or negative rate row index")
        indices.add(index)
        keys.add(key)
        rows.append({"index": index, "preamble": preamble, "rate_code": code.lower(),
                     "target_dbm_by_chain_count":
                     [None if v == "NA" else int(v) / 4 for v in values]})
    require(rows, "No rate rows")
    # Observed firmware: advertised 1164, with 1160 rows reaching index 1451
    # on 5/6 GHz; 396 rows on 2.4 GHz. Preserve header as reported; neither
    # row count nor index bound can be inferred from it.
    ofdm = [r for r in rows if r["preamble"] == "OFDM"]
    require(len(ofdm) == 8 and all(r["target_dbm_by_chain_count"][3] is not None
                                  for r in ofdm), "Missing legacy OFDM entries")
    band = "2.4G" if 2400 <= freq < 2500 else "5G" if 4900 <= freq < 5925 else "6G" if 5925 <= freq <= 7125 else None
    require(band, f"Unsupported frequency {freq}")
    if band == "2.4G":
        require(len([r for r in rows if r["preamble"] == "CCK"]) == 4,
                "Missing legacy CCK entries")
    return {"primary_mhz": freq, "band": band, "chain_columns": chains,
            "advertised_rate_count": count, "rows": rows}


def parse_interfaces(raw):
    result = []
    for block in re.split(r"(?m)^\s*Interface ", raw)[1:]:
        name = block.splitlines()[0].strip()
        kind = re.search(r"(?m)^\s*type (\S+)", block)
        addr = re.search(r"(?m)^\s*addr ([0-9a-fA-F:]{17})", block)
        # Multiple link blocks require explicit handling, not first-link guessing.
        channels = re.findall(r"channel (\d+) \((\d+) MHz\), width: (\d+) MHz, center1: (\d+) MHz", block)
        require(len(channels) <= 1, f"Multiple links on {name}; exporter schema needs extension")
        if not channels:
            continue
        require(kind and addr, f"Missing interface identity for {name}")
        ch, freq, width, center = map(int, channels[0])
        power_mode = re.search(r"Power mode:\s*(\S+)", block)
        result.append({"ifname": name, "mac": addr[1].lower(), "type": kind[1],
                       "channel": ch, "primary_mhz": freq, "width_mhz": width,
                       "center1_mhz": center,
                       "power_mode_reported": power_mode[1] if power_mode else None})
    require(result, "No configured radio interfaces found in iw dev")
    return result


def load_snapshot(path):
    path = Path(path)
    require(path.stat().st_size <= 8 * 1024 * 1024, "Export exceeds 8 MiB")
    doc = json.loads(path.read_text(encoding="utf-8"))
    require(doc.get("schema_version") == 1, "Unsupported schema")
    require(re.fullmatch(r"AP[1-6]", doc.get("ap_id", "")), "Invalid AP id")
    require(doc.get("role") in ("controller", "agent"), "Missing AP role")
    require(doc.get("table_type") == "SU" and doc.get("unit_dbm") == .25,
            "Unexpected table type/units")
    require(doc.get("assumed_beacon_tx_chains") == 4, "Missing four-chain assumption")
    require(doc.get("power_semantics") == "firmware_target_per_chain_inferred"
            and doc.get("user_limit_in_table") is False, "Unexpected power semantics")
    require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", doc.get("captured_at_utc", "")),
            "Missing export time")
    meta = doc["metadata"]
    require(meta["hostname"].strip(), "Missing AP hostname")
    board = json.loads(meta["system_board"])
    require(board.get("model") and board.get("release", {}).get("revision"),
            "Missing board/software identity")
    require("fw_version" in meta["firmware"], "Firmware identity absent from dmesg; retain old table")
    require("country " in meta["iw_reg"], "Regulatory context missing")
    require("Configured Antennas:" in meta["antenna_config"], "Antenna configuration missing")
    interfaces = parse_interfaces(meta["iw_dev"])
    require(len(doc["radios"]) == 3, "Expected three radio tables")
    radios = []
    for item in doc["radios"]:
        require(re.fullmatch(r"/sys/kernel/debug/ieee80211/phy[^/]+/ath12k[^/]+/tpc_stats",
                             item["debugfs_path"].strip()), "Invalid debugfs path")
        table = parse_table(item["raw_tpc"])
        matching = [i for i in interfaces if i["primary_mhz"] == table["primary_mhz"]]
        require(any(i["type"] == "AP" for i in matching),
                f"No active AP interface matches {table['primary_mhz']} MHz")
        require(len({(i["width_mhz"], i["center1_mhz"]) for i in matching}) == 1,
                "Ambiguous radio width/center; manual review needed")
        table["interfaces"] = matching
        radios.append(table)
    require({r["band"] for r in radios} == {"2.4G", "5G", "6G"}, "Missing or duplicate band")
    # Stable identifier excludes capture time, queue counters and iw txpower.
    configuration = {"ap_id": doc["ap_id"], "role": doc["role"],
                     "hostname": meta["hostname"].strip(), "board": board,
                     "firmware": re.sub(r"(?m)^\s*\[[^\]]+\]\s*", "", meta["firmware"]),
                     "regulatory": meta["iw_reg"], "antennas": meta["antenna_config"],
                     "uci_txpower": meta["configured_uci_txpower"], "radios": radios,
                     "assumed_beacon_tx_chains": 4}
    return {"document": doc, "radios": radios, "profile_id": digest(configuration),
            "snapshot_id": digest(doc),
            "warnings": (["Configured UCI power setting present; resolve its effect before normalization"]
                         if meta["configured_uci_txpower"].strip() else []) +
                        ["Targets, not measured output; four beacon TX chains assumed",
                         "No UCI setting does not rule out a runtime power cap"]}


def atomic_write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def install_snapshot(source, directory):
    snapshot = load_snapshot(source)
    doc = snapshot["document"]
    data = (json.dumps(doc, indent=2, ensure_ascii=True) + "\n").encode()
    directory = Path(directory)
    target = directory / (doc["ap_id"] + ".json")
    if target.exists():
        previous = load_snapshot(target)
        require(previous["document"]["metadata"]["hostname"].strip() ==
                doc["metadata"]["hostname"].strip(),
                "AP id belongs to a different hostname; review AP identity before replacing")
        previous_data = target.read_bytes()
        atomic_write(directory / "history" / f"{doc['ap_id']}_{previous['snapshot_id']}.json",
                     previous_data)
    atomic_write(directory / "history" / f"{doc['ap_id']}_{snapshot['snapshot_id']}.json", data)
    atomic_write(target, data)
    # Consume only this AP's recognized staging file, after both durable writes.
    # Other paths remain untouched (e.g. an operator's external backup).
    staging = directory / 'incoming' / (doc['ap_id'] + '_txpower.json')
    if Path(source).absolute() == staging.absolute() and not Path(source).is_symlink():
        require(load_snapshot(target)['snapshot_id'] == snapshot['snapshot_id'],
                'Installed snapshot differs; staging file retained')
        try:
            Path(source).unlink()
        except OSError as exc:
            print(f'Warning: installed successfully, but staging file remains: {exc}', file=sys.stderr)
    return snapshot, target


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    require(len(args) in (2, 3) and args[0] in ("check", "install"),
            "Usage: python tools/ap_txpower.py check|install export.json [data-directory]")
    if args[0] == "install":
        directory = Path(args[2]) if len(args) == 3 else Path(__file__).resolve().parents[1] / "data/ap_txpower"
        snapshot, target = install_snapshot(args[1], directory)
        print(f"Installed: {target}")
    else:
        snapshot = load_snapshot(args[1])
    doc = snapshot["document"]
    print(f"{doc['ap_id']} ({doc['role']}) {doc['metadata']['hostname'].strip()}")
    print(f"Profile ID: {snapshot['profile_id']}")
    for r in snapshot["radios"]:
        i = r["interfaces"][0]
        print(f"{r['band']}: {r['primary_mhz']} MHz / {i['width_mhz']} MHz; {len(r['rows'])} rows")
    for warning in snapshot["warnings"]:
        print(f"Note: {warning}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
