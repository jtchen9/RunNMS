"""Build a spatial-signature package offline from DataLake Dataset Source ZIPs.

Set the paths and verified AP placement revision in __main__, then run this file.
"""
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import tempfile
import uuid
from zipfile import ZIP_DEFLATED, ZipFile

if __package__:
    from .scan_purpose import report_purpose, scan_purpose
else:
    from scan_purpose import report_purpose, scan_purpose

SCHEMA = "autolab-spatial-dataset-v1"
METHOD = "rx-chain-linear-mean-over-archived-total-reference-v1"
BANDS = ("2.4G", "5G", "6G")
MAX_EXPANDED = 512 * 1024 * 1024
MAX_ZIP = 128 * 1024 * 1024
IDENTITY = ("site_id", "experiment_id", "session_id", "session_uid")


def sha256_stream(stream):
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def utc(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat() if number(value) else None


def read_source(path):
    with ZipFile(path) as src:
        names = src.namelist()
        if len(names) != len(set(names)) or any(
            PurePosixPath(n).is_absolute() or ".." in PurePosixPath(n).parts or "\\" in n or ":" in n
            for n in names
        ):
            raise ValueError(f"{path.name}: unsafe or duplicate ZIP member")
        manifest = json.loads(src.read("source_manifest.json"))
        if manifest.get("schema_version") != "datalake-radiomap-source-v1":
            raise ValueError(f"{path.name}: use Download dataset source")
        identity = {k: manifest[k] for k in IDENTITY}
        if any(not isinstance(v, str) or not v for v in identity.values()):
            raise ValueError(f"{path.name}: missing source identity")
        files = manifest["files"]
        listed = {f["path"] for f in files}
        if (len(listed) != len(files) or listed | {"source_manifest.json"} != set(names)
                or not {"archive_meta.json", "measurements.json"} <= listed):
            raise ValueError(f"{path.name}: source inventory mismatch")
        for entry in files:
            with src.open(entry["path"]) as stream:
                if (src.getinfo(entry["path"]).file_size != entry["bytes"]
                        or sha256_stream(stream) != entry["sha256"]):
                    raise ValueError(f"{path.name}: source hash/size mismatch for {entry['path']}")
        archive = json.loads(src.read("archive_meta.json"))
        if archive != manifest["archive_snapshot"] or any(archive.get(k) != v for k, v in identity.items()):
            raise ValueError(f"{path.name}: archive identity mismatch")
        with src.open("measurements.json") as handle:
            rows = json.load(handle)
        if len(rows) != manifest["counts"]["measurements"]:
            raise ValueError(f"{path.name}: measurement count mismatch")
    with path.open("rb") as handle:
        digest = sha256_stream(handle)
    return identity, archive, rows, digest


def _validate_ax210(entry):
    """Keep each index independent. Preserve rejected values alongside the
    normalized evidence so W10 can replay slot derivation without special cases.
    """
    clean = dict(entry)
    rejected = {}
    for i in range(2):
        key, count = f"RSSI_{i}", f"samples_{i}"
        value, n = entry.get(key), entry.get(count)
        if value is None and n in (None, 0):
            continue
        if number(value) and -128 < value < 0 and type(n) is int and n > 0:
            continue
        rejected[key] = dict(value=value, samples=n)
        clean[key], clean[count] = None, 0
    if rejected:
        clean["rejected_ax210_chains"] = rejected
    return clean


def derive_slot(matches):
    refs = [ref for ref, _ in matches]
    row = {"state": "missing" if not matches else "ambiguous", "evidence": refs,
           "bssid": None, "frequency_mhz": None, "first_observed_at": None,
           "last_observed_at": None, "raw_rssi_dbm": [None, None], "valid_samples": [0, 0],
           "gain_db": None, "gain_quality": "unavailable", "reference_total_dbm": None}
    if len(matches) != 1:
        return row
    entry = _validate_ax210(matches[0][1])
    raw = [entry.get(f"RSSI_{i}") for i in range(2)]
    counts = [entry.get(f"samples_{i}") for i in range(2)]
    valid = [number(r) and type(n) is int and n > 0 for r, n in zip(raw, counts)]
    row.update(state="observed" if any(valid) else "unavailable",
               bssid=entry["bssid"].lower(), frequency_mhz=entry.get("freq"),
               first_observed_at=utc(entry.get("first_epoch")), last_observed_at=utc(entry.get("last_epoch")),
               raw_rssi_dbm=[v if ok else None for v, ok in zip(raw, valid)],
               valid_samples=[n if ok else 0 for n, ok in zip(counts, valid)],
               rx_chain_quality="complete" if all(valid) else "partial" if any(valid) else "unavailable")
    normalized = [entry.get(f"normalized_RSSI_{i}") for i in range(2)]
    supported = [i for i in range(2) if valid[i] and number(normalized[i])]
    references = [(group.get("normalization") or {}).get("reference_total_dbm")
                  for group in entry.get("measurement_groups", [])
                  if any(number(group.get(f"normalized_RSSI_{i}")) for i in supported)]
    if references and number(references[0]) and all(r == references[0] for r in references):
        values = [normalized[i] for i in supported]
        peak = max(values)
        mean = peak + 10 * math.log10(sum(10 ** ((v - peak) / 10) for v in values) / len(values))
        row.update(gain_db=mean - references[0], reference_total_dbm=references[0],
                   gain_quality="two_chains" if len(values) == 2 else "single_chain")
    return row


def extract_scans(rows, source, bindings, slots):
    grouped = defaultdict(dict)
    for measurement in rows:
        if any(measurement.get(k, source[k]) != source[k] for k in IDENTITY):
            raise ValueError("Measurement source identity mismatch")
        for item in (measurement.get("raw") or {}).get("items", []):
            report = item.get("monitor_report") or {}
            if "purpose" in report:
                scan_purpose(report)
            if not report.get("report_id"):
                continue
            robot, rid = item["scanner"], report["report_id"]
            part, count = report.get("part"), report.get("parts")
            if type(part) is not int or type(count) is not int or not 1 <= part <= count <= 10000:
                raise ValueError(f"Invalid part numbering: {rid}")
            parts = grouped[robot, rid]
            record = dict(source_record_id=f"{source['source_id']}:{robot}:{rid}:{part}",
                          source_id=source["source_id"], robot_id=robot, report_id=rid,
                          measurement_id=measurement["measurement_id"], part=part,
                          nms_received_at_local=item.get("received_at"),
                          report=report, entries=list(item.get("entries") or []))
            if part in parts:
                prior = parts[part]
                if any(prior[k] != record[k] for k in ("report", "entries")):
                    raise ValueError(f"Conflicting retry: {rid} part {part}")
                continue
            parts[part] = record

    for (robot, rid), parts in grouped.items():
        records = [parts[n] for n in sorted(parts)]
        report = records[0]["report"]
        metadata = ("parts", "started_epoch", "completed_epoch", "status", "restore_ok", "ax210_mac", "iface", "move2scan")
        if any(r["report"].get(k) != report.get(k) for r in records for k in metadata):
            raise ValueError(f"Inconsistent report metadata: {rid}")
        evidence = report.get("move2scan")
        if "move2scan" in report and not isinstance(evidence, dict):
            raise ValueError(f"Invalid move2scan evidence: {rid}")
        # Drop the entire group, including evidence rows, before deriving slots.
        # The original report remains in the DataLake source archive.
        if report_purpose(rec["report"] for rec in records) == "warmup":
            continue
        matches = defaultdict(list)
        for rec in records:
            for n, entry in enumerate(rec["entries"]):
                slot = bindings.get((str(entry.get("bssid", "")).lower(), entry.get("band")))
                if slot:
                    entry = _validate_ax210(entry)
                    rec["entries"][n] = entry
                    matches[slot].append((dict(source_record_id=rec["source_record_id"], entry_index=n), entry))
        expected = report["parts"]
        scan_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "autolab:spatial:scan:" +
                                 encode([source[k] for k in IDENTITY] + [robot, rid]).decode()))
        yield dict(scan_id=scan_id, source_id=source["source_id"], robot_id=robot, report_id=rid,
                   payload_mac=report.get("ax210_mac"), interface=report.get("iface"),
                   capture_started_at=utc(report.get("started_epoch")),
                   capture_completed_at=utc(report.get("completed_epoch")),
                   source_report_time_local=report.get("time"), clock_alignment="unverified",
                   capture_status=report.get("status"), restore_ok=report.get("restore_ok"),
                   expected_parts=expected, received_parts=sorted(parts),
                   missing_parts=sorted(set(range(1, expected + 1)) - parts.keys()),
                   source_record_ids=[r["source_record_id"] for r in records],
                   **({"move2scan": evidence} if evidence is not None else {}),
                   slots=[dict(ap_id=ap, band=band, **derive_slot(matches[ap, band])) for ap, band in slots]), records


def build_dataset(source_paths, output, *, ap_ids, layout_revision):
    paths = tuple(Path(p) for p in source_paths)
    output = Path(output)
    ap_ids = tuple(ap_ids)
    if not paths or not ap_ids or len(set(ap_ids)) != len(ap_ids) or not layout_revision.strip():
        raise ValueError("Select source ZIPs, distinct ordered AP IDs and a verified layout revision")
    if output.exists():
        raise FileExistsError(output)
    slots = [(ap, band) for ap in ap_ids for band in BANDS]
    sources, scans, records = [], [], []
    site_experiment = None
    seen_versions = set()
    for path in paths:
        identity, archive, rows, digest = read_source(path)
        pair = identity["site_id"], identity["experiment_id"]
        if (site_experiment and pair != site_experiment) or identity["session_uid"] in seen_versions:
            raise ValueError("Select one checkpoint per exact session version in one site/experiment")
        site_experiment = pair
        seen_versions.add(identity["session_uid"])
        snapshot = archive.get("device_identity_snapshot") or {}
        aps = (snapshot.get("device_identity") or {}).get("aps") or {}
        if not set(ap_ids) <= aps.keys():
            raise ValueError(f"{path.name}: selected AP missing from archived identity")
        bindings = {}
        for ap, band in slots:
            mac = aps[ap].get("fronthaul", {}).get(band)
            if mac:
                key = mac.lower(), band
                if key in bindings:
                    raise ValueError(f"Ambiguous archived fronthaul BSSID: {key}")
                bindings[key] = (ap, band)
        source = dict(identity, source_id=identity["session_uid"], source_zip_sha256=digest,
                      identity_snapshot_revision=snapshot.get("device_identity_revision"),
                      archived_at_local=archive.get("archived_at"),
                      fronthaul_bindings=[dict(bssid=mac, ap_id=slot[0], band=band)
                                          for (mac, band), slot in sorted(bindings.items())])
        sources.append(source)
        robots = (snapshot.get("device_identity") or {}).get("robots") or {}
        for scan, parts in extract_scans(rows, source, bindings, slots):
            interfaces = robots.get(scan["robot_id"], {}).get("interfaces") or {}
            expected = (interfaces.get("payload") or {}).get("mac")
            actual = scan["payload_mac"]
            if expected and actual and expected.lower() != actual.lower():
                raise ValueError("AX210 payload MAC differs from archived identity: " + scan["robot_id"])
            scan["payload_mac_verified"] = bool(expected and actual)
            scans.append(scan)
            records.extend(parts)
    if not scans:
        raise ValueError("No measurement scans remain after warm-up exclusion")
    scans.sort(key=lambda x: (x["capture_completed_at"] is None, x["capture_completed_at"] or "",
                              x["source_id"], x["robot_id"], x["scan_id"]))
    counts = {"sources": len(sources), "scans": len(scans), "source_records": len(records)}
    dataset = dict(schema_version=SCHEMA, site_id=site_experiment[0], experiment_id=site_experiment[1],
                   dataset_id=str(uuid.uuid5(uuid.NAMESPACE_URL, "autolab:spatial:" +
                                             encode([*site_experiment, layout_revision]).decode())),
                   layout_revision=layout_revision, gain_method=METHOD, time_basis="utc_capture",
                   slot_order=[dict(ap_id=ap, band=band) for ap, band in slots], counts=counts)
    quality = dict(partial_scan_ids=[s["scan_id"] for s in scans if s["missing_parts"]],
                   unknown_completion_ids=[s["scan_id"] for s in scans if not s["capture_completed_at"]],
                   incomplete_vector_ids=[s["scan_id"] for s in scans if any(o["gain_db"] is None for o in s["slots"])],
                   clock_alignment="unverified")
    contents = {"dataset.json": encode(dataset), "sources.json": encode(sources), "quality.json": encode(quality),
                "observations.jsonl": b"".join(encode(row) + b"\n" for row in scans),
                "records/spatial_records.jsonl": b"".join(encode(row) + b"\n" for row in records)}
    manifest = encode(dict(schema_version=SCHEMA, files=[
        dict(path=name, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
        for name, data in sorted(contents.items())]))
    if sum(map(len, contents.values())) + len(manifest) > MAX_EXPANDED:
        raise ValueError("Spatial package exceeds 512 MiB expanded; select fewer sources")
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as temp:
        staged = Path(temp.name)
    try:
        with ZipFile(staged, "w", ZIP_DEFLATED) as z:
            z.writestr("manifest.json", manifest)
            for name, data in contents.items():
                z.writestr(name, data)
        if staged.stat().st_size > MAX_ZIP:
            raise ValueError("Spatial package exceeds 128 MiB compressed; select fewer sources")
        os.link(staged, output)
    finally:
        staged.unlink(missing_ok=True)
    return dict(output_zip=str(output), dataset_id=dataset["dataset_id"], counts=counts)


if __name__ == "__main__":
    WORKSPACE = Path(r"D:\_Download\DataLakeWS")
    # Include only explicitly selected archives with the same verified placement.
    SOURCE_ZIPS = ()
    LAYOUT_REVISION = ""
    AP_IDS = ("AP1", "AP4", "AP5", "AP6")
    OUTPUT = WORKSPACE / "__spatial_DemoRoom.zip"
    print(json.dumps(build_dataset((WORKSPACE / n for n in SOURCE_ZIPS), OUTPUT,
                                   ap_ids=AP_IDS, layout_revision=LAYOUT_REVISION), indent=2))
