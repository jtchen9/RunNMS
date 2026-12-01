## Quick update after an AP firmware change

Run in **PowerShell**, inside `D:\Data\_Action\_RunNMS`.

**1. Set the target AP** (change these three values as needed):

```powershell
$ap = "AP2"
$ip = "192.168.11.2"
$role = "controller"
```

AP1–AP3 use `controller`; AP4–AP6 use `agent`.

**2. Run these commands, one line at a time:**

```powershell
New-Item -ItemType Directory -Force .\data\ap_txpower\incoming | Out-Null
scp -O .\tools\export_ap_txpower.sh "root@${ip}:/tmp/export_ap_txpower.sh"
ssh "root@$ip" "tr -d '\015' < /tmp/export_ap_txpower.sh > /tmp/export_ap_txpower_lf.sh && sh /tmp/export_ap_txpower_lf.sh $ap $role"
scp -O "root@${ip}:/tmp/${ap}_txpower.json" ".\data\ap_txpower\incoming\${ap}_txpower.json"
python .\tools\ap_txpower.py install ".\data\ap_txpower\incoming\${ap}_txpower.json"
```

**JT-Lab:** omit `-O` from both `scp` commands.

**3. Confirm `Installed: ...\data\ap_txpower\APx.json`, then commit/push that file.**

Repeat for each updated AP. Stop if any command reports an error.
Previous snapshots are saved automatically; no NMS restart is needed.

# Beacon RSSI normalization on the NMS PC

This revision normalizes the **new AX210 monitor-survey ZIP format** offline on
the NMS PC. It does not yet change the robot uploader, NMS ingestion endpoints,
the older single-RSSI radiomap exporter, or Game-1A1. Those integrations must use
this schema explicitly; old surveys are not retroactively treated as dual-chain.

## Run

Keep all survey data under `data/`:

```powershell
New-Item -ItemType Directory -Force .\data\monitor_surveys\raw | Out-Null
```

Copy the robot's `monitor_*.zip` into that folder. Then run:

```powershell
python .\tools\normalize_monitor_survey.py
```

This processes the raw ZIPs there and writes versioned result ZIPs under
`data/monitor_surveys/normalized/`. The script also accepts one ZIP path as a
positional argument. Defaults are editable in its `CONFIG` inside `__main__`.
No AP/robot commands, radio changes, Redis access or service restart occur.

## Calculation

Default reference: **20 dBm aggregate transmit target**, the same for every band.
This is a chosen comparison reference; the script does not set any hardware power.

For four assumed equal active transmit chains:

`P_total = P_per_chain + 10*log10(4)`

`gain_i_db = raw_RSSI_i_dbm - P_total`

`normalized_RSSI_i_dbm = raw_RSSI_i_dbm + P_reference - P_total`

| Beacon family | Per-chain target | Assumed total | Offset at 20 dBm reference |
|---|---:|---:|---:|
| 2.4 GHz CCK | 23.50 dBm | 29.52 dBm | -9.52 dB |
| 5 GHz OFDM | 18.25 dBm | 24.27 dBm | -4.27 dB |
| 6 GHz OFDM | 3.75 dBm | 9.77 dBm | +10.23 dB |

Values are read from installed snapshots, not hardcoded into the calculation.
The inferred gain includes antenna patterns and receiver effects; it is not a
calibrated propagation-only gain. These are targets, not verified actual power
or EIRP. Runtime caps and active beacon-chain count remain unverified.

## Selection and traceability

- Identify AP/radio by BSSID and primary frequency, never by SSID alone.
- Use only accepted legacy beacons (subtype 8). Probe responses remain raw.
- Select CCK/OFDM from the captured rate. All four-chain entries within each
  current beacon family agree, so their common target can be used without
  guessing the firmware rate-code encoding. If values disagree, return
  `rate_code_mapping_required`; never pick an arbitrary row. This can occur for
  2.4 GHz OFDM, which is deliberately not normalized by the current method.
- Receiver tuning width is not the AP's configured width or the beacon rate.
  Never select an EHT320 row just because the AP is configured for 320 MHz.
- Primary frequency is checked against the snapshot. Other AP settings are
  assumed unchanged; a capture does not independently prove firmware/country/
  configured width or absence of runtime power adjustments.
- AP2/AP4/AP5/AP6 use direct snapshots. AP1/AP3 have explicit shared AP2
  assignments using historically observed BSSIDs. Output marks this as
  `shared_reference_assumption`; direct AP1/AP3 exports supersede assignments.
- Identical beacon values are deduplicated in memory and in the output manifest.
  Full per-AP snapshots remain intact, including differing 6 GHz wideband rows.

Each result retains raw chain statistics, normalized statistics, estimated gain,
reference power, target, offset, AP identity, source snapshot ID, shared-LUT ID,
and the normalization status. Null chains remain null; no use of scalar RSSI or
of the other chain to fill them. Standard deviation and sample counts do not
change when adding a constant dB offset.

Unknown BSSIDs, unsupported rates/PHYs and configuration mismatches keep raw data
and get an explicit skip reason. Configured UCI power settings block normalization
until reviewed. Failed/unrestored captures and PCAP hash mismatches are rejected.

## Output ZIP

- `measurements.json`: raw and normalized per-chain summary fields side by side.
- `frames.csv`: original frame columns plus normalization columns.
- `raw_measurements.json`, `raw_frames.csv`: unchanged input analysis files.
- `manifest.json`: method, assumptions, reference power, source hash and table IDs.
- `source_manifest.json`: original capture manifest.
- `ap_snapshots/`: exact AP documents used for reproducibility.

Keep the source ZIP: PCAP bytes are verified but not duplicated in the derived ZIP.
Different table snapshots or reference powers produce different output run IDs.
An already-normalized input is rejected to prevent double correction.
