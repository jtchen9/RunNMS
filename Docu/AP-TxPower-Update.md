# Updating AP transmit-power tables

This procedure collects one JSON snapshot per AP. It does not normalize RSSI
yet or change NMS services. The same snapshot format will supply the normalizer.
Keep AP1 through AP6 separate even when their table values match.

## First AP3 collection

Apply the accompanying patch in the Windows **RunNMS** checkout, not RunScanner.
From PowerShell in `D:\Data\_Action\_RunNMS`:

```powershell
git apply .\AP-TxPower-Update-v1.patch
scp -O .\tools\export_ap_txpower.sh root@192.168.11.3:/tmp/export_ap_txpower.sh
```

On the **AP3 root SSH console**:

```sh
sh /tmp/export_ap_txpower.sh AP3 controller
```

Back in **Windows PowerShell**, in the same RunNMS checkout:

```powershell
scp -O root@192.168.11.3:/tmp/AP3_txpower.json .\AP3_txpower.json
python .\tools\ap_txpower.py install .\AP3_txpower.json
```

Successful installation reports each radio's frequency, configured width, row
count and a profile ID. Current file: `data/ap_txpower/AP3.json`. Original
snapshots are retained in `data/ap_txpower/history/`; they include export times.
No manual table editing, database editing, reboot, or service restart is needed.
This installs data only; consuming it in survey normalization is the next change.

For a subsequent update, run the AP command again, copy the same filename and
run the same installer. The script in `/tmp` is lost on AP reboot: copy it again
then. Keeping the script on the PC avoids requiring a permanent AP installation.

Use the correct AP label and role:

| AP | Role | Previously observed hostname |
|---|---|---|
| AP1 | controller | prplOS-fff8b8 |
| AP2 | controller | prplOS-fff8c8 |
| AP3 | controller | prplOS-fff958 |
| AP4 | agent | prplOS-45f490 |
| AP5 | agent | prplOS-45f3a0 |
| AP6 | agent | prplOS-45f5b0 |

Only AP3's address is used in these commands. Use the actual reachable address
for each other AP; do not assume all sites have the same gateway.
The operator supplies the AP label/role. Hostname and interface MACs are captured
as evidence; first installation still requires checking the label against the NMS.
Replacing an existing AP label with a different hostname is rejected.

## What the export contains

- All three SU tables, verbatim, with debugfs paths and original quarter-dBm units.
- Board/OS identity from `ubus`, firmware and board-id lines from `dmesg`.
- `iw dev`: interface MAC/BSSID, type, frequency, configured width, center,
  reported power mode and the diagnostic `iw` transmit-power value.
- Full `iw reg get`, configured/available antenna information and any UCI
  `txpower` entries. Wi-Fi passwords are not exported.
- UTC collection time, schema version, AP label, controller/agent role.
- Explicit four-beacon-transmit-chain assumption and inferred per-chain semantics.

The AP needs standard shell tools including `sleep`, plus `iw`, `ubus`, `uci`.
The exporter includes a shell watchdog; the optional `timeout` applet is not needed.
It needs no Python, jq, Internet access or new AP firmware command.
The only setting written is `tpc_stats_type=0` (SU diagnostic selector), which is
left at zero. It does not change transmit power, channel, network or services.
Do not run another TPC-table diagnostic at the same time.

All three radios must have readable tables and matching active AP interfaces.
The exporter stops on command failures or detected channel/regulatory/UCI-power
changes during capture, and retains any previous output. The NMS validates the
JSON, units, columns, rows, radio matching and identity before atomic replacement.
An unsupported output format is an error; do not substitute guessed values.
Unknown/missing firmware information blocks installation rather than silently
labeling a snapshot as suitable for normalization.

The parser preserves `NA` as `None` (JSON null when serialized). It converts
each numeric table cell by dividing by four. It does not use the `iw txpower`
value as a normalization reference. Observed firmware advertises 1164 rates but
prints 396 rows on 2.4 GHz and 1160 on 5/6 GHz, with some row indices as high as
1451. Header counts are retained as reported, not used to invent missing rows.

## When to update and how normalization will use it

Recollect after firmware, country, channel, bandwidth or controller/agent role
changes; also after hardware/calibration or 6 GHz power-mode changes. If a user
power setting changes, recollect the context and review its effect: the table
does not include that cap. This is a conservative update procedure, not a claim
that these are the only possible influences on actual beacon power.

For now refresh once before a new survey campaign if configuration history is
uncertain. There is no 10-second table polling or new boot service.

`load_snapshot(path)` in `tools/ap_txpower.py` returns validated rows, captured
interfaces, a stable `profile_id`, an exact-document `snapshot_id` and warnings.
The profile ID excludes collection time, live queue counters and unexplained
`iw txpower`, but includes parsed tables and captured configuration. It is not
an AP-provided configuration identifier and does not detect subsequent AP changes.

The later normalizer must match AP/BSSID and the measurement's operating
configuration, select the row for the actual captured frame rate, use the
four-chain column under our explicit assumption, and retain the snapshot ID
alongside normalized data. AP configured width and received frame width are
different concepts; do not select the widest-rate row for a legacy beacon.

These remain firmware targets, not measured transmitted power. Actual active
beacon chains and undocumented runtime adjustments remain unknown. Absence of
a UCI txpower entry does not prove absence of a runtime cap. Receive-chain RSSI
missing values must remain missing. None of these uncertainties is erased by
successfully exporting or hashing the table.

## Offline validation

```powershell
python -m unittest discover -s tests -p test_ap_txpower_snapshot.py -v
```

Tests cover quarter-dBm conversion, missing values, profile identity, channel
mismatch, legacy-row validation, failed replacement, history, AP identity and
the shell exporter against simulated AP commands (including configuration
change and credential-exclusion checks). The parser was also replayed against
previously collected 2.4/5/6 GHz tables. A first live AP3 export is still needed
to confirm this script against the installed BusyBox/driver environment.
