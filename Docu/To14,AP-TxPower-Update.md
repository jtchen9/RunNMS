# AP transmit-power table update procedure

Run these commands in **Windows PowerShell**, from `D:\Data\_Action\_RunNMS`.
Use a PC that can reach the AP. No robot connection, NMS restart or AP reboot is needed.

## 1. Choose the AP

| AP | Role | Address / access |
|---|---|---|
| AP1 | controller | Use its known reachable SSH address at DemoRoom |
| AP2 | controller | `192.168.11.2` from JT-Office |
| AP3 | controller | `192.168.11.3` from JT-Home |
| AP4 | agent | `192.168.11.195` from JT-Lab |
| AP5 | agent | `192.168.11.132` from JT-Lab |
| AP6 | agent | `192.168.11.54` from JT-Lab |

Addresses may change after DHCP reassignment. Confirm the target before exporting.

## 2. Prepare the PC

Pull the latest committed code and create the staging directory:

```powershell
git pull
New-Item -ItemType Directory -Force .\data\ap_txpower\incoming | Out-Null
```

## 3. Export, download and install

The following is the complete **AP2 / JT-Office example**. Run each line separately.
For another AP, replace the IP address, AP label and role consistently.

```powershell
scp -O .\tools\export_ap_txpower.sh root@192.168.11.2:/tmp/export_ap_txpower.sh
ssh root@192.168.11.2 "tr -d '\015' < /tmp/export_ap_txpower.sh > /tmp/export_ap_txpower_lf.sh && sh /tmp/export_ap_txpower_lf.sh AP2 controller"
scp -O root@192.168.11.2:/tmp/AP2_txpower.json .\data\ap_txpower\incoming\AP2_txpower.json
python .\tools\ap_txpower.py install .\data\ap_txpower\incoming\AP2_txpower.json
```

**On JT-Lab, omit `-O` from both `scp` commands.** Its older SCP client rejects
that option. The quoted SSH command is one line; its `&&` runs on the AP shell,
not in PowerShell.

The line-ending conversion is intentional. It also works when the file already
has Unix line endings. Git now enforces LF for this script on future checkouts.

## 4. Check success

The AP should print `Exported 3 SU tables`. The installer should print:

- `Installed: ...\data\ap_txpower\AP2.json` (with your AP label).
- The matching AP hostname and controller/agent role.
- A profile ID and frequency/width/row count for each band.

For the current configuration, counts are **396 / 1160 / 1160** for 2.4/5/6 GHz.
Those counts are observations, not mandatory values for every future firmware.
The four-chain and unreported-runtime-cap notes are expected assumptions.

Stop if any command reports an error. Do not use a partial or failed export.
The installer validates before replacing the current file. After successful
installation and history saving, it removes the recognized incoming copy.
If installation fails, that incoming copy remains available for inspection.

## 5. Keep the updated tables with the NMS code

Use your usual Git commit/push workflow to save the changed
`data/ap_txpower/APx.json`. Other NMS PCs receive it with `git pull`.
No AP needs to run Git. Back up historical snapshots with the experiment data;
history is intentionally excluded from Git.

## File locations

| Purpose | Location |
|---|---|
| Download waiting for installation | `data/ap_txpower/incoming/APx_txpower.json` |
| Current authoritative AP snapshot | `data/ap_txpower/APx.json` |
| Previous/imported snapshots | `data/ap_txpower/history/` |
| Explicit AP1/AP3 shared references | `data/ap_txpower/shared_assignments.json` |

**Do not keep `APx_txpower.json` in the repository root.** The four old root
copies have been removed after confirming they duplicate the canonical files.
The four canonical AP2/AP4/AP5/AP6 snapshots are retained: each has its own AP
identity, configuration and provenance even when table values are identical.

A fresh AP1/AP3 snapshot takes precedence over its shared AP2 reference. Shared
references are assumptions about matching configuration, not fresh AP readings.

## When to repeat this procedure

Update after firmware, country, channel, bandwidth, 6 GHz power mode, hardware/
calibration or controller/agent-role changes. Also update and review after a
user transmit-power setting changes: that limit is not included in the table.
If configuration history is uncertain, refresh before the next survey campaign.

No periodic 10-second table polling is required by this procedure. A snapshot
cannot detect changes that happen after collection.

## What changes on the AP

The exporter reads tables and metadata. Its only setting write selects the
**SU diagnostic table (`tpc_stats_type=0`)**, which is left at zero. It does not
change the AP's transmit power, channel or network configuration. Do not run a
second TPC diagnostic concurrently. Shell watchdogs avoid requiring `timeout`.

The table contains firmware target powers, not measured output. The radiomap
normalizer explicitly assumes four active transmit chains. Raw RSSI is retained;
missing receive-chain measurements remain missing.
