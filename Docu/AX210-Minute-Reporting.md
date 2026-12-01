# NMS dual-chain minute reports

Deploy matching RunPDT support before enabling robots. Apply this patch, restart the NMS, and verify:

```powershell
Invoke-RestMethod "http://192.168.11.51:8000/scan/capabilities"
```

Expected: `monitor_report = ax210-minute-report-1`, AP1 through AP6 listed, and empty `table_error`. Tables remain in `data/ap_txpower`; update them using `Docu/AP-TxPower-Update.md` after firmware/configuration changes. No table copies are embedded in this patch.

After the Echo pilot capture, inspect without chasing scrolling console output:

```powershell
$r = Invoke-RestMethod "http://192.168.11.51:8000/scan/monitor/latest/twin-scout-echo"
$r | Select-Object report_id,status,restore_ok,received_at,entries,paired_samples,pending_uplink
$r.observations | Where-Object { $_.ssid -like "prplMesh*" } | Format-Table ssid,freq,RSSI_0,RSSI_1,normalized_RSSI_0,normalized_RSSI_1,samples_0,samples_1,normalization_status
```

`RSSI_0/1` are raw dBm; `normalized_RSSI_0/1` are referenced to 20 dBm total TX target under the explicit four-chain assumption. Null is unavailable, never zero. Exact per-group statistics and AP table provenance travel in the one-minute raw report and Data Lake.

The new `/ingest_monitor/{scanner}` endpoint accepts versioned reports separately from legacy `/ingest/{scanner}`. Receipt IDs prevent duplicate robot delivery. Unknown APs/table failures retain raw measurements with explicit normalization status. Each report is split if needed for the existing 100 KB northbound limit; export rejoins parts and preserves both raw/normalized branch columns.

The existing `tools/build_radiomap_dataset.py` workflow now writes additional dual-chain columns; the source entry and normalization provenance remain in `observation_metadata_json`. Scalar views continue using the explicitly labelled compatibility `signal` field until Game-1A1 is updated.
