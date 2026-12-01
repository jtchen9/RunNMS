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

### Automatic upload backlog

`pending_uplink` counts queued parts, not complete scans. One office capture can
produce three parts. Each automatic upload cycle now sends multiple batches,
up to `SCAN_UPLOAD_MAX_POSTS_PER_CYCLE` (40) or
`SCAN_UPLOAD_MAX_SECONDS_PER_CYCLE` (40 seconds before starting another request).
An in-flight request still has its existing 10-second timeout. The 100 KB POST
limit remains unchanged. Failure or no deletion progress ends the drain; unsent
parts remain queued for the next cycle. AP uploads retain their separate path.

After deploying this NMS-only change, restart the NMS. With scanning stopped,
allow the next automatic cycle to run, then inspect:

```powershell
Invoke-RestMethod "http://192.168.11.51:8000/northbound/scan-upload-status" | ConvertTo-Json -Depth 5
Invoke-RestMethod "http://192.168.11.51:8000/scan/monitor/latest/twin-scout-echo" | Select-Object report_id,parts,pending_uplink
```

The first endpoint is read-only and reports the last automatic drain. Expect
`status: ok` and `pending_uplink: 0` once the stopped pilot queue has drained.
During periodic scanning the queue can briefly rise between upload cycles.
`failure`, `time_limit`, `post_limit`, or `no_progress` explain incomplete drains.
The private `_northbound_upload_scans_once()` diagnostic still sends only one
batch; the automatic worker uses the new bounded drain.

The existing `tools/build_radiomap_dataset.py` workflow now writes additional dual-chain columns; the source entry and normalization provenance remain in `observation_metadata_json`. Scalar views continue using the explicitly labelled compatibility `signal` field until Game-1A1 is updated.
