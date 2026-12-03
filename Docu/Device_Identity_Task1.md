# Device identity: Task 1

The authoritative NMS configuration is `sitemap/CommonCheckers/config/script_policy.json`, section `device_identity` (schema version 1).

- `robots[alias].interfaces.control` contains native Wi-Fi MAC and display label.
- `robots[alias].interfaces.payload` contains AX210 MAC and display label. AP robot-alias commands continue targeting this interface.
- `aps[AP].fronthaul[band]` and `.backhaul[band]` preserve separate addresses for 2.4G, 5G, and 6G.
- `nms[mac].label` preserves existing frontend labels. These labels are not assumed to be NMS instance IDs.

All addresses were migrated without changes from the existing NMS policy and RunHeatmap association-label.ts. The shared checker/device_identity.py validates the table and derives lookup views; there are no independently maintained runtime lookup dictionaries. The old top-level sta_mac_by_name and backhaul_mac_by_ap_band sections are removed. Deploy all files in the patch together.

Task 1 changes NMS command/checker lookups only. RunHeatmap retains its existing table until Tasks 2–4 deliver, persist and expose the NMS table. No startup transmission or backend API is implemented here. Existing command readers still read policy on demand; restart NMS after edits as the operational rule. Startup snapshot consistency will be implemented with Task 2.

Follow-up agreed behavior: full table in the first acknowledged 10-second startup report, no further full-table delivery until restart; backend replacement and persistence; current lookup for Live and rolling History; experiment-specific snapshots for DataLake/Event. Identity is configuration, not current association telemetry.

Validation from the NMS repository root:

```powershell
python -m unittest discover -s tests -p test_device_identity.py -v
```

Tests cover all ten robot aliases, all eighteen backhaul targets, self-steering rejection, direct MAC compatibility, checker validation, malformed/duplicate identities, and configuration changes reaching derived lookups. No live AP commands are sent.
