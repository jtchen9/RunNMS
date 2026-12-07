# Temporal dataset export, version 1

Run tools/build_temporal_dataset.py in VS Code after placing selected DataLake
`dataset_source_*.zip` downloads in the configured WORKSPACE. No NMS server,
Redis, extra Python packages, or spatial assets are required.

All sources must share site and experiment name, with exactly one version of
each session. CLIPS is an ordered list of (session_id, start_seconds, duration_seconds).
The same session may supply non-overlapping pieces. An empty list is allowed
only for one source and selects the experiment interval up to available archive
coverage, excluding the reporting tail by default. Move an existing output ZIP
out before rebuilding; it is never overwritten. The JSON plan may be refreshed.

The final `__temporal_<experiment>.zip` contains:

- manifest.json: schema, member sizes and SHA256 hashes.
- dataset.json: stable dataset identity, duration and counts. Import versions are
  the responsibility of dataset management; source changes do not rename identity.
- clips.json: original-to-dataset offset mappings and discontinuities.
- sources.json: source hashes, recording origins and saved device identities.
- observations.jsonl: per-peer/category/direction AP measurements. Metric wrappers
  retain measured/estimated/unavailable status, original source and units/notes.
- records/temporal_records.jsonl: deduplicated AP reports, iperf3 results and
  traffic events, retaining temporal fields and radio-level statistics.
- references/: clip mappings for iperf3 results, events and traffic commands.
- quality.json: uncovered AP intervals and counter resets, plus result issues.

Spatial scan results, frames, pose/location records and full mixed command sheets
are not included. Traffic-associated AP, band, channel, interface and MAC fields
remain useful temporal identifiers. Native/control and AX210/payload roles use
only the source experiment's saved identity table. Unknown peers are retained.

Offsets use each session's scheduled start. Clip ranges are half-open. Source
sampling timestamps and exact reported interval lengths remain available. For a
partially selected report, counters still describe its full source window: the
selected overlap is separately marked; consumers must not divide full counters
by the shortened overlap. No proportional allocation is performed. The same
original report may overlap two non-overlapping clips, but is stored once and
referenced twice. Do not sum those full source counters twice across clips.

No simulated date is assigned. No missing minute is synthesized as zero. Do not
sum category records with ALL totals or mix gateway bytes with wireless bytes.
Radio channel counters can describe background observations even on bands that
are not serving the experiment's clients. Flags describe records, not proof of
experiment failure. AP gaps are coverage gaps, not user inactivity.

AP format version 2 is currently supported; unsupported formats fail explicitly.
Source iperf3 data and planned commands are reference material, not hidden input
to the temporal learner. This package is ready for the Step 3 importer; the web
import/management endpoints are not supplied by this RunNMS patch.
