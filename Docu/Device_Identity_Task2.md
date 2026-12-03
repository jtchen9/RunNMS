# Device identity: Task 2 startup delivery

Apply after Task 1. The process reads and validates device_identity once when m5Northbound imports nms_device_identity. Configuration changes require NMS restart. A new process sends the table even when the revision is unchanged from the previous process.

The existing 10-second status POST adds these top-level fields while pending:

- device_identity: the complete Task 1 table.
- device_identity_revision: SHA-256 of the canonical JSON table (sorted keys, compact separators, UTF-8).

The usual nms_id/lab_id fields identify the source. Minute-report behavior is unchanged.

Task 3 backend contract: persist the complete replacement table BEFORE returning HTTP success with JSON status="ok" and device_identity_ack equal to the incoming revision. Duplicate deliveries are harmless replacements. A generic status="ok" without this acknowledgement does not confirm identity storage.

After a matching acknowledgement, both identity fields are omitted from subsequent status reports until process restart. Network errors, HTTP errors, invalid JSON, negative responses, missing acknowledgements, and wrong revisions leave delivery pending. A lost response can cause duplicate table delivery; this is intentional.

Deployment: tests can run immediately. Until Task 3 is deployed, the old backend cannot provide the new acknowledgement and NMS will continue attaching the table every ten seconds. Complete Task 3 before expecting startup-only traffic in normal operation. Frontend changes are still deferred.

Run from RunNMS:

```powershell
python -m unittest discover -s tests -p "test_device_identity*.py" -v
```

Twelve tests cover Tasks 1 and 2. Startup tests invoke the actual production status POST function with a simulated HTTP backend, without launching NMS or sending hardware commands. Live integration/persistence validation belongs to Task 3.
