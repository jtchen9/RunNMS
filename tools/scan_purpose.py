"""Shared rules for live monitor reports and archived multipart scans."""


def scan_purpose(report):
    # Unmarked historical reports retain their original measurement semantics.
    purpose = report.get("purpose", "measurement")
    if purpose not in ("measurement", "warmup"):
        raise ValueError("Invalid scan purpose")
    if purpose == "warmup" and (report.get("trigger") != "once" or "move2scan" in report):
        raise ValueError("Warm-up requires a standalone scan.once report")
    return purpose


def report_purpose(parts):
    purposes = {scan_purpose(part) for part in parts}
    if len(purposes) != 1:
        raise ValueError("Conflicting scan purposes across report parts")
    return purposes.pop()
