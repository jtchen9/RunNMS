"""Views of the single NMS-owned device_identity section in script_policy.json.

No hardware addresses belong in this module. Views are derived, never maintained
as additional tables. Fronthaul and backhaul addresses intentionally stay separate.
"""
import re

_MAC = re.compile(r"(?:[0-9a-f]{2}:){5}[0-9a-f]{2}")


def identity_table(policy):
    """Validate the complete table and return it without modifying the caller."""
    table = policy.get("device_identity")
    if not isinstance(table, dict) or table.get("schema_version") != 1:
        raise ValueError("device_identity schema_version must be 1")
    seen = set()

    def mac(value):
        if not isinstance(value, str) or not _MAC.fullmatch(value):
            raise ValueError("identity MAC must be lowercase and colon-separated")
        if value in seen:
            raise ValueError("identity MAC belongs to more than one interface: " + value)
        seen.add(value)

    def label(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("identity label must be nonempty")

    try:
        for section in ("robots", "aps", "nms"):
            if not isinstance(table[section], dict) or not table[section]:
                raise ValueError("identity section must be a nonempty object: " + section)
        for name, robot in table["robots"].items():
            if not name or name != name.strip().lower():
                raise ValueError("robot alias must be lowercase")
            label(robot["label"])
            for role in ("control", "payload"):
                interface = robot["interfaces"][role]
                mac(interface["mac"])
                label(interface["label"])
        for ap, interfaces in table["aps"].items():
            if not ap or ap != ap.strip().upper():
                raise ValueError("AP identity must be uppercase")
            for role in ("fronthaul", "backhaul"):
                for band in ("2.4G", "5G", "6G"):
                    mac(interfaces[role][band])
        for address, nms in table["nms"].items():
            mac(address)
            label(nms["label"])
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("device_identity structure is incomplete or invalid") from exc
    return table


def payload_macs(policy):
    return {name: robot["interfaces"]["payload"]["mac"]
            for name, robot in identity_table(policy)["robots"].items()}


def backhaul_macs(policy):
    return {name: dict(ap["backhaul"])
            for name, ap in identity_table(policy)["aps"].items()}
