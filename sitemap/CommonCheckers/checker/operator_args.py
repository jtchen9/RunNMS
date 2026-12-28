"""Shared public argument normalization; does not mutate caller arguments."""
import re

from .device_identity import backhaul_macs, identity_table, payload_macs

_MAC = re.compile(r"(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}")


_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)


def _association_args(args, policy, site_id):
    result = dict(args)
    if args.keys() - {"target_ap", "band", "bssid", "profile_uuid", "interface", "_experiment"}:
        raise ValueError("unsupported station association arguments")
    if args.get("interface", "ax210") != "ax210":
        raise ValueError("interface must be ax210")
    if "target_ap" in args or "band" in args:
        if "bssid" in args or "profile_uuid" in args:
            raise ValueError("use target_ap and band, or bssid and profile_uuid")
        ap, band = args.get("target_ap"), args.get("band")
        if not isinstance(ap, str) or not isinstance(band, str):
            raise ValueError("target_ap and band must both be strings")
        ap, band = ap.strip().upper(), band.strip().upper()
        sites = policy.get("sta_association_sites", {})
        site = sites.get(site_id)
        if not site:
            raise ValueError(f"no AX210 association profile configured for site {site_id!r}")
        # AP identity is shared across sites; only the Wi-Fi profile is local.
        bssid = identity_table(policy)["aps"].get(ap, {}).get("fronthaul", {}).get(band)
        if bssid is None:
            raise ValueError(f"no fronthaul BSSID configured for {ap}/{band}")
        result.pop("target_ap")
        result.pop("band")
        result.update(bssid=bssid, profile_uuid=site["profile_uuid"])
    bssid, profile = result.get("bssid"), result.get("profile_uuid")
    if (not isinstance(bssid, str) or not _MAC.fullmatch(bssid)
            or bssid == "00:00:00:00:00:00" or int(bssid[:2], 16) & 1):
        raise ValueError("bssid must be a nonzero unicast MAC address")
    if not isinstance(profile, str) or not _UUID.fullmatch(profile):
        raise ValueError("profile_uuid must use the hexadecimal 8-4-4-4-12 UUID format")
    return result


def _txpower_args(scanner, args, policy):
    """Validate before queueing. Only an omitted peer selects link-wide scope."""
    rule = policy["argument_rules_by_category"]["ap"]["ap.txpower.set"]
    if scanner not in identity_table(policy)["aps"]:
        raise ValueError("ap.txpower.set requires an AP target")
    if args.keys() - set(rule["allowed_keys"]):
        raise ValueError("use band, txpower and optional sta (robot name only)")
    if set(rule["required_keys"]) - args.keys():
        raise ValueError("band and txpower are required")
    if args["band"] not in rule["string_enums"]["band"]:
        raise ValueError("band must be 2.4G, 5G or 6G")
    value = args["txpower"]
    bounds = rule["integer_ranges"]["txpower"]
    if value not in rule["integer_alternatives"]["txpower"] and not (
        type(value) is int and bounds["min_inclusive"] <= value <= bounds["max_inclusive"]
    ):
        raise ValueError("txpower must be an integer from 1 to 30 dBm or 'auto'")
    result = dict(args)
    if "sta" in args:
        alias = result.pop("sta")
        mapping = payload_macs(policy)
        if not isinstance(alias, str) or alias.strip().lower() not in mapping:
            raise ValueError("unknown sta alias")
        mac = mapping[alias.strip().lower()]
        if (not isinstance(mac, str) or not _MAC.fullmatch(mac)
                or mac == "00:00:00:00:00:00" or int(mac[:2], 16) & 1):
            raise ValueError("invalid robot payload address in the device policy")
        result["sta_mac"] = mac.lower()
    return result


def _channel_args(scanner, args, policy):
    """Check primary channel geometry. The AP enforces local radio restrictions."""
    rule = policy["argument_rules_by_category"]["ap"]["ap.channel.set"]
    if scanner not in identity_table(policy)["aps"]:
        raise ValueError("ap.channel.set requires an AP target")
    if args.keys() != set(rule["required_keys"]):
        raise ValueError("supply exactly band, channel and bandwidth")
    band, primary, width = args["band"], args["channel"], args["bandwidth"]
    blocks = rule["channel_blocks"]
    if not isinstance(band, str) or band not in blocks:
        raise ValueError("band must be 2.4G, 5G or 6G")
    if type(width) is not int or str(width) not in blocks[band]:
        raise ValueError(f"bandwidth must be one of {', '.join(blocks[band])} MHz for {band}")
    step = 1 if band == "2.4G" else 4
    if type(primary) is not int or not any(
        lo <= primary <= hi and (primary - lo) % step == 0
        for lo, hi in blocks[band][str(width)]
    ):
        raise ValueError(f"invalid primary channel for {band} at {width} MHz")
    return dict(args)


def normalize_operator_args(scanner, action, args, policy, *, site_id=None):
    if action not in ("ap.txpower.set", "ap.channel.set", "ap.radio.set", "ap.qos.get", "ap.backhaul.steer", "system.shutdown", "sta.ap.associate"):
        return args
    if not isinstance(args, dict):
        raise ValueError("command args must be a JSON object")
    if action in ("ap.radio.set", "ap.qos.get"):
        rule = policy["argument_rules_by_category"]["ap"][action]
        if scanner not in identity_table(policy)["aps"]:
            raise ValueError(f"{action} requires an AP target")
        if args.keys() != set(rule["required_keys"]):
            raise ValueError(f"{action} requires exactly: {', '.join(rule['required_keys'])}")
        if args["band"] not in rule["string_enums"]["band"]:
            raise ValueError("band must be 2.4G, 5G or 6G")
        for key in rule.get("boolean_fields", ()):
            if type(args[key]) is not bool:
                raise ValueError(f"{key} must be a JSON boolean (true or false)")
        return dict(args)
    if action == "ap.txpower.set":
        return _txpower_args(scanner, args, policy)
    if action == "ap.channel.set":
        return _channel_args(scanner, args, policy)
    if action == "sta.ap.associate":
        return _association_args(args, policy, site_id)
    result = dict(args)
    if action == "system.shutdown":
        wait = args.get("time_to_wait", 60)
        if type(wait) is not int or wait <= 0:
            raise ValueError("time_to_wait must be a positive JSON integer; default is 60 seconds")
        if set(args) - {"time_to_wait", "_experiment"}:
            raise ValueError("unsupported shutdown arguments")
        result["time_to_wait"] = wait
        return result

    if set(args) - {"target_ap", "band", "backhaul_mac", "_experiment"}:
        raise ValueError("unsupported backhaul steering arguments")
    friendly = "target_ap" in args or "band" in args
    if friendly and "backhaul_mac" in args:
        raise ValueError("use target_ap + band OR backhaul_mac, not both")
    mapping = backhaul_macs(policy)
    if friendly:
        ap, band = args.get("target_ap"), args.get("band")
        if not isinstance(ap, str) or not isinstance(band, str):
            raise ValueError("target_ap and band must both be strings")
        ap, band = ap.strip().upper(), band.strip().upper()
        if ap == str(scanner).strip().upper():
            raise ValueError("an AP cannot steer its backhaul to itself")
        mac = mapping.get(ap, {}).get(band)
        if mac is None:
            raise ValueError("unknown target_ap/band mapping; use AP1..AP6 and 2.4G, 5G or 6G")
    else:
        mac = args.get("backhaul_mac")
    if not isinstance(mac, str) or not _MAC.fullmatch(mac.strip()):
        raise ValueError("backhaul_mac must be a six-octet colon-separated MAC address")
    mac = mac.strip().lower()
    own = mapping.get(str(scanner).strip().upper(), {})
    if mac in [str(v).strip().lower() for v in own.values()]:
        raise ValueError("an AP cannot steer its backhaul to itself")
    result.pop("target_ap", None)
    result.pop("band", None)
    result["backhaul_mac"] = mac
    return result
