"""Site-owned preparation policy; robot metadata and CSV cannot waive location."""
import math


def pose_required(scanner):
    # Keep the scanner argument for existing readiness/preparation callers.
    import config
    return config.site_location_required()


def mobility_positions(manifest):
    # Existing in-progress manifests keep the original behavior.
    return [p for p in manifest["initial_positions"] if p.get("pose_required", True)]


def apply_policy(manifest):
    import config, m1Registry
    names = {c["scanner"] for c in manifest["commands"]}
    names.update(p["scanner"] for p in manifest["initial_positions"])
    for name in names:
        m1Registry.require_whitelisted(name)
    policy = {}
    for p in manifest["initial_positions"]:
        name = p["scanner"]
        required = pose_required(name)
        policy[name] = required
        p["pose_required"] = required
        if required and any(p.get(k) is None or not math.isfinite(p[k]) for k in ("x_m", "y_m")):
            raise ValueError(f"{name}: column J requires (x, y); site {config.NMS_LAN_SITE} requires mobility preparation")
    for c in manifest["commands"]:
        if (c["category"].lower() == "mobility" or c["action"].startswith("mobility.")) and not policy.get(c["scanner"], True):
            raise ValueError(f"Row {c['row_number']}: mobility commands are not allowed for {c['scanner']} at site {config.NMS_LAN_SITE}, where location is not required")
    # AP identity comes from NMS registration, not a DemoRoom-only roster file.
    aps = {c["scanner"] for c in manifest["commands"] if c["category"].lower() in {"ap", "ap_meta"}}
    for name in aps:
        if config.r.hgetall(config.key_scanner_meta(name)).get("device_type", "").lower() != "ap":
            raise ValueError(f"AP command target is not a registered AP: {name}")
    manifest["validated_ap_scanners"] = sorted(aps)
    return manifest


def check_policy_unchanged(manifest):
    # Fail the attempt instead of silently switching preparation requirements.
    for p in manifest["initial_positions"]:
        if "pose_required" in p and pose_required(p["scanner"]) != p["pose_required"]:
            raise ValueError("Site preparation policy changed for " + p["scanner"] + "; delete and register the experiment again")
