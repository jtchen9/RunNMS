"""Whitelist-owned preparation policy; CSV contents cannot waive mobility."""
import math


def pose_required(scanner):
    import m1Registry
    meta = m1Registry.whitelist_meta_get(scanner)
    return m1Registry._bool_from_meta(meta, "mobility_pose_required_on_register", True)


def mobility_positions(manifest):
    # Existing in-progress manifests keep the original behavior.
    return [p for p in manifest["initial_positions"] if p.get("pose_required", True)]


def apply_policy(manifest):
    import config, m1Registry
    names = {c["scanner"] for c in manifest["commands"] if c["action"] != "scan.channel.refresh"}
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
            raise ValueError(f"{name}: column J requires (x, y); whitelist requires mobility preparation")
    for c in manifest["commands"]:
        if (c["category"].lower() == "mobility" or c["action"].startswith("mobility.")) and not policy.get(c["scanner"], True):
            raise ValueError(f"Row {c['row_number']}: mobility commands are not allowed for {c['scanner']} when mobility_pose_required_on_register=false")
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
            raise ValueError("Whitelist preparation policy changed for " + p["scanner"] + "; delete and register the experiment again")
