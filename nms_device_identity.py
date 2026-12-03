"""Process-lifetime identity snapshot and startup delivery acknowledgement."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

from sitemap.CommonCheckers.checker.device_identity import identity_table


class StartupIdentity:
    def __init__(self, policy_path):
        policy = json.loads(Path(policy_path).read_text(encoding="utf-8-sig"))
        self._table = deepcopy(identity_table(policy))
        canonical = json.dumps(self._table, sort_keys=True, separators=(",", ":"))
        self.revision = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self.acknowledged = False

    def attach(self, snapshot):
        """Return a fresh payload; never mutate caller data or the frozen table."""
        payload = dict(snapshot)
        payload.pop("device_identity", None)
        payload.pop("device_identity_revision", None)
        if not self.acknowledged:
            payload["device_identity"] = deepcopy(self._table)
            payload["device_identity_revision"] = self.revision
        return payload

    def acknowledge(self, response):
        """Called only after HTTP success; generic status acceptance is insufficient."""
        if (isinstance(response, dict) and response.get("status") == "ok"
                and response.get("device_identity_ack") == self.revision):
            self.acknowledged = True


# Read exactly once per NMS process. Configuration changes require NMS restart.
startup_identity = StartupIdentity(
    Path(__file__).resolve().parent / "sitemap/CommonCheckers/config/script_policy.json"
)
