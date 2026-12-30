from pathlib import Path
import json
import redis
import socket

# The backend dashboard name and the physical LAN site are independent.
# Keep routing reports to DemoRoom until the other dashboards are ready.
NMS_NORTHBOUND_BY_HOSTNAME = {
    "jt-lab": "DemoRoom",
    "jt-home": "TinyHome",
    "jt-office": "SharedOffice",
    "jt-laptop": "SharedOffice",
}
NMS_LAN_BY_HOSTNAME = {
    "jt-lab": "DemoRoom",
    "jt-home": "TinyHome",
    "jt-office": "SharedOffice",
    "jt-laptop": "SharedOffice",
}
hostname = socket.gethostname()
try:
    hostname_key = hostname.strip().lower()
    NMS_NAME = NMS_NORTHBOUND_BY_HOSTNAME[hostname_key]
    NMS_LAN_SITE = NMS_LAN_BY_HOSTNAME[hostname_key]
except KeyError:
    raise RuntimeError(
        f"Unknown NMS hostname {hostname!r}; check the hostname mappings in config.py"
    ) from None
# Physical residents, independent of online status and registration permission.
# When moving a device, edit both sites and update/restart the affected NMSs.
SITE_RESIDENTS = {
    "DemoRoom": {
        "aps": ("AP1", "AP4", "AP5", "AP6"),
        "robots": ("twin-scout-alpha", "twin-scout-bravo", "twin-scout-charlie",
                   "twin-scout-delta", "twin-scout-echo"),
    },
    "SharedOffice": {
        "aps": ("AP2",),
        "robots": ("twin-scout-foxtrot",),
    },
    "TinyHome": {
        "aps": ("AP3",),
        "robots": ("twin-scout-golf", "twin-scout-hotel",
                   "twin-scout-india", "twin-scout-julia"),
    },
}


def is_site_resident(scanner: str) -> bool:
    residents = SITE_RESIDENTS[NMS_LAN_SITE]
    return scanner in residents["aps"] or scanner in residents["robots"]


# Location requirements belong to the physical site, not to a robot or the
# northbound dashboard name. Robot whitelist flags cannot override this policy.
SITE_LOCATION_REQUIRED = {
    "DemoRoom": False,
    "TinyHome": False,
    "SharedOffice": False,
}


def site_location_required() -> bool:
    # Explicit lookup: an unconfigured site must not silently waive location.
    return SITE_LOCATION_REQUIRED[NMS_LAN_SITE]


# Single source for NMS locations in all sites, sent in each 10-second report.
# Metres: origin at the site's lower-left corner; +x right, +y upward.
# Edit each site's x/y here. None means unknown (no fabricated map position).
NMS_LOCATIONS = {
    "DemoRoom": {"mode": "fixed", "x": 5.9, "y": 2.8, "z": None},
    "SharedOffice": {"mode": "fixed", "x": 9.4, "y": 5.5, "z": None},
    "TinyHome": {"mode": "fixed", "x": 1.37, "y": 17.3, "z": None},
}
# NMS_NAME is the reported identity (NMS_ID is assigned from it below).
# Keep coordinates consistent with that identity during transitional routing.
NMS_LOCATION = dict(NMS_LOCATIONS[NMS_NAME])

# ======================
# Constants / Config  (NO getenv; lab-only hardcoded)
#
# NOTE:
# TLS verification is disabled for lab testing because backend runs HTTPS on port 80
# with incomplete certificate chain.
# MUST set WEB_VERIFY_TLS = True before production deployment.
# ======================
# WEB_BASE: str = "http://localhost:80"
WEB_BASE: str = "https://6g-private.com:80"
WEB_VERIFY_TLS = False

REDIS_URL: str = "redis://localhost:6379/0"
KEY_PREFIX: str = "nms:"  # Redis keyspace prefix

# ---- Time format (ONE format everywhere) ----
TIME_FMT: str = "%Y-%m-%d-%H:%M:%S"

# -----------------
# 1) Registry & Whitelist
# -----------------
KEY_REGISTRY: str = f"{KEY_PREFIX}registry:scanners"  # SET(scanner_name)

def key_scanner_meta(scanner: str) -> str:
    return f"{KEY_PREFIX}scanner:{scanner}:meta"  # HASH(...)

KEY_WHITELIST_SCANNER_META: str = f"{KEY_PREFIX}registry:whitelist_scanner_meta"
WHITELIST_SCHEMA_VERSION: int = 1
DEFAULT_LLM_WEBLINK: str = "https://chatgpt.com/"

# -------------------
# 2) Bootstrap (Bundles)
# -------------------
BUNDLE_DIR: Path = Path(r"D:\Data\_Action\_RunNMS\bundles")
KEY_BUNDLE_INDEX: str = f"{KEY_PREFIX}bundle:index"
BUNDLE_META_SCHEMA_VERSION: int = 1

# -----------------
# 3) Southbound Ingest (Pi→NMS)
# -----------------
UPLINK_MAXLEN: int = 50000
UPLOAD_ENABLED: bool = True

def key_uplink_stream(scanner: str) -> str:
    return f"{KEY_PREFIX}uplink:{scanner}"  # STREAM(opaque payloads)

# ---------------
# 4) Commands (Polling)
# ---------------
CMD_EXPIRE_SEC: int = 3600  # seconds

def key_cmd_stream(scanner: str) -> str:
    return f"{KEY_PREFIX}cmd:{scanner}"  # STREAM(commands)

def key_cmdack_stream(scanner: str) -> str:
    return f"{KEY_PREFIX}cmdack:{scanner}"  # STREAM(acks)

KEY_MOBILITY_CMD_STREAM: str = f"{KEY_PREFIX}mobility:cmd"
MOBILITY_LOOP_EVERY_SEC: int = 1
MOBILITY_LOOP_BATCH_LIMIT: int = 50
MOBILITY_POLL_STALE_SEC = 30  # Normal scanner-agent poll interval is 10 s.
MOBILITY_LINK_GRACE_SEC = 120
MOBILITY_LINK_CHECK_SEC = 10

# ------------------
# 5) Northbound (NMS → Web Server)
# ------------------
NMS_ID: str = NMS_NAME
WEB_API_KEY: str = ""  # optional in early dev

WEB_NMS_UPLOAD_URL: str = f"{WEB_BASE}/nms/upload_scan_batch"
WEB_NMS_STATUS_URL: str = f"{WEB_BASE}/nms/report_status"

# Experiment-level Data Lake northbound APIs.
#
# NMS keeps only the active local experiment registry in its own Redis.
# The webserver owns the permanent Data Lake Experiment level, including
# registration metadata and the two submitted CSV files.
WEB_NMS_EXPERIMENT_REGISTER_URL: str = f"{WEB_BASE}/nms/experiment/register"
WEB_NMS_EXPERIMENT_DELETE_URL: str = f"{WEB_BASE}/nms/experiment/delete"
WEB_NMS_EXPERIMENT_FINALIZE_URL: str = f"{WEB_BASE}/nms/experiment/finalize"

# Compatibility aliases used by m4Commands.py notification helpers.
WEB_NORTHBOUND_BASE_URL: str = WEB_BASE
WEB_NORTHBOUND_API_KEY: str = WEB_API_KEY

STATUS_EVERY_SEC: int = 10
NORTHBOUND_UPLOAD_EVERY_SEC: int = 60
# Internal NMS-only attribution window after experiment end_at.
# This is not sent to the web server; it only controls which experiment identity
# NMS attaches to 10-second and 1-minute northbound reports.
NORTHBOUND_EXPERIMENT_WRAPUP_SEC: int = 120
# Per-registration completion task; absent when no experiment is pending.
EXPERIMENT_COMPLETION_CHECK_SEC: int = 10
UPLOAD_BATCH_MAX_BYTES: int = 100_000  # scan/iperf3 POST cap
# One minute report can span several POSTs. Bound each drain by count and time.
SCAN_UPLOAD_MAX_POSTS_PER_CYCLE: int = 40
SCAN_UPLOAD_MAX_SECONDS_PER_CYCLE: float = 40.0
# Whole AP measurements are sent independently; verify web/proxy limits in live tests.
AP_UPLOAD_MAX_BYTES: int = 2_000_000
AP_UPLOAD_MAX_POSTS_PER_CYCLE: int = 12

KEY_NB_LAST_UPLOAD: str = f"{KEY_PREFIX}nb:last_upload"
KEY_NB_LAST_RESULT: str = f"{KEY_PREFIX}nb:last_result"
KEY_NB_LAST_STATUS: str = f"{KEY_PREFIX}nb:last_status"

KEY_NB_LAST_CMDS: str = f"{KEY_PREFIX}nb:last_cmds"
KEY_NB_LAST_CMDS_TIME: str = f"{KEY_PREFIX}nb:last_cmds_time"
KEY_NB_LAST_CMDS_ERR: str = f"{KEY_PREFIX}nb:last_cmds_err"

KEY_INTENT_VIDEO: str = f"{KEY_PREFIX}intent:video"
KEY_INTENT_VIDEO_TS: str = f"{KEY_PREFIX}intent:video_ts"

KEY_APPLIED_VIDEO: str = f"{KEY_PREFIX}applied:video"
KEY_APPLIED_VIDEO_TS: str = f"{KEY_PREFIX}applied:video_ts"

KEY_NB_LAST_UPLOAD_PAYLOAD: str = f"{KEY_PREFIX}nb:last_upload_payload"
KEY_NB_LAST_STATUS_PAYLOAD: str = f"{KEY_PREFIX}nb:last_status_payload"
NB_DEBUG_TTL_SEC: int = 48 * 3600

KEY_EXPERIMENT_REGISTRY: str = f"{KEY_PREFIX}experiment:registry"

# Persistent runtime debug flag.
# When true and no experiment runtime window is active, manual /cmd/_enqueue
# mobility commands are routed through the mobility state machine for
# interactive state-machine testing. /mobility/init resets this flag to false.
KEY_MOBILITY_STATE_MACHINE_TEST_ENABLED: str = f"{KEY_PREFIX}debug:mobility_state_machine_test_enabled"

# -------------------
# 6) AP command poll, status and performance upload
# -------------------
AP_UPLINK_MAXLEN: int = 20000
AP_STALE_TIMEOUT_SEC: int = 30

def key_ap_uplink_stream(scanner: str) -> str:
    return f"{KEY_PREFIX}ap_uplink:{scanner}"  # STREAM(AP performance payloads)

# -------------------
# 7) iperf3 Traffic (NMS-side)
# -------------------
# Robot-side passive reflector ports:
# NMS allocates from the free-port FIFO queue of each robot.
# Internet mode is opt-in per robot; blank host preserves original execution.
# Local managed servers use the upstream Ethernet address discovered at runtime.
# To use an external/public server, disable local management and set HOST below.

# Local iperf3 server
TRAFFIC_SERVER_HOST: str = ""
TRAFFIC_SERVER_PORTS = list(range(5200, 5240))  # shared pool for all robots
TRAFFIC_LOCAL_SERVER_ENABLED: bool = True
#
# Public iperf3 server
TRAFFIC_LOCAL_SERVER_ENABLED = True
# TRAFFIC_SERVER_HOST = "ping.online.net"
# TRAFFIC_SERVER_PORTS = list(range(5200, 5210))

TRAFFIC_LOCAL_IPERF3_BIN = r"D:\Data\Software\iperf3\iperf3.exe"
TRAFFIC_LOCAL_INTERFACE_ALIAS = (
    "乙太網路 12"
    if hostname.lower() == "jt-home"
    else "乙太網路"
)
TRAFFIC_LOCAL_BIND_IP = ""  # optional override; must exist on the interface above
TRAFFIC_LOCAL_EXCLUDED_SUBNET = "192.168.11.0/24"  # never bind to mesh LAN
TRAFFIC_LOCAL_LOG_DIR = Path(__file__).resolve().parent / "iperf3_server_logs"
TRAFFIC_LOCAL_CHECK_SECONDS = 5
TRAFFIC_LOCAL_LOCK_PORT = 51999  # local-only manager ownership guard
TRAFFIC_REMOTE_SCANNERS = [
    "twin-scout-alpha",
    "twin-scout-bravo",
    "twin-scout-charlie",
    "twin-scout-delta",
    "twin-scout-echo",
    "twin-scout-foxtrot",
    "twin-scout-golf",
    "twin-scout-hotel",
    "twin-scout-india",
    "twin-scout-julia",
]

TRAFFIC_PORT_START: int = 5201
TRAFFIC_PORT_END: int = 5212

# Internal NMS traffic command/event/result streams
TRAFFIC_CMD_MAXLEN: int = 20000
TRAFFIC_EVENT_MAXLEN: int = 20000
TRAFFIC_RESULT_MAXLEN: int = 20000

# Traffic worker loop
# Robot-client timing. Keep exact execute_at (Taiwan clock); never round a script.
TRAFFIC_ADVANCE_SEC = 25  # two normal poll opportunities; zero disables scheduling
TRAFFIC_LATE_SEC = 2.0    # no new process after this grace period
TRAFFIC_UDP_VALIDATION = False  # enable for validation runs, restart NMS
# Dedicated managed listeners: -J allows retrieval of the server receiver JSON.
# Only reserved while validation is enabled. Leave other servers unchanged.
TRAFFIC_VALIDATION_PORTS = list(range(5230, 5240))
TRAFFIC_LOOP_EVERY_SEC: int = 1
TRAFFIC_LOOP_BATCH_LIMIT: int = 50

# Temporary debug/runtime retention
# Keep short-lived runtime state only when needed.
TRAFFIC_TEMP_TTL_SEC: int = 48 * 3600

KEY_TRAFFIC_CMD_STREAM: str = f"{KEY_PREFIX}traffic:cmd"        # STREAM(NMS-internal timed traffic commands)
KEY_TRAFFIC_EVENT_STREAM: str = f"{KEY_PREFIX}traffic:events"   # STREAM(10-second traffic on/off/error events)
KEY_TRAFFIC_RESULT_STREAM: str = f"{KEY_PREFIX}traffic:results" # STREAM(1-minute completed iperf3 reports)

def key_traffic_temp_running(scanner: str, session_id: str) -> str:
    return f"{KEY_PREFIX}traffic:_temp:running:{scanner}:{session_id}"

def key_traffic_temp_ports(scanner: str) -> str:
    return f"{KEY_PREFIX}traffic:_temp:ports:{scanner}"

KEY_TRAFFIC_EVENT_TEMP_STREAM: str = f"{KEY_PREFIX}traffic:events:temp"  # STREAM(debug mirror of traffic events)
TRAFFIC_EVENT_TEMP_MAXLEN: int = 5000

# -------------------
# 8) Mobility
# -------------------
# Assets belong to the physical site, independently of northbound routing.
MOBILITY_SITE_NAME = NMS_LAN_SITE
MOBILITY_SITEMAP_ROOT = Path(__file__).resolve().parent / "sitemap"

def _resolve_mobility_site_name(site_name: str | None = None) -> str:
    return str(site_name or MOBILITY_SITE_NAME or NMS_NAME)

def mobility_site_dir(site_name: str | None = None) -> Path:
    return MOBILITY_SITEMAP_ROOT / _resolve_mobility_site_name(site_name)

def mobility_site_json_path(site_name: str | None = None) -> Path:
    return mobility_site_dir(site_name) / "site.json"

def mobility_restriction_map_path(site_name: str | None = None) -> Path:
    return mobility_site_dir(site_name) / "restriction_map.npy"

def mobility_tag_location_path(site_name: str | None = None) -> Path:
    return mobility_site_dir(site_name) / "tag_location.txt"

def mobility_script_authoring_config_dir(site_name: str | None = None) -> Path:
    return mobility_site_dir(site_name) / "script_authoring" / "config"

def mobility_macro_policy_path(site_name: str | None = None) -> Path:
    return mobility_script_authoring_config_dir(site_name) / "macro_policy.json"

def mobility_safety_policy_path(site_name: str | None = None) -> Path:
    return mobility_script_authoring_config_dir(site_name) / "safety_policy.json"

def _load_json_policy(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)

def load_mobility_macro_policy(site_name: str | None = None) -> dict:
    require_mobility_site(site_name)
    return _load_json_policy(mobility_macro_policy_path(site_name))

def load_mobility_safety_policy(site_name: str | None = None) -> dict:
    require_mobility_site(site_name)
    return _load_json_policy(mobility_safety_policy_path(site_name))

def require_mobility_site(site_name: str | None = None) -> None:
    site = _resolve_mobility_site_name(site_name)
    if not SITE_LOCATION_REQUIRED[site]:
        raise RuntimeError(f"Mobility is not enabled at site {site}")

def mobility_bump_crossing_macros(site_name: str | None = None) -> dict:
    return dict(load_mobility_macro_policy(site_name).get("macros", {}) or {})

def mobility_robot_safety_radius_m(site_name: str | None = None) -> float:
    policy = load_mobility_safety_policy(site_name)
    return float(policy["robot_safety_radius_m"])

# Kept only for old code references; new code should call mobility_restriction_map_path().
MOBILITY_STATIC_RESTRICTION_MAP_NPY = str(mobility_restriction_map_path())

# Runtime should read world size from site.json.
# Grid resolution fallback is kept for legacy/debug helpers that need a default.
MOBILITY_GRID_RESOLUTION_M = 0.1

# Site-specific robot-to-robot safety radius.
#
# The authoritative value lives in:
#   sitemap/<site_name>/script_authoring/config/safety_policy.json
#
# Keep this public constant name for existing runtime modules. The value is now
# loaded from the same site policy JSON that CommonCheckers uses, so callers do
# not need to change their interface while avoiding duplicate definitions.
# None means unavailable, never a fabricated safety radius.
MOBILITY_ROBOT_RESTRICT_RADIUS_M = (
    mobility_robot_safety_radius_m() if site_location_required() else None
)
# -------- Mobility correction thresholds --------

# Ignore very small residual position errors. Used by S5.
MOBILITY_POS_IGNORE_THRESH_M = 0.05

# Precision-tolerance gate used by S5 before issuing the first correction.
# A first result within 0.15 m is accepted without correction. A result between
# 0.15 m and this limit may receive one correction when location confidence is
# sufficient. A result above this limit stops the experiment.
MOBILITY_FIRST_CORRECTION_MAX_M = 0.40

# Precision-tolerance gate used by S5 after the single allowed correction.
# A residual at or below this value is accepted; a larger residual stops the
# experiment. This intentionally matches the first-result hard limit.
MOBILITY_POST_CORRECTION_FAIL_THRESH_M = 0.30

# Opt in with MOBILITY_S8_ENABLED=True for supervised testing. Supersedes
# the legacy view and landing switches when active; keep off until qualified.
MOBILITY_S8_V2_ENABLED = False


# -------- Site-specific mobility macros --------
# NMS-only macro actions. These are never sent directly to robots.
MOBILITY_MACRO_IN2OUT = "mobility.in2out"
MOBILITY_MACRO_OUT2IN = "mobility.out2in"
MOBILITY_SITE_MACRO_ACTIONS = {
    MOBILITY_MACRO_IN2OUT,
    MOBILITY_MACRO_OUT2IN,
}

# Site-specific bump-crossing macro geometry.
#
# The authoritative values live in:
#   sitemap/<site_name>/script_authoring/config/macro_policy.json
#
# Keep this public constant name for existing runtime modules. The value is now
# loaded from the same site policy JSON that CommonCheckers uses, so callers do
# not need to change their interface while avoiding duplicate definitions.
MOBILITY_BUMP_CROSSING_MACROS = (
    mobility_bump_crossing_macros() if site_location_required() else {}
)

# Script-level policy. Low-level turn-move-turn commands may still be generated
# internally by NMS, but experiment CSVs should use semantic movement/macro actions.
MOBILITY_SCRIPT_BLOCKED_ACTIONS = {
    "mobility.turn",
    "mobility.turn_move_turn.forward",
    "mobility.turn_move_turn.backward",
}
MOBILITY_SCRIPT_ALLOWED_ACTIONS = {
    "mobility.report.location",
    "mobility.move",
    "mobility.move2scan",
    MOBILITY_MACRO_IN2OUT,
    MOBILITY_MACRO_OUT2IN,
}


# Dynamic obstacle freshness.
# A powered-off / put-away robot must not remain as a phantom blocker.
MOBILITY_DYNAMIC_OBSTACLE_TTL_SEC = 120

# -----------------------------
# Mobility report interception
# -----------------------------
# Production-code debug outlet for NMS state-machine tests.
#
# Important design:
# - The outlet exists in production code.
# - It is normally inactive.
# - testSM scripts enable it at runtime by Redis key.
# - No config.py edit or NMS restart is needed per test.
#
# Kill switch:
#   Set MOBILITY_REPORT_INTERCEPT_AVAILABLE = False to disable this feature entirely.
#
# Runtime enable keys:
#   nms:debug:mobility_report_intercept:enabled
#   nms:debug:mobility_report_intercept:enabled:<scanner>
#
# Rule key:
#   nms:debug:mobility_report_intercept:<scanner>
#
# Event stream:
#   nms:debug:mobility_report_intercept:events
MOBILITY_REPORT_INTERCEPT_AVAILABLE = True
MOBILITY_REPORT_INTERCEPT_KEY_PREFIX = f"{KEY_PREFIX}debug:mobility_report_intercept:"
MOBILITY_REPORT_INTERCEPT_ENABLE_KEY = f"{KEY_PREFIX}debug:mobility_report_intercept:enabled"
MOBILITY_REPORT_INTERCEPT_EVENT_STREAM = f"{KEY_PREFIX}debug:mobility_report_intercept:events"

# ==================
# Runtime init
# ==================
BUNDLE_DIR.mkdir(parents=True, exist_ok=True)
r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
