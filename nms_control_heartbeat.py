"""Control liveness only: no command dequeue, result ACK or mobility transition."""
import json

PROTOCOL = 'native-control-v1'


def record_heartbeat(scanner, status_report, peer, config, utility, registry):
    registry.require_whitelisted(scanner)
    now = utility.local_ts()
    updates = {'device_type': 'robot', 'last_seen': now,
               'last_control_heartbeat': now}
    if peer:
        updates['last_control_heartbeat_ip'] = peer
    if status_report:
        interfaces = status_report.get('wifi_interfaces')
        updates['wifi_interfaces_json'] = json.dumps(
            interfaces if isinstance(interfaces, dict) else {}, ensure_ascii=False)
        for field in ('wifi_status', 'scan_status', 'voice_status'):
            value = status_report.get(field)
            if isinstance(value, dict):
                updates[field + '_json'] = json.dumps(value, ensure_ascii=False)
        updates['last_status_report'] = now
    config.r.hset(config.key_scanner_meta(scanner), mapping=updates)
    config.r.sadd(config.KEY_REGISTRY, scanner)
    return {'status': 'ok', 'protocol': PROTOCOL, 'server_now': now}
