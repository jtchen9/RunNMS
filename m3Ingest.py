from typing import Any, Dict
import hashlib

from fastapi import APIRouter, Body, HTTPException, Request

import config
import utility
import m1Registry

router = APIRouter()


@router.get('/scan/capabilities', tags=['3 Southbound Ingest (Pi→NMS)'])
def scan_capabilities():
    from monitor_ingest import SCHEMA, BeaconCatalog
    try:
        catalog = BeaconCatalog()
        tables = sorted(catalog.snapshots)
        error = ''
    except Exception as exc:
        tables, error = [], str(exc)
    return {'monitor_report': SCHEMA, 'ap_tables': tables, 'table_error': error}


@router.post('/ingest_monitor/{scanner}', tags=['3 Southbound Ingest (Pi→NMS)'])
async def ingest_monitor(scanner: str, request: Request):
    import json
    from monitor_ingest import accept
    m1Registry.require_whitelisted(scanner)
    body = await request.body()
    if len(body) > 2_000_000:
        raise HTTPException(413, 'Monitor report exceeds 2 MB')
    try:
        report = json.loads(body)
        receipt = accept(report, scanner, config, utility.local_ts())
    except (ValueError, TypeError, KeyError) as exc:
        raise HTTPException(422, str(exc))
    return receipt


@router.get('/scan/monitor/latest/{scanner}', tags=['3 Southbound Ingest (Pi→NMS)'])
def latest_monitor_report(scanner: str):
    import json
    m1Registry.require_whitelisted(scanner)
    value = config.r.get('nms:monitor:latest:' + scanner)
    result = json.loads(value) if value else {'status': 'no_monitor_report'}
    result['pending_uplink'] = config.r.xlen(config.key_uplink_stream(scanner))
    return result


# ===================
# 3) Ingest (opaque payload queued for uplink)
# ===================
@router.post("/ingest/{scanner}", tags=["3 Southbound Ingest (Pi→NMS)"])
async def ingest(
    scanner: str,
    payload: bytes = Body(
        ...,
        media_type="application/octet-stream",
        description="Opaque payload (JSON/CSV/binary). NMS will not parse.",
    ),
    request: Request = ...,
) -> Dict[str, Any]:
    m1Registry.require_whitelisted(scanner)

    body = payload
    received_at = utility.local_ts()
    size = len(body)
    sha256 = hashlib.sha256(body).hexdigest()

    try:
        payload_text = body.decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="payload must be utf-8 JSON text")

    key = config.key_uplink_stream(scanner)
    config.r.xadd(
        key,
        {
            "received_at": received_at,
            "size": str(size),
            "sha256": sha256,
            "payload_text": payload_text,
        },
        maxlen=config.UPLINK_MAXLEN,
        approximate=True,
    )

    config.r.sadd(config.KEY_REGISTRY, scanner)
    config.r.hset(config.key_scanner_meta(scanner), mapping={"last_seen": received_at})

    return {
        "status": "accepted",
        "scanner": scanner,
        "queued_in": key,
        "bytes": size,
        "sha256": sha256,
        "received_at": received_at,
    }
