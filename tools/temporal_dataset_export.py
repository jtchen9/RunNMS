"""Temporal-only package export. Original counters are never prorated at clips."""
import csv
import hashlib
import io
import json
from pathlib import Path
import uuid
import tempfile
import zipfile
import temporal_dataset_core as core

SCHEMA = 'autolab-temporal-dataset-v1'
# Strip spatial observations even when embedded in traffic-related context.
SPATIAL = {'location', 'pose', 'position', 'coordinates', 'heading_deg', 'x_m', 'y_m',
           'z_m', 'rssi', 'rssi_dbm', 'signal', 'signal_avg', 'signal_dbm',
           'signal_avg_dbm', 'scan_results', 'scan_by_robot', 'wifi_scan', 'bss', 'layout'}


def temporal_only(obj):
    if isinstance(obj, list): return [temporal_only(x) for x in obj]
    if isinstance(obj, dict):
        return {k: temporal_only(v) for k,v in obj.items()
                if k.lower() not in SPATIAL and not k.lower().startswith(('rssi_', 'location_', 'pose_'))}
    return obj


def canonical(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def offset(src, timestamp, fmt=None):
    return (core.parse_time(timestamp,fmt)-src.origin).total_seconds()


def identity(src):
    snap = src.session.get('device_identity_snapshot') or src.archive.get('device_identity_snapshot') or {}
    return temporal_only(snap)


def peer_identity(snapshot, mac):
    table=snapshot.get('device_identity',{}) if snapshot.get('available') else {}
    for robot, entry in table.get('robots',{}).items():
        for role, iface in entry.get('interfaces',{}).items():
            if str(iface.get('mac','')).lower()==str(mac).lower():
                return dict(device_id=robot,label=entry.get('label',robot),interface_role=role)
    return dict(device_id=None,label=mac,interface_role='unknown')


def export_dataset(sources, clips, output):
    output=Path(output)
    if output.exists(): raise FileExistsError(f'Move the previous output ZIP before rerunning: {output}')
    first=next(iter(sources.values()))
    observations=[];results=[];events=[];commands=[];references={};quality=[];windows={}
    def add(kind,src,key,data):
        rid=kind+'_'+hashlib.sha256(canonical([src.manifest['site_id'],src.manifest['experiment_id'],src.manifest['session_uid'],key]).encode()).hexdigest()[:24]
        clean=temporal_only(data)
        if rid in references and references[rid]['data']!=clean:
            raise ValueError(f'Conflicting repeated source record: {rid}')
        references[rid]=dict(record_id=rid,kind=kind,session_id=src.session_id,
                            session_uid=src.manifest['session_uid'],data=clean)
        return rid
    def timing(src,start,end,clip,fmt=None):
        if not start or not end: return None
        a,b=offset(src,start,fmt),offset(src,end,fmt)
        return core.interval_mapping(a,b,clip)
    for clip in clips:
        src=sources[clip['session_id']];snap=identity(src);seen=set()
        def provenance(mid,rid):
            return dict(clip_id=clip['clip_id'],source_record_id=rid,measurement_id=mid,
                        session_id=src.session_id,session_uid=src.manifest['session_uid'])
        for measurement in src.measurements:
            mid=measurement['measurement_id']
            for ap in measurement['raw']['ap_traffic_reports']:
                raw=ap.get('raw') or {}; apid=ap.get('ap_id') or raw.get('device_name')
                mapped=timing(src,raw.get('time_start'),raw.get('time_end'),clip,raw.get('time_format'))
                if not mapped:
                    if not raw.get('time_start') or not raw.get('time_end'):
                        raise ValueError(f'AP sampling timestamps missing: {mid}')
                    continue
                key=(apid,raw['time_start'],raw['time_end']);rid=add('ap',src,key,ap)
                if rid in seen:continue
                seen.add(rid)
                windows.setdefault((clip['clip_id'],apid),[]).append((mapped['dataset_start_sec'],mapped['dataset_end_sec']))
                if raw.get('format_version')!=2 or not isinstance(raw.get('peers'),list):
                    raise ValueError(f'Unsupported AP format in {mid}; expected format_version=2 with peers')
                for peer_index,peer in enumerate(raw['peers']):
                    for record_index,record in enumerate(peer.get('records',[])):
                        if 'category' not in record:continue
                        observations.append(dict(**provenance(mid,rid),**mapped,
                            observation_id=f"{clip['clip_id']}:{rid}:{peer_index}:{record_index}",
                            ap_id=apid,peer_mac=peer.get('peer_mac'),peer_type=peer.get('peer_type'),
                            **peer_identity(snap,peer.get('peer_mac')),
                            interface=peer.get('interface'),radio=peer.get('radio'),link_id=peer.get('link_id'),
                            freq_mhz=peer.get('freq_mhz'),direction=record.get('direction'),category=record.get('category'),
                            counter_reset=bool(peer.get('counter_reset')),
                            reported_interval_sec=raw.get('interval_s'),
                            measurements=temporal_only({k:v for k,v in record.items() if k not in {'direction','category'}})))
                    if peer.get('counter_reset'):
                        quality.append(dict(**provenance(mid,rid),kind='peer_counter_reset',peer_mac=peer.get('peer_mac'),**mapped))
                for radio in raw.get('radios',[]):
                    if radio.get('counter_reset'):
                        quality.append(dict(**provenance(mid,rid),kind='radio_counter_reset',radio=radio.get('radio'),**mapped))
            for session in measurement['raw']['iperf3_sessions']:
                start,end=session.get('started_at'),session.get('completion_time')
                mapped=timing(src,start,end,clip,session.get('time_format'))
                unknown=not start or not end
                if mapped is None:
                    # Keep failed/untimed results at their recorded report time, explicitly flagged.
                    stamp=end or start or measurement.get('time_local')
                    t=offset(src,stamp,session.get('time_format'))
                    if start and end and offset(src,end)>offset(src,start):continue
                    if not clip['source_start_sec']<=t<clip['source_end_sec']:continue
                    mapped=dict(source_offset_sec=t,dataset_offset_sec=t-clip['source_start_sec']+clip['dataset_start_sec'],timing_unknown=unknown)
                key=(session.get('scanner'),session.get('execution_id') or session.get('session_id'),start,end)
                rid=add('iperf3',src,key,session)
                if rid in seen:continue
                seen.add(rid)
                results.append(dict(**provenance(mid,rid),**mapped,traffic_session_id=session.get('session_id'),
                                    robot_id=session.get('scanner'),status=session.get('status')))
                if unknown or session.get('status')!='ok':
                    quality.append(dict(**provenance(mid,rid),kind='traffic_result_issue',status=session.get('status'),timing_unknown=unknown))
        for ev in src.traffic_events:
            t=offset(src,ev['time_local'],ev.get('time_format'))
            if not clip['source_start_sec']<=t<clip['source_end_sec']:continue
            rid=add('event',src,ev['event_id'],ev)
            if rid in seen:continue
            seen.add(rid)
            events.append(dict(clip_id=clip['clip_id'],source_record_id=rid,source_offset_sec=t,
                               dataset_offset_sec=t-clip['source_start_sec']+clip['dataset_start_sec']))
        for row_number,row in enumerate(csv.DictReader(io.StringIO(src.command_csv.decode('utf-8-sig'))),2):
            if row.get('category')!='traffic':continue
            t=float(row['t_offset_sec']);args=json.loads(row.get('args_json') or '{}')
            duration=float(args.get('duration_sec',0))
            mapped=core.interval_mapping(t,t+duration,clip) if duration>0 else None
            if not mapped and not clip['source_start_sec']<=t<clip['source_end_sec']:continue
            commands.append(dict(clip_id=clip['clip_id'],session_id=src.session_id,source_row=row_number,
                scanner=row.get('scanner'),action=row.get('action'),args=temporal_only(args),
                source_offset_sec=t,dataset_offset_sec=t-clip['source_start_sec']+clip['dataset_start_sec'],
                overlap=mapped))
    # No synthetic zero rows. Gaps include uncovered leading/trailing clip portions.
    all_aps={apid for _,apid in windows}
    for clip in clips:
        for apid in sorted(all_aps):
            cursor=clip['dataset_start_sec']
            for a,b in sorted(windows.get((clip['clip_id'],apid),[])):
                if a>cursor:quality.append(dict(kind='ap_coverage_gap',clip_id=clip['clip_id'],ap_id=apid,start_sec=cursor,end_sec=a))
                if a<cursor:quality.append(dict(kind='overlapping_ap_windows',clip_id=clip['clip_id'],ap_id=apid,start_sec=a,end_sec=min(cursor,b)))
                cursor=max(cursor,b)
            if cursor<clip['dataset_end_sec']:quality.append(dict(kind='ap_coverage_gap',clip_id=clip['clip_id'],ap_id=apid,start_sec=cursor,end_sec=clip['dataset_end_sec']))
    counts=dict(ap_reports=sum(r['kind']=='ap' for r in references.values()),
                iperf3_results=sum(r['kind']=='iperf3' for r in references.values()),
                traffic_events=sum(r['kind']=='event' for r in references.values()),
                observations=len(observations),planned_traffic_commands=len(commands),quality_flags=len(quality))
    source_info=[]
    for src in sources.values():
        source_info.append(dict(site_id=src.manifest['site_id'],experiment_id=src.manifest['experiment_id'],
            session_id=src.session_id,session_uid=src.manifest['session_uid'],source_zip_sha256=src.sha256,
            source_origin=src.session['start_at'],planned_duration_sec=src.planned_duration,
            available_end_sec=src.available_end,partial=bool(src.archive.get('partial')),device_identity_snapshot=identity(src)))
    data={
        'dataset.json':dict(schema_version=SCHEMA,dataset_id=str(uuid.uuid5(uuid.NAMESPACE_URL, 'autolab:temporal:'+canonical([first.manifest['site_id'],first.manifest['experiment_id']]))),site_id=first.manifest['site_id'],experiment_id=first.manifest['experiment_id'],
            duration_sec=clips[-1]['dataset_end_sec'],counts=counts,time_unit='seconds',simulated_start=None,
            disclosure='Recorded AP observations and traffic-session references; traffic generation type is described by the source experiment.',
            clip_boundary_policy='Do not learn cross-clip intervals by default',
            counter_policy='Original counters cover source intervals, not clipped overlap; no prorating or ALL/category summation'),
        'clips.json':clips,'sources.json':source_info,'quality.json':quality,
        'observations.jsonl':observations,'references/iperf3_results.jsonl':results,
        'references/traffic_events.jsonl':events,'references/planned_commands.jsonl':commands,
        'records/temporal_records.jsonl':list(references.values())}
    contents={}
    for name,obj in data.items():
        contents[name]=(('\n'.join(canonical(x) for x in obj)+'\n') if name.endswith('.jsonl') else json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode('utf-8')
    manifest=dict(schema_version=SCHEMA,files=[dict(path=n,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()) for n,b in sorted(contents.items())])
    output.parent.mkdir(parents=True,exist_ok=True)
    # Build privately; never leave a half-written package at the requested path.
    with tempfile.TemporaryFile() as temp:
        with zipfile.ZipFile(temp,'w',compression=zipfile.ZIP_DEFLATED) as z:
            for name,b in contents.items():z.writestr(name,b)
            z.writestr('manifest.json',json.dumps(manifest,indent=2))
        temp.seek(0)
        created=False
        try:
            with output.open('xb') as f:
                created=True
                for chunk in iter(lambda:temp.read(1024*1024),b''):f.write(chunk)
        except Exception:
            if created:output.unlink(missing_ok=True)
            raise
    return dict(output_zip=str(output),duration_sec=clips[-1]['dataset_end_sec'],counts=counts)
