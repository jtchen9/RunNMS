"""Export synchronized temporal observations. No learning, capacity or risk model.

Synthetic fixture and real DataLake AP v3 mappings are separate.
"""
from pathlib import Path
from datetime import datetime
import csv
import hashlib
import io
import json
import tempfile
import uuid
import zipfile
import temporal_dataset_core as core
import temporal_ap_v3
import temporal_ap_topology
import temporal_backhaul
import ap_qos
import movement_evidence

SCHEMA = 'autolab-temporal-dataset-v2'
METADATA = ('dataset','clips','sources','quality','capabilities')
STREAMS = dict(observations='observations.jsonl',radio_observations='radio_observations.jsonl',
               topology='topology.jsonl',deliveries='deliveries.jsonl',records='records/source_records.jsonl',
               validation_references='references/validation_references.jsonl')
OPTIONAL_STREAMS = dict(robot_associations='robot_associations.jsonl')
PEER_KEYS = ('device_id','label','peer_mac','interface_role','peer_type','interface','radio','link_id',
             'freq_mhz','band','channel','channel_width_mhz','bssid','serving_ap','peer_ap')


def digest(obj):
    return hashlib.sha256(core.canonical(obj).encode()).hexdigest()


def write_package(path, data):
    """Write atomically with deterministic ZIP metadata; never overwrite an output."""
    path = Path(path)
    if path.exists():
        raise FileExistsError('Move the previous output before rebuilding: '+str(path))
    members = {k+'.json':core.canonical(data[k]).encode() for k in METADATA}
    members.update({member:''.join(core.canonical(x)+'\n' for x in data[k]).encode() for k,member in (STREAMS | OPTIONAL_STREAMS).items() if k in data})
    if data.get('movement_evidence'):
        members['movement_evidence.jsonl'] = ''.join(
            core.canonical(x)+'\n' for x in data['movement_evidence']).encode()
    manifest = dict(schema_version=SCHEMA,files=[dict(path=n,bytes=len(v),sha256=hashlib.sha256(v).hexdigest()) for n,v in sorted(members.items())])
    members['manifest.json'] = core.canonical(manifest).encode()
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as temp:
        stage = Path(temp)/'dataset.zip'
        with zipfile.ZipFile(stage,'w',compression=zipfile.ZIP_DEFLATED) as z:
            for name,value in sorted(members.items()):
                info=zipfile.ZipInfo(name,date_time=(2026,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
                z.writestr(info,value)
        # Exclusive create protects an existing artifact even if another writer races.
        with path.open('xb') as target:
            target.write(stage.read_bytes())
    return manifest


def build_data(sources, clips):
    if next(iter(sources.values())).archive:
        return build_archive_data(sources, clips)
    out={k:[] for k in (*METADATA,*STREAMS)};out['clips']=clips
    records={};first=next(iter(sources.values())); refid={}
    def record(s,kind,key,payload):
        rid=kind+'_'+digest([s.session_id,s.sha256,key])[:24]
        row=dict(record_id=rid,kind=kind,session_id=s.session_id,session_uid=s.session_uid,
                 synthetic=kind!='ancestor_ap',data=payload)
        core.require(rid not in records or records[rid]==row,'Conflicting source record')
        records[rid]=row
        return rid
    for s in sources.values():
        for r in s.reports+s.statuses:
            refid[s.session_id,r['report_id']]=record(s,'ap' if r['kind']=='traffic_minute' else 'status',r['report_id'],r)
        for r in s.original_records:
            record(s,'ancestor_ap',r['record_id'],r)
        out['sources'].append(dict(site_id=s.reports[0]['site_id'],experiment_id=s.reports[0]['experiment_id'],
            session_id=s.session_id,session_uid=s.session_uid,source_origin=s.origin.isoformat(),
            available_end_sec=s.available_end,source_zip_sha256=s.sha256,synthetic=True,
            adapter=core.SOURCE_SCHEMA,device_identity_snapshot=s.identity,lineage=s.lineage,
            source_metadata=s.meta))
        out['capabilities'].append(dict(session_id=s.session_id,adapter=core.SOURCE_SCHEMA,
            status='synthetic_assumptions_pending_feasibility',assumptions=s.assumptions,
            note='Actual support is determined per metric/record, never by version alone. No real firmware capability is certified.'))
        for kind,rows in s.references.items():
            for index,row in enumerate(rows):
                out['validation_references'].append(dict(reference_id=digest([s.session_id,kind,index]),
                    session_id=s.session_id,kind=kind,learner_input=False,
                    clock='original_experiment' if kind=='planned_commands' else 'fixture_source',data=row))
    def base(s,c,r):
        return dict(clip_id=c['clip_id'],session_id=s.session_id,session_uid=s.session_uid,
            source_record_id=refid[s.session_id,r['report_id']],report_id=r['report_id'],ap_id=r['ap_id'],
            boot_id=r['boot_id'],synthetic=True,assumption_ids=r['assumption_ids'])
    def emit(s,c,r,stream,identity,w,metric_name,m,group,representation,extra=None):
        a,b=core.window(w,s.origin);mapping=core.interval_mapping(a,b,c)
        if mapping is None:return
        core.require(isinstance(m,dict) and m.get('origin')=='synthetic','Missing synthetic measurement origin')
        core.require('value' in m and 'quality' in m and 'unit' in m and 'population' in m,'Incomplete measurement semantics')
        row=base(s,c,r)|identity|mapping
        row.update(metric=metric_name,measurement=m,measurement_window=w,
            elapsed_sec=w['elapsed_sec'],representation=representation,
            accounting_group_id=digest([s.session_id,r['report_id'],group,metric_name]),
            source_path=group,source_kind=identity.get('counting_point','radio'),
            aggregation_rule='choose_native_bins_or_minute_total_never_both',
            usable_for_learning=m['quality']=='valid' and m['value'] is not None and not mapping['truncated_start'] and not mapping['truncated_end'])
        if extra:row.update(extra)
        row['series_id']=digest([s.session_id,{k:row.get(k) for k in ('ap_id','peer_mac','radio','interface','link_id','freq_mhz','direction','category','metric','source_kind','representation')}])[:24]
        row['observation_id']=digest([c['clip_id'],row['accounting_group_id'],a,b,representation])[:32]
        out[stream].append(row)
        if m['quality']!='valid' or mapping['truncated_start'] or mapping['truncated_end']:
            out['quality'].append(dict(clip_id=c['clip_id'],observation_id=row['observation_id'],source_record_id=row['source_record_id'],
                kind=m['quality'] if m['quality']!='valid' else 'clipped_window',dataset_start_sec=row['dataset_start_sec'],dataset_end_sec=row['dataset_end_sec']))
    for c in clips:
        s=sources[c['session_id']];used=set()
        for r in s.reports:
            a,b=core.window(r['window'],s.origin)
            if not core.interval_mapping(a,b,c):continue
            used.add(r['report_id'])
            for pi,p in enumerate(r['peers']):
                ident={k:p.get(k) for k in PEER_KEYS};ident['interface_role']=ident.get('interface_role') or 'unknown'
                for ri,rec in enumerate(p['records']):
                    ident2=ident|{k:rec[k] for k in ('category','direction','counting_point','classification_coverage')}
                    group=f'peers/{pi}/records/{ri}'
                    for binrow in rec['bins']:
                        for name in ('bytes','packets'):
                            if name in binrow:emit(s,c,r,'observations',ident2,binrow['window'],name,binrow[name],group,'native_bin')
                    for name in ('bytes','packets'):
                        if 'minute_'+name in rec:
                            has_bins=any(name in x for x in rec['bins'])
                            emit(s,c,r,'observations',ident2,rec['window'],name,rec['minute_'+name],group,
                                 'minute_total' if has_bins else 'native_minute')
                    if 'rx_transmissions' in rec:
                        pair=rec['rx_transmissions'];pairid=digest([s.session_id,r['report_id'],group,'rx_pair'])
                        for name in ('count','duration'):
                            emit(s,c,r,'observations',ident2,pair['window'],'rx_ppdu_'+name,pair[name],group,'native_minute',
                                dict(pair_id=pairid,population_match=pair['population_match']))
            # Backhaul uses the same peer/direction/category semantics; a single-AP
            # fixture has no link evidence. Reject silently omitted nonempty arrays.
            core.require(not r['backhaul']['peers'],'Nonempty backhaul needs a confirmed fixture mapper; do not silently omit it')
            for ri,radio in enumerate(r['radios']):
                ident={k:radio.get(k) for k in ('radio','band','freq_mhz','channel','channel_width_mhz')}
                ident.update(direction='radio',category=None,counting_point='radio_survey')
                group=f'radios/{ri}/survey'
                for binrow in radio['survey_bins']:
                    for name in ('active_ms','busy_ms'):
                        emit(s,c,r,'radio_observations',ident,binrow['window'],name,binrow[name],group,'native_bin')
                for name,m in radio['survey_minute'].items():
                    emit(s,c,r,'radio_observations',ident,radio['window'],name,m,group,
                         'minute_total' if name in ('active_ms','busy_ms') else 'native_minute')
                tx=radio['tx']; pairid=digest([s.session_id,r['report_id'],'radio_tx',ri])
                for name in ('ppdus_tried_total','ppdu_duration_sum_us'):
                    emit(s,c,r,'radio_observations',ident|dict(direction='ap_tx',counting_point='radio_firmware'),tx['window'],name,tx[name],f'radios/{ri}/tx','native_minute',dict(pair_id=pairid,population_match=tx['population_match']))
                emit(s,c,r,'radio_observations',ident|dict(direction='ap_rx',counting_point='radio_firmware'),radio['rx']['window'],'ppdus',radio['rx']['ppdus'],f'radios/{ri}/rx','native_minute')
        # Snapshots are points, not invented holds. Include nearest predecessor and
        # successor for cut-boundary context, explicitly flagged outside the clip.
        timed=sorted(((core.parse_time(r['observed_at'])-s.origin).total_seconds(),r) for r in s.statuses)
        selected=[(t,r) for t,r in timed if c['source_start_sec']<=t<=c['source_end_sec']]
        before=[x for x in timed if x[0]<c['source_start_sec']];after=[x for x in timed if x[0]>c['source_end_sec']]
        selected=before[-1:]+selected+after[:1]
        for t,r in selected:
            core.require(abs(t-r['offset_sec'])<1e-6,'Status clock mismatch')
            used.add(r['report_id'])
            out['topology'].append(base(s,c,r)|dict(topology_id=digest([c['clip_id'],r['report_id']])[:32],source_offset_sec=t,
                dataset_offset_sec=t-c['source_start_sec']+c['dataset_start_sec'],observed_at=r['observed_at'],
                boundary_context=not c['source_start_sec']<=t<c['source_end_sec'],
                interpretation='snapshot_only_no_assumed_hold',interfaces=r['interfaces'],associations=r['associations'],upstream=r['upstream']))
        # Report coverage is separate from classification or an invalid counter.
        for ap_id in sorted({r['ap_id'] for r in s.reports}):
            spans=[]
            for r in s.reports:
                if r['ap_id']!=ap_id:continue
                a,b=core.window(r['window'],s.origin)
                mapping=core.interval_mapping(a,b,c)
                if mapping:spans.append((mapping['dataset_start_sec'],mapping['dataset_end_sec']))
            cursor=c['dataset_start_sec']
            for a,b in sorted(spans):
                if a>cursor:out['quality'].append(dict(clip_id=c['clip_id'],kind='ap_report_gap',ap_id=ap_id,dataset_start_sec=cursor,dataset_end_sec=a))
                cursor=max(cursor,b)
            if cursor<c['dataset_end_sec']:out['quality'].append(dict(clip_id=c['clip_id'],kind='ap_report_gap',ap_id=ap_id,dataset_start_sec=cursor,dataset_end_sec=c['dataset_end_sec']))
        delivered={t['report_id'] for t in s.deliveries}
        for rid in sorted(used-delivered):
            out['quality'].append(dict(clip_id=c['clip_id'],kind='missing_delivery_trace',source_record_id=refid[s.session_id,rid]))
        seen=set()
        for t in s.deliveries:
            if t['report_id'] not in used:continue
            key=digest(t)
            if key in seen:continue
            seen.add(key)
            out['deliveries'].append(dict(delivery_id=digest([c['clip_id'],key])[:32],clip_id=c['clip_id'],session_id=s.session_id,
                source_record_id=refid[s.session_id,t['report_id']],report_id=t['report_id'],synthetic=True,
                web_available_offset_sec=(core.parse_time(t['web_received_at'])-s.origin).total_seconds()-c['source_start_sec']+c['dataset_start_sec'],
                data=t))
    out['records']=list(records.values())
    experiment=first.reports[0]['experiment_id'];site=first.reports[0]['site_id']
    out['dataset']=dict(schema_version=SCHEMA,dataset_id=str(uuid.uuid5(uuid.NAMESPACE_URL,'autolab:temporal:v2:'+core.canonical([site,experiment]))),
        site_id=site,experiment_id=experiment,synthetic=True,duration_sec=clips[-1]['dataset_end_sec'],time_unit='seconds',simulated_start=None,
        counts={k:len(out[k]) for k in (*STREAMS,'quality')},
        disclosure='Synthetic AP input for dataset and application development, not field evidence.',
        learner_inputs=['observations','topology'],application_inputs=['observations','radio_observations','topology','deliveries'],
        reference_policy='validation_references and ancestor_ap records must not repair or predict observed traffic',
        unsupported=['backhaul fixture','confirmed firmware adapter','EDCA','TX data-only pair','transmit-chain power'])
    return out


def export_dataset(sources, clips, output):
    data=build_data(sources,clips)
    write_package(output,data)
    return dict(output_zip=str(output),dataset_id=data['dataset']['dataset_id'],duration_sec=data['dataset']['duration_sec'],
                synthetic=data['dataset']['synthetic'],schema_version=SCHEMA,counts=data['dataset']['counts'])


def _traffic_plan(sheet):
    """Read intent only. A missing or unreadable plan cannot establish zero demand."""
    if not sheet:
        return [], 'unavailable'
    commands = []
    status = 'available'
    try:
        reader = csv.DictReader(io.StringIO(sheet.decode('utf-8-sig'), newline=''),
                                skipinitialspace=True, strict=True)
        fields = [name.strip().lower() for name in reader.fieldnames or []]
        required = ('scanner', 't_offset_sec', 'category', 'action', 'args_json')
        if any(fields.count(name) != 1 for name in required):
            return [], 'unavailable'
        reader.fieldnames = fields
        for row in reader:
            action = (row['action'] or '').strip().lower()
            if action != 'traffic.session.start':
                continue
            scanner = (row['scanner'] or '').strip()
            try:
                offset = float(row['t_offset_sec'])
                args = core.loads(row['args_json'])
                duration = args.get('duration_sec') if isinstance(args, dict) else None
                if (not scanner or (row['category'] or '').strip().lower() != 'traffic'
                        or not core.number(offset) or offset < 0 or not core.number(duration)
                        or duration <= 0 or not core.number(offset + duration)):
                    raise ValueError
            except (ValueError, TypeError, OverflowError):
                status = 'partial'
                continue
            # Do not copy unrelated command arguments or operator-only fields.
            keys = ('session_id', 'protocol', 'ac', 'reverse', 'duration_sec', 'bitrate',
                    'packet_size', 'parallel', 'report_interval_sec')
            commands.append(dict(source_row=reader.line_num, scanner=scanner, action=action,
                                 source_offset_sec=offset, args={k: args[k] for k in keys if k in args}))
    except (UnicodeDecodeError, csv.Error):
        return commands, 'partial' if commands else 'unavailable'
    return commands, status


def _append_traffic_plan(out, source, clips):
    commands, status = _traffic_plan(source.archive.get('command_sheet'))
    for clip in clips:
        if clip['session_id'] != source.session_id:
            continue
        for command in commands:
            start = command['source_offset_sec']
            overlap = core.interval_mapping(start, start + command['args']['duration_sec'], clip)
            if overlap is None:
                continue
            # The scheduled start can precede the clip. Only overlap is clipped.
            data = dict(command, session_id=source.session_id, clip_id=clip['clip_id'],
                        dataset_offset_sec=start + clip['dataset_start_sec'] - clip['source_start_sec'],
                        overlap=overlap)
            key = [source.sha256, 'planned_commands', command['source_row'], clip['clip_id']]
            out['validation_references'].append(dict(reference_id=digest(key),
                session_id=source.session_id, kind='planned_commands', learner_input=False,
                clock='original_experiment', data=data))
    return status


def build_archive_data(sources, clips):
    """Real frame adapter with AP v3 measurement projection.

    Association observations are independent of traffic, AP peer lists and intent.
    No spatial scan measurements or robot locations enter this temporal package.
    """
    out = {k: [] for k in (*METADATA, *STREAMS, *OPTIONAL_STREAMS)}
    out['clips'] = clips
    first = next(iter(sources.values())).archive['manifest']
    records = {}
    for s in sources.values():
        archive = s.archive
        out['sources'].append(dict(site_id=first['site_id'],experiment_id=first['experiment_id'],
            session_id=s.session_id,session_uid=s.session_uid,source_origin=s.origin.isoformat(),
            available_end_sec=s.available_end,source_zip_sha256=s.sha256,synthetic=False,
            adapter='datalake-robot-association-v1',device_identity_snapshot=s.identity))
        coverage = {}
        candidates = {}
        def save(kind, key, data, provenance):
            rid = kind + '_' + digest([s.sha256, s.session_uid, key])[:24]
            row = dict(record_id=rid,kind=kind,session_id=s.session_id,session_uid=s.session_uid,
                       synthetic=False,data=data,provenance=[])
            if rid in records:
                core.require(records[rid]['data'] == data, 'Conflicting repeated source report: ' + str(key))
            else:
                records[rid] = row
            # Archive frame/robot/AP indexes uniquely identify each occurrence.
            records[rid]['provenance'].append(provenance)
            return rid
        for fi, frame in enumerate(archive['frames']):
            snap = frame.get('snapshot') or {}
            # Replay is not a real robot measurement; reject instead of mislabelling it.
            core.require(snap.get('history_source') != 'replay', 'Replay frames require an explicitly synthetic adapter')
            for key in ('site_id','experiment_id','session_uid'):
                core.require(snap.get(key) in (None, first[key] if key != 'session_uid' else s.session_uid), 'Frame source identity mismatch')
            prov = dict(member='frames.json',frame_index=fi,frame_time=frame.get('time_local'),
                        nms_id=snap.get('nms_id'),forward_timing=snap.get('forward_timing'))
            # Retain both sides independently, including conflicts and stale AP entries.
            for ai, ap in enumerate(snap.get('aps') or []):
                body = {k: v for k,v in ap.items() if k not in ('location',)}
                save('archive_ap_status',digest(body),body,prov | dict(ap_index=ai))
            for ri, robot in enumerate(snap.get('robots') or []):
                device = robot.get('robot_id')
                core.require(isinstance(device,str) and device, 'Missing robot identity')
                status_timing = robot.get('status_timing') or {}
                timing = status_timing.get('robot') or {}
                core.require(isinstance(timing,dict), 'Invalid robot timing object')
                core.require(timing.get('scanner') in (None,device), 'Timing robot identity mismatch')
                report_id = timing.get('report_id')
                core.require(report_id is None or isinstance(report_id,str) and report_id, 'Invalid robot report ID')
                roles = robot.get('wifi_interfaces') or {}
                for role in ('payload','control'):
                    counts = coverage.setdefault(device + '/' + role, dict(frame_occurrences=0,missing_interface=0,missing_occurrences=[]))
                    counts['frame_occurrences'] += 1
                    iface = roles.get(role)
                    if not isinstance(iface,dict) or not iface:
                        counts['missing_interface'] += 1
                        counts['missing_occurrences'].append(dict(frame_index=fi,frame_time=frame.get('time_local'),robot_index=ri))
                        continue
                    for field in ('association_valid','connected'):
                        core.require(iface.get(field) is None or type(iface[field]) is bool, 'Association state must be boolean or null')
                    body = dict(report_id=report_id,device_id=device,interface_role=role,
                                interface=iface,robot_timing=timing,synthetic=False)
                    identity = [device,role,report_id] if report_id else [device,role,'archive_occurrence',fi,ri]
                    provenance = prov | dict(robot_index=ri,nms_received_epoch=status_timing.get('nms_received_epoch'),
                                             status_route=status_timing.get('route'),last_status_report=robot.get('last_status_report'))
                    rid = save('robot_status',identity,body,provenance)
                    clock = core.collection_timing(timing)
                    offset = ((core.parse_time(clock['observed_at'])-s.origin).total_seconds()
                              if clock['observed_at'] else None)
                    candidates[rid] = (body,clock,offset)
        # Preserve AP traffic evidence and iperf references without importing RSSI data.
        for mi, measurement in enumerate(archive['measurements']):
            raw = measurement.get('raw') or {}
            for ai, ap in enumerate(raw.get('ap_traffic_reports') or []):
                save('archive_ap_report',[mi,ai],ap,dict(member='measurements.json',measurement_index=mi,
                     measurement_id=measurement.get('measurement_id'),ap_index=ai,forward_timing=raw.get('forward_timing')))
            for ii, session in enumerate(raw.get('iperf3_sessions') or []):
                out['validation_references'].append(dict(reference_id=digest([s.sha256,mi,ii]),session_id=s.session_id,
                     kind='iperf3_result',learner_input=False,data=session))
        session_clips = [c for c in clips if c['session_id'] == s.session_id]
        events = movement_evidence.project(s, session_clips, save)
        if events:
            out.setdefault('movement_evidence', []).extend(events)
        qos = ap_qos.project(s, session_clips, save, out["quality"])
        projected = temporal_ap_v3.normalize(s, session_clips, records, out)
        topology = temporal_ap_topology.normalize(s, session_clips, records, out)
        if topology['ap_topology_normalization'] == 'multi_ap_v3':
            topology['backhaul_direction_views'] = temporal_backhaul.normalize(s, records, out)
            topology['backhaul'] = temporal_backhaul.integrate(
                s, records, out, topology['backhaul_direction_views'])
        plan_status = _append_traffic_plan(out, s, clips)
        out['capabilities'].append(dict(planned_commands=plan_status,
            session_id=s.session_id,adapter='datalake-robot-association-v1',
            robot_associations='observed' if candidates else 'no_interface_evidence',
            coverage=coverage,coverage_basis='archive frame occurrences, not independent measurements',
            ap_traffic_normalization='v3_wireless_and_radio' if projected else 'unavailable',
            normalized_ap_minutes=projected,
            h12_evidence='candidate_pairs_and_tid_audits' if projected else 'unavailable',
            **topology, **qos,
            association_interpretation='snapshot_only_no_assumed_hold'))
        for c in (x for x in clips if x['session_id'] == s.session_id):
            selected = set()
            groups = {}
            for rid,(body,clock,t) in candidates.items():
                if t is None:
                    # Untimed evidence is session-scoped; clip link does not assert placement.
                    selected.add(rid)
                else:
                    groups.setdefault((body['device_id'],body['interface_role']),[]).append((t,rid))
            for group in groups.values():
                selected.update(rid for t,rid in group if c['source_start_sec'] <= t < c['source_end_sec'])
                before = [t for t,rid in group if t < c['source_start_sec']]
                after = [t for t,rid in group if t >= c['source_end_sec']]
                # Preserve tied samples without selecting a winner.
                edges = ([max(before)] if before else []) + ([min(after)] if after else [])
                selected.update(rid for t,rid in group if t in edges)
            for rid in sorted(selected):
                body,clock,t = candidates[rid]
                iface = body['interface']
                row = dict(observation_id=digest([c['clip_id'],rid])[:32],source_record_id=rid,
                    session_id=s.session_id,session_uid=s.session_uid,clip_id=c['clip_id'],
                    device_id=body['device_id'],interface_role=body['interface_role'],report_id=body['report_id'],
                    synthetic=False,identity_quality='report_id' if body['report_id'] else 'archive_occurrence',
                    source_offset_sec=t,dataset_offset_sec=None if t is None else t-c['source_start_sec']+c['dataset_start_sec'],
                    boundary_context=None if t is None else not c['source_start_sec'] <= t < c['source_end_sec'],
                    interpretation='snapshot_only_no_assumed_hold',**clock)
                for key in ('iface','iface_mac','assoc_bssid','freq_mhz'):
                    row[key] = iface.get(key) if iface.get(key) not in ('',None) else None
                for key in ('association_valid','connected'):
                    row[key] = iface.get(key)
                out['robot_associations'].append(row)
                if clock['timing_quality'] != 'collection_window':
                    out['quality'].append(dict(clip_id=c['clip_id'],kind='robot_timing_'+clock['timing_quality'],source_record_id=rid))
                for occurrence in records[rid]['provenance']:
                    ft = occurrence.get('forward_timing') or {}
                    available = core.epoch_iso(ft.get('web_received_epoch'))
                    out['deliveries'].append(dict(delivery_id=digest([c['clip_id'],rid,occurrence])[:32],
                        clip_id=c['clip_id'],session_id=s.session_id,source_record_id=rid,report_id=body['report_id'],
                        synthetic=False,delivery_kind='robot_status_frame',
                        web_available_offset_sec=None if available is None else
                            (core.parse_time(available)-s.origin).total_seconds()-c['source_start_sec']+c['dataset_start_sec'],
                        data=occurrence))
    out['records'] = list(records.values())
    site,experiment = first['site_id'],first['experiment_id']
    out['dataset'] = dict(schema_version=SCHEMA,dataset_id=str(uuid.uuid5(uuid.NAMESPACE_URL,
        'autolab:temporal:v2:'+core.canonical([site,experiment]))),site_id=site,experiment_id=experiment,
        synthetic=False,duration_sec=clips[-1]['dataset_end_sec'],time_unit='seconds',simulated_start=None,
        counts={k:len(out[k]) for k in (*STREAMS,*OPTIONAL_STREAMS,'quality')},
        disclosure='Real archive. AP v3 counters and point-in-time NMS AP snapshots where available. PPDU pairs unconfirmed.',
        application_inputs=['robot_associations','deliveries','observations','radio_observations','topology'],learner_inputs=[],
        unsupported=['directional backhaul accounting','wireless per-AC bytes','confirmed PPDU pairs'])
    if out.get('movement_evidence'):
        out['dataset']['counts']['movement_evidence'] = len(out['movement_evidence'])
        out['dataset']['application_inputs'].append('movement_evidence')
    if any('backhaul' in cap for cap in out['capabilities']):
        out['dataset']['disclosure'] += (
            ' Directional backhaul evidence is embedded in topology. TX and RX observe one hop.'
            ' Channel time is radio-wide. HTT fallback is conditional on measurement quality.')
        unsupported = out['dataset']['unsupported']
        unsupported.remove('directional backhaul accounting')
        unsupported.append('end-to-end flow allocation across backhaul peers')
    return out
