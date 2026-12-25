"""Export synchronized temporal observations. No learning, capacity or risk model.

AP field paths below belong only to fixture-ap-contract-v0. Replace this mapper
when real firmware is agreed; dataset measurement semantics stay independent.
"""
from pathlib import Path
from datetime import datetime
import hashlib
import json
import tempfile
import uuid
import zipfile
import temporal_dataset_core as core

SCHEMA = 'autolab-temporal-dataset-v2'
METADATA = ('dataset','clips','sources','quality','capabilities')
STREAMS = dict(observations='observations.jsonl',radio_observations='radio_observations.jsonl',
               topology='topology.jsonl',deliveries='deliveries.jsonl',records='records/source_records.jsonl',
               validation_references='references/validation_references.jsonl')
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
    members.update({member:''.join(core.canonical(x)+'\n' for x in data[k]).encode() for k,member in STREAMS.items()})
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
                synthetic=True,schema_version=SCHEMA,counts=data['dataset']['counts'])
