"""RM02-D diagnostics. Keep this standard-library module identical in RunNMS and RunPDT."""
import cmath
import csv
import itertools
import json
import math
import statistics as st
from collections import Counter, defaultdict
from datetime import datetime

DEFAULTS = dict(min_scans=50, execution=[98, 90], complete=[98, 95], acceptance=[99.5, 99],
                intermediate=[5, 10], offset_cm=[15, 20], median_cm=[6, 8], p95_cm=[13, 16],
                over15_pct=[1, 3], heading_deg=[10, 30], span_db=[6, 9], multi_radio=3,
                low_pairs=5, cluster_count=3, window_s=600, radius_m=1, tx_db=1,
                offset_db=0.1, chain_db=0.01, period_ms=102.4, alignment_ms=9,
                healthy_pairs=25, fit_min=30, fit_minutes=45, fit_error_ms=4)


def num(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (ValueError, TypeError, OverflowError):
        return None


def percentile(seq, q):
    if not seq:
        return None
    a = sorted(seq)
    pos = (len(a)-1)*q
    i = int(pos)
    return round(a[i] + (a[math.ceil(pos)]-a[i])*(pos-i), 4)


def level(value, limits, higher=False):
    if value is None:
        return 'unknown'
    a, b = limits
    if higher:
        return 'normal' if value >= a else 'watch' if value >= b else 'review'
    return 'normal' if value <= a else 'watch' if value <= b else 'review'


def planned(sheet):
    result = defaultdict(list)
    for i, row in enumerate(csv.DictReader(sheet), 2):
        if (row.get('action') or '').strip() == 'mobility.move2scan':
            result[row['scanner'].strip()].append(str(i))
    return dict(result)


def read_rows(reader):
    """Compact rows while preserving source references. Never mutate observations."""
    scans = {}
    for r in reader:
        k = (r['source_session_ref'], r['scan_id'])
        if k not in scans:
            meta = json.loads(r['scan_metadata_json'])
            move = meta.get('move2scan') or {}
            start = num(meta.get('capture_started_epoch'))
            scans[k] = dict(session=k[0], id=k[1], robot=r['robot_id'], time=r['scan_time'],
                report=meta.get('source_report_id'), grid=r['grid_id'], visit=r['visit_id'],
                row=str(move.get('row','')), move=bool(move), warm=meta.get('purpose')=='warmup',
                trigger=meta.get('trigger'), restored=meta.get('restore_ok'), status=meta.get('monitor_status'),
                dwell=num(meta.get('dwell_seconds')), start=start, end=num(meta.get('capture_completed_epoch')),
                epoch=start if start is not None else datetime.fromisoformat(r['scan_time']).timestamp(),
                ok=str(r['qualified'])=='1', reasons=r['exclusion_reason'].split(';') if r['exclusion_reason'] else [],
                x=num(r['intended_x_m']), y=num(r['intended_y_m']), ex=num(r['estimated_x_m']),
                ey=num(r['estimated_y_m']), heading=num(r['estimated_heading_deg']),
                distance=num(r['distance_to_target_m']), obs={})
        o = json.loads(r['observation_metadata_json'])
        fields = ('normalized_RSSI_0','normalized_RSSI_1','RSSI_0','RSSI_1')
        a,b,c,d = [num(r.get(f)) for f in fields]
        db = None
        observed = r['observation_status']=='observed'
        if observed and r.get('normalization_status')=='normalized' and None not in (a,b):
            try:
                mw = (10**(a/10)+10**(b/10))/2
                if math.isfinite(mw) and mw > 0:
                    db = 10*math.log10(mw)
            except OverflowError:
                pass
        scans[k]['obs'][r['radio_id']] = dict(observed=observed, reason=o.get('absence_reason'),
            raw=num(r['rssi_dbm']), db=db, antennas=[a,b], status=r.get('normalization_status'),
            offsets=[None if None in pair else round(pair[0]-pair[1],6) for pair in ((a,c),(b,d))],
            counts=[num(r.get(f)) for f in ('samples_0','samples_1','paired_samples')],
            first=num(o.get('first_epoch')), last=num(o.get('last_epoch')), band=r['band'],
            bssid=r['bssid'],channel=num(r['channel_id']),frequency=num(r['center_frequency_mhz']),
            width=num(r['channel_width_mhz']),tx=num(r['tx_power_dbm']))
    return sorted(scans.values(), key=lambda s:(s['session'],s['epoch'],s['id']))


def acquisition(rows, plan, cfg):
    production = [s for s in rows if not s['warm']]
    good = [s for s in production if s['ok']]
    seen = {s['row'] for s in production if s['move']}
    done = {s['row'] for s in good if s['move']}
    inter = [s for s in production if 'move2scan_intermediate_attempt' in s['reasons']]
    metrics = {}
    def rate(name, n, total, higher=True):
        pct = 100*n/total if total else None
        grade = level(pct, cfg[name], higher) if total >= cfg['min_scans'] else 'insufficient'
        metrics[name] = dict(count=n,total=total,pct=round(pct,4) if total else None,grade=grade)
    rate('execution',len(set(plan)&done),len(plan))
    rate('complete',sum(all(o['db'] is not None for o in s['obs'].values()) for s in good),len(good))
    rate('acceptance',sum(o['db'] is not None for s in good for o in s['obs'].values()),
         sum(len(s['obs']) for s in good))
    rate('intermediate',len(inter),len(production),False)
    offsets = [s['distance']*100 for s in good if s['distance'] is not None]
    pose = dict(median_cm=percentile(offsets,.5),p95_cm=percentile(offsets,.95),
                over15_pct=100*sum(x>15 for x in offsets)/len(offsets) if offsets else None)
    return dict(scans=len(rows),qualified=len(good),warmups=len(rows)-len(production),
                recovered_intermediate=sum(s['row'] in done for s in inter),
                unrecovered_rows=sorted({s['row'] for s in inter}-done),
                absent_rows=sorted(set(plan)-seen),final_excluded=[s['id'] for s in production
                if not s['ok'] and 'move2scan_intermediate_attempt' not in s['reasons']],
                reasons=Counter(r for s in rows for r in s['reasons']), rates=metrics,
                position=pose,position_grade={k:level(v,cfg[k]) if len(offsets)>=cfg['min_scans']
                    else 'insufficient' for k,v in pose.items()})


def pairing(o):
    a,b,p = o['counts']
    if not o['observed']:
        return 'absent'
    if 0 in (a,b) or None in o['antennas']:
        return 'missing_chain' if 0 in (a,b) or (None in o['antennas'] and o['status']=='normalized') else 'unknown'
    if None in (a,b,p):
        return 'unknown'
    return 'zero' if p==0 else 'partial' if p!=a or p!=b else 'full'


def startup(rows):
    warms = [s for s in rows if s['warm']]
    moves = [s for s in rows if s['move'] and not s['warm']]
    prod = moves or [s for s in rows if s['ok'] and not s['warm']]
    state = 'missing' if moves else 'not_applicable'
    if warms and moves:
        state = 'failed'
        for w in warms:
            if (w['trigger']=='once' and w['status']=='completed' and w['restored'] is True
                    and not w['ok'] and 'warmup' in w['reasons']):
                if None in (w['start'],w['end'],moves[0]['start']) or w['start']>w['end']:
                    state='unknown'
                elif w['end'] <= moves[0]['start']:
                    state='verified'
                    break
                else:
                    state='late'
    def describe(s):
        return dict(scan=s['id'],qualified=s['ok'],radios={k:[pairing(o),*o['counts']] for k,o in s['obs'].items()})
    return dict(state=state,warmups=list(map(describe,warms)),first_three=list(map(describe,prod[:3])),
                later=Counter(pairing(o) for s in prod[3:] for o in s['obs'].values()))


def fit_clock(points,cfg):
    """Circular phase fit on well-sampled captures only. No timestamps imputed."""
    period=cfg['period_ms']
    if len(points)<cfg['fit_min'] or points[-1][0]-points[0][0]<cfg['fit_minutes']:
        return None
    stride=max(1,len(points)//160)
    sample=points[::stride]
    def score(v):
        return sum(cmath.exp(2j*math.pi*(z-v*t)/period) for t,z in sample)
    v=max((i/100 for i in range(-200,201)),key=lambda w:abs(score(w)))
    base=cmath.phase(score(v))*period/(2*math.pi)
    def residual(t,z):
        return (z-base-v*t+period/2)%period-period/2
    for _ in range(3):
        use=[(t,residual(t,z)) for t,z in points if abs(residual(t,z))<=5]
        if len(use)<10:
            return None
        center=st.mean(t for t,e in use)
        den=sum((t-center)**2 for t,e in use)
        if not den:
            return None
        dv=sum((t-center)*e for t,e in use)/den
        base+=st.mean(e for t,e in use)-dv*center
        v+=dv
    err=st.median(abs(residual(t,z)) for t,z in points)
    return dict(rate_ms_min=v,phase_ms=base,median_error_ms=err,healthy=len(points),
                reliable=err<=cfg['fit_error_ms'],period_minutes=period/abs(v) if abs(v)>.001 else None)


def clocks(rows,cfg):
    if not rows:
        return [],[]
    start=rows[0]['epoch']
    groups=defaultdict(list)
    for s in rows:
        for rid,o in s['obs'].items():
            if o['band']=='2.4GHz' and o['frequency'] is not None and o['bssid']:
                groups[o['frequency'],rid,o['bssid']].append(s)
    models=[]
    nearby=defaultdict(set)
    # Avoid building cross-products of transient BSSIDs with inadequate evidence.
    candidates = [k for k,v in groups.items() if len(v)>=cfg['fit_min']]
    for left,right in itertools.combinations(sorted(candidates),2):
        freq,a,ma=left
        _,b,mb=right
        if freq!=right[0] or a==b:
            continue
        shared=[s for s in groups[left] if b in s['obs'] and s['obs'][b]['bssid']==mb
                and s['obs'][b]['frequency']==freq]
        fits={}
        for edge in ('first','last'):
            pts=[]
            for s in shared:
                x,y=s['obs'][a],s['obs'][b]
                if all(o[edge] is not None and (o['counts'][2] or 0)>=cfg['healthy_pairs'] for o in (x,y)):
                    pts.append(((s['epoch']-start)/60,(x[edge]-y[edge])*1000))
            fits[edge]=fit_clock(pts,cfg)
        models.append(dict(radios=[a,b],bssids=[ma,mb],mhz=freq,origin=start,**fits))
        fit=fits['first']
        if not fit or not fit['reliable']:
            continue
        for s in shared:
            period=cfg['period_ms']
            sep=(fit['phase_ms']+fit['rate_ms_min']*(s['epoch']-start)/60+period/2)%period-period/2
            if abs(sep)<cfg['alignment_ms']:
                nearby[s['id'],a].add(b)
                nearby[s['id'],b].add(a)
    return models,[dict(scan=k[0],radio=k[1],near=sorted(v)) for k,v in sorted(nearby.items()) if len(v)>=2]


def clusters(events,cfg):
    temporal=[]
    spatial=[]
    for rid, group in events.items():
        # Merge overlapping qualifying rolling windows. Never cross session boundaries.
        for _,items in itertools.groupby(group,key=lambda s:s['session']):
            seq=list(items)
            lo=0
            spans=[]
            for i,s in enumerate(seq):
                while s['epoch']-seq[lo]['epoch']>cfg['window_s']:
                    lo+=1
                if i-lo+1>=cfg['cluster_count']:
                    if spans and spans[-1][1]>=lo:
                        spans[-1][1]=i
                    else:
                        spans.append([lo,i])
            for a,b in spans:
                rows=seq[a:b+1]
                temporal.append(dict(radio=rid,scans=[s['id'] for s in rows],
                                     robots=sorted({s['robot'] for s in rows})))
        # Spatial neighborhoods can span sessions. Avoid quadratic work for widespread outages.
        bins=defaultdict(list)
        radius=cfg['radius_m']
        for s in group:
            if None not in (s['x'],s['y']):
                bins[math.floor(s['x']/radius),math.floor(s['y']/radius)].append(s)
        for (x,y),items in bins.items():
            for s in items:
                hits=[]
                for dx,dy in itertools.product((-1,0,1),repeat=2):
                    for t in bins.get((x+dx,y+dy),()):
                        if math.hypot(s['x']-t['x'],s['y']-t['y'])<=radius:
                            hits.append(t['id'])
                            if len(hits)>=cfg['cluster_count']:
                                break
                    if len(hits)>=cfg['cluster_count']:
                        spatial.append(dict(radio=rid,center=s['id'],examples=hits))
                        break
    return dict(temporal=temporal,spatial=spatial)


def analyse(reader,plans,required,targets,overrides=None):
    cfg=dict(DEFAULTS,**(overrides or {}))
    scans=read_rows(reader)
    by_session=defaultdict(list)
    robots=defaultdict(list)
    result=dict(schema='radiomap-quality-1',thresholds=cfg,sessions={},references={},
                radio_stats=[],exceptions=[],position=[],repeat=[],configuration={},alignment=[])
    good=[]
    cells=defaultdict(list)
    radios=defaultdict(list)
    groups=defaultdict(list)
    events=defaultdict(list)
    pairing_counts=Counter()
    heading=Counter()
    for s in scans:
        sid,robot=s['session'],s['robot']
        by_session[sid].append(s)
        robots[sid,robot].append(s)
        result['references'][s['id']]={k:v for k,v in s.items() if k!='obs'}
        s['obs']={k:o for k,o in s['obs'].items() if k in required}
        if s['ok'] and not s['warm'] and s['grid'] in targets:
            good.append(s)
    for sid in sorted(set(by_session)|set(plans)):
        rows=by_session[sid]
        plan=plans.get(sid,{})
        names=sorted(set(plan)|{s['robot'] for s in rows})
        details={}
        for robot in names:
            sub=robots[sid,robot]
            details[robot]=dict(acquisition(sub,plan.get(robot,[]),cfg),startup=startup(sub))
        prod=[s for s in good if s['session']==sid]
        # Exclude the first recorded production capture per robot from clock analysis.
        first={next((s['id'] for s in robots[sid,r] if not s['warm']),None) for r in names}
        for s in prod:
            s['timing_eligible'] = s['id'] not in first
        timing=[s for s in prod if s['id'] not in first]
        models,align=clocks(timing,cfg)
        result['alignment'].extend(align)
        block=acquisition(rows,[],cfg)
        execution=[v['rates']['execution'] for v in details.values()]
        count=sum(v['count'] for v in execution)
        total=sum(v['total'] for v in execution)
        pct=100*count/total if total else None
        block['rates']['execution']=dict(count=count,total=total,pct=pct,
            grade=level(pct,cfg['execution'],True) if total>=cfg['min_scans'] else 'insufficient')
        block['absent_rows']={k:v['absent_rows'] for k,v in details.items() if v['absent_rows']}
        block['unrecovered_rows']={k:v['unrecovered_rows'] for k,v in details.items() if v['unrecovered_rows']}
        block['recovered_intermediate']=sum(v['recovered_intermediate'] for v in details.values())
        result['sessions'][sid]=dict(block,robots=details,models=models,timing_scans=len(timing))
    near={(v['scan'],v['radio']) for v in result['alignment']}
    for s in good:
        cm=s['distance']*100 if s['distance'] is not None else None
        grade=level(cm,cfg['offset_cm'])
        if grade!='normal' or s['heading'] is None:
            result['position'].append(dict(scan=s['id'],cm=cm,grade=grade,missing_heading=s['heading'] is None))
        for rid,o in s['obs'].items():
            radios[rid].append(o)
            groups[s['session'],s['robot'],rid].append(o)
            pair=pairing(o)
            pairing_counts[pair]+=1
            if o['db'] is not None:
                cells[s['grid'],rid].append((o['db'],s,o))
            count=o['counts'][2]
            low=count is not None and count<cfg['low_pairs'] and s['dwell'] in (None,3)
            if low or not o['observed']:
                events[rid].append(s)
            if low or o['db'] is None or pair!='full':
                result['exceptions'].append(dict(scan=s['id'],radio=rid,pairing=pair,low=low,
                    rejected=o['db'] is None,aligned=(s['id'],rid) in near,**o))
    for exc in result['exceptions']:
        s=result['references'][exc['scan']]
        exc['other_robot_recovery']=sorted({t['robot'] for _,t,_ in cells.get((s['grid'],exc['radio']),[])
                                           if s['robot']!=t['robot']}) if exc['rejected'] else []
    for (sid,robot,rid),obs in sorted(groups.items()):
        counts=[o['counts'][2] for o in obs if o['counts'][2] is not None]
        result['radio_stats'].append(dict(session=sid,robot=robot,radio=rid,band=obs[0]['band'],
            expected=len(obs),missing=sum(not o['observed'] for o in obs),
            usable=sum(o['db'] is not None for o in obs),median_pairs=percentile(counts,.5),
            p05_pairs=percentile(counts,.05),median_dbm=percentile([o['raw'] for o in obs if o['raw'] is not None],.5)))
    result.update(clusters(events,cfg))
    multi=Counter()
    review=set()
    spans=defaultdict(list)
    for (gid,rid),items in sorted(cells.items()):
        if len(items)<2:
            continue
        items.sort(key=lambda i:i[0])
        lo,a,_=items[0]
        hi,b,_=items[-1]
        span=hi-lo
        spans[items[0][2]['band'],len(items)].append(span)
        grades=set()
        headings=sorted({s['heading']%360 for _,s,_ in items if s['heading'] is not None})
        for x,y in itertools.combinations(headings,2):
            grades.add(level(abs((x-y+180)%360-180),cfg['heading_deg']))
            if 'review' in grades:
                break
        if len(headings)==1 and sum(s['heading'] is not None for _,s,_ in items)>1:
            grades.add('normal')
        hg=next((g for g in ('review','watch','normal') if g in grades),'unknown')
        heading[hg]+=1
        grade=level(span,cfg['span_db'])
        if grade!='normal':
            multi[gid]+=1
            if grade=='review':
                review.add(gid)
        if grade!='normal' or hg!='normal':
            dist=None
            if None not in (a['ex'],a['ey'],b['ex'],b['ey']):
                dist=math.hypot(a['ex']-b['ex'],a['ey']-b['ey'])
            result['repeat'].append(dict(grid=gid,radio=rid,span_db=span,grade=grade,
                extreme_separation_m=dist,orientation=hg,observations=[
                    dict(scan=s['id'],aligned=(s['id'],rid) in near,**o) for _,s,o in items]))
    review.update(k for k,n in multi.items() if n>=cfg['multi_radio'])
    result['review_grids']=sorted(review)
    result['ranges']=[dict(band=b,visits=n,cells=len(v),median=percentile(v,.5),p95=percentile(v,.95),
                      maximum=max(v)) for (b,n),v in sorted(spans.items())]
    result['orientation_counts']=heading
    for rid,obs in sorted(radios.items()):
        flags={}
        values={}
        for field in ('bssid','channel','frequency','width','tx'):
            seq=sorted({o[field] for o in obs if o[field] not in ('',None)})
            values[field]=seq
            if len(seq)>1:
                flags[field]='watch' if field=='tx' and seq[-1]-seq[0]<=cfg['tx_db'] else 'review'
            if any(o[field] in ('',None) for o in obs):
                flags[field+'_missing']='unknown' if field=='tx' else 'watch'
        offsets=[v for o in obs for v in o['offsets'] if v is not None]
        if offsets:
            values['offset_range']=[min(offsets),max(offsets)]
            if max(offsets)-min(offsets)>cfg['offset_db']:
                flags['offset']='review'
        else:
            flags['offset']='unknown'
        if any(None not in o['offsets'] and abs(o['offsets'][0]-o['offsets'][1])>cfg['chain_db'] for o in obs):
            flags['chains']='review'
        if any(o['status']=='normalized' and o['db'] is None for o in obs):
            flags['incomplete_normalization']='watch'
        result['configuration'][rid]=dict(values=values,flags=flags)
        if 'review' in flags.values():
            result['configuration'][rid]['changes']=[]
            last={}
            for s in good:
                o=s['obs'].get(rid)
                if o is None:
                    continue
                snapshot={k:o[k] for k in ('bssid','channel','frequency','width','tx','offsets')}
                if snapshot != last:
                    result['configuration'][rid]['changes'].append(dict(scan=s['id'],**snapshot))
                    last=snapshot
    timing=[]
    for sid,block in result['sessions'].items():
        eligible=[s for s in by_session[sid] if s.get('timing_eligible')]
        for rid in sorted(required):
            fits=[f for f in block['models'] if rid in f['radios'] and f['first'] and f['first']['reliable']]
            if len(fits)<2:
                continue
            seq=[s for s in eligible if rid in s['obs'] and s['dwell'] in (3,None)]
            risk=[s for s in seq if (s['id'],rid) in near]
            loss={s['id'] for s in events.get(rid,[])}
            windows=[]
            for s in risk:
                if not windows or s['epoch']-windows[-1]['last']>120:
                    windows.append(dict(start=s['time'],last=s['epoch'],count=0,low=0))
                w=windows[-1]
                w.update(last=s['epoch'],end=s['time'],count=w['count']+1,low=w['low']+int(s['id'] in loss))
            timing.append(dict(session=sid,radio=rid,scans=len(seq),aligned=len(risk),
                               low=sum(s['id'] in loss for s in seq),
                               aligned_low=sum(s['id'] in loss for s in risk),windows=windows))
    result['timing']=timing
    startup_issues=Counter()
    for session in result['sessions'].values():
        for robot in session['robots'].values():
            for i,scan in enumerate(robot['startup']['first_three']):
                startup_issues[str(i+1)]+=sum(x[0]!='full' for x in scan['radios'].values())
    changes=sorted(k for k,v in result['configuration'].items() if 'review' in v['flags'].values())
    result['summary']=dict(schema=result['schema'],scans=len(scans),qualified=len(good),
        radio_opportunities=sum(len(s['obs']) for s in good),
        missing=sum(not o['observed'] for s in good for o in s['obs'].values()),
        alignment_exposures=sum(v['aligned'] for v in timing),
        alignment_losses=sum(v['aligned_low'] for v in timing),
        tx_unknown=sum('tx_missing' in c['flags'] for c in result['configuration'].values()),
        complete_scans=sum(all(o['db'] is not None for o in s['obs'].values()) for s in good),
        accepted=sum(len(v) for v in cells.values()),pairing=dict(pairing_counts),
        repeated_cells=sum(len(v) for v in spans.values()),review_points=len(review),
        watch_or_review_cells=sum(multi.values()),review_cells=sum(r['grade']=='review' for r in result['repeat']),
        position_review=sum(p['grade']=='review' for p in result['position']),
        position_watch=sum(p['grade']=='watch' for p in result['position']),
        temporal_clusters=len(result['temporal']),spatial_centers=len(result['spatial']),
        reliable_clock_models=sum(bool(v['first'] and v['first']['reliable']) for g in result['sessions'].values() for v in g['models']),
        configuration_review=changes,first_three_anomalies=dict(startup_issues),
        cross_robot_clusters=sum(len(t['robots'])>1 for t in result['temporal']),
        execution_review_sessions=sum(v['rates']['execution']['grade']=='review' for v in result['sessions'].values()),
        recovered_attempts=sum(v['recovered_intermediate'] for v in result['sessions'].values()),
        unrecovered_visits=sum(len(rows) for v in result['sessions'].values() for rows in v['unrecovered_rows'].values()),
        warmup=dict(Counter(v['startup']['state'] for g in result['sessions'].values() for v in g['robots'].values())))
    return result


def markdown(report,survey,coverage):
    """One operator view, with evidence indexed in the adjacent JSON."""
    s=report['summary']
    lines=[f"# Radiomap quality — {survey}", "",
           f"**{coverage['complete_points']:,} complete** · {coverage['partial_points']:,} partial · "
           f"{coverage['empty_points']:,} empty · **{coverage['makeup_points']:,} makeup**",
           "", "Warnings leave qualification and makeup unchanged. Counts below include all selected sessions.",
           "", "## D1 · Scheduled visits and received scans", "",
           "| Session start | Visits qualified / planned | Complete scans | Accepted radios | Intermediate attempts |",
           "|---|---|---|---|---|"]
    def rate(v):
        return (f"{v['count']}/{v['total']} ({v['pct']:.2f}%, {v['grade']})"
                if v['total'] else "Unavailable")
    refs=report['references']
    dates={sid:min((v['time'] for v in refs.values() if v['session']==sid),default=sid)[:16] for sid in report['sessions']}
    for sid in sorted(dates,key=dates.get):
        g=report['sessions'][sid]
        date=dates[sid]
        lines.append('| '+date+' | '+' | '.join(rate(g['rates'][k]) for k in
                     ('execution','complete','acceptance','intermediate'))+' |')
    lines+=['', '## D2–D4 · Reception and beacon timing', '',
            '- Warm-up by robot session — '+', '.join(f'{n} {k}' for k,n in s['warmup'].items()),
            "- Anomalous radio observations in captures 1–3 including intermediate attempts · "+', '.join(str(s['first_three_anomalies'].get(str(i),0)) for i in (1,2,3)),
            f"- Recovered intermediate captures · {s['recovered_attempts']}. Visits with an unrecovered attempt · {s['unrecovered_visits']}.",
            f"- Qualified antenna anomalies · {sum(s['pairing'].get(k,0) for k in ('zero','partial','missing_chain'))} across all valid visits.",
            f"- {s['missing']} absent radio observations and {s['radio_opportunities']-s['accepted']-s['missing']} observed rows without a valid normalized pair.",
            f"- {s['temporal_clusters']} time clusters ({s['cross_robot_clusters']} across robots) and {s['spatial_centers']} neighborhood centers. Overlapping centers may describe the same area.",
            f"- {s['reliable_clock_models']} usable 2.4 GHz pair fits. "
            f"{s['alignment_losses']} low or absent observations in {s['alignment_exposures']} estimated multi-AP alignment exposures.",
            "- Timing is retrospective. Alignment alone cannot establish a collision."]
    if report['timing']:
        counts=defaultdict(Counter)
        for v in report['timing']:
            counts[v['radio']].update({k:v[k] for k in ('low','aligned','scans','aligned_low')})
        for rid,v in sorted(counts.items()):
            lines.append(f"- {rid} · during alignment {v['aligned_low']}/{v['aligned']} low or absent, outside {v['low']-v['aligned_low']}/{v['scans']-v['aligned']}.")
    else:
        lines.append('- Insufficient timing evidence for multi-AP comparison.')
    missing=Counter()
    for v in report['radio_stats']:
        if v['missing']:
            missing[v['robot'],v['radio']]+=v['missing']
    for (robot,rid),n in missing.most_common(3):
        lines.append(f"- {robot} / {rid} · {n} absent observations")
    lines+=['','## D5–D7 · Repeatability, pose and configuration','',
            f"- {s['review_points']} points to review across {s['repeated_cells']:,} repeated grid-radio cells. "
            f"{s['review_cells']} cells exceed the review threshold.",
            f"- Estimated target offset · {s['position_watch']} watch, {s['position_review']} review. Heading differences provide context only.",
            "- Heading differences across repeated cells · "+(', '.join(f'{n} {k}' for k,n in report['orientation_counts'].items()) or 'Unavailable'),
            f"- Configuration review · {', '.join(s['configuration_review']) or 'none'}. Actual TX power unknown or incomplete on {s['tx_unknown']} radios."]
    for sid in sorted(dates,key=dates.get):
        g=report['sessions'][sid]
        for name,v in g['robots'].items():
            flags=[k+' '+grade for k,grade in v['position_grade'].items() if grade in ('watch','review')]
            if flags:
                lines.append(f"- {dates[sid][:10]} / {name} · "+', '.join(flags))
    if report['repeat']:
        for v in sorted(report['repeat'],key=lambda x:-x['span_db'])[:3]:
            if v['grade']=='review':
                a=refs[v['observations'][0]['scan']]
                lines.append(f"- ({a['x']}, {a['y']}) / {v['radio']} · {v['span_db']:.2f} dB range")
    lines+=['','See `measurement_quality.json` for thresholds, scan IDs, exception details and fit residuals.']
    return '\n'.join(lines)+'\n'
