"""Build a temporal-only dataset ZIP from selected DataLake sources.

Edit __main__, then Run in VS Code. Offline; standard library only.
Spatial/RSSI/location data are not exported. Writes a clip-plan preview and the temporal dataset ZIP.
"""
import json
import re
from pathlib import Path
import temporal_dataset_core as core


def build_dataset(workspace, clips=(), expected_site='', expected_experiment=''):
    result=core.prepare_plan(workspace,clips,expected_site,expected_experiment)
    stem=re.sub(r'[^A-Za-z0-9_-]+','_',result['experiment_id']).strip('_')[:80]
    output=Path(workspace)/f'__temporal_{stem}_plan.json'
    output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(f"Experiment: {result['experiment_id']}")
    print(f"Clips: {len(result['clips'])}; duration: {result['duration_sec']:g} seconds")
    print(json.dumps(result['inventory'],indent=2))
    print(f'Plan preview: {output}')
    import temporal_dataset_export as exporter
    sources = core.load_sources(workspace, expected_site, expected_experiment)
    selected = core.plan_clips(sources, clips)
    exported = exporter.export_dataset(sources, selected, Path(workspace)/f"__temporal_{stem}.zip")
    print(json.dumps(exported, indent=2))
    return exported


if __name__=='__main__':
    WORKSPACE=Path(r'D:\_Download\DataLakeWS')
    # Empty: full experiment interval if exactly one source ZIP is present.
    # Otherwise: (session_id, source_start_sec, duration_sec), in output order.
    CLIPS=[]
    # Example: CLIPS=[('S1',0,3600),('S2',600,1800),('S1',5400,1200)]
    build_dataset(WORKSPACE,CLIPS)
