"""Build a synchronized temporal dataset offline. Edit __main__, Run in VS Code.

Input: synthetic AP fixture ZIP or real DataLake dataset-source ZIP.
Real sources normalize robot associations and AP v3 counters. Raw evidence is retained.
Single-controller topology uses NMS snapshots. Mesh and wireless AC bytes remain separate.
No hardware, Redis or network access. Standard library only.
"""
import json
from pathlib import Path
import temporal_dataset_core as core
import temporal_dataset_export as exporter


def build_dataset(input_zips, output_zip, clips=()):
    sources=core.load_sources(input_zips)
    selected=core.plan_clips(sources,clips)
    result=exporter.export_dataset(sources,selected,Path(output_zip))
    print(json.dumps(result,indent=2))
    return result


if __name__=='__main__':
    WORKSPACE=Path(r'D:\_Download\DataLakeWS')
    INPUT_ZIPS=[WORKSPACE/'ScenarioA_Synthetic_AP_20min.zip']
    OUTPUT_ZIP=WORKSPACE/'__temporal_ScenarioA_Synthetic_20min_v2.zip'
    # Empty: full interval of the sole selected source.
    # Ordered (session_id, start seconds within that source, duration seconds).
    # Example: [('synthetic-001',0,300),('synthetic-001',600,300)]
    CLIPS=[]
    build_dataset(INPUT_ZIPS,OUTPUT_ZIP,CLIPS)
