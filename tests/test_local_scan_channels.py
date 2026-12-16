"""Offline regression: python tests/test_local_scan_channels.py."""
import ast
from datetime import datetime
import json
from pathlib import Path
from types import SimpleNamespace
import unittest


class LocalScanTests(unittest.TestCase):
    def channels(self, entries):
        class Redis:
            def smembers(self, key): return list(entries)
            def pipeline(self, transaction=False): self.reads=[]; return self
            def hmget(self, key, *fields): self.reads.append((key,fields))
            def execute(self): return [[entries[k].get(f) for f in fields] for k,fields in self.reads]
        cfg=SimpleNamespace(r=Redis(), KEY_REGISTRY='registry', key_scanner_meta=lambda x:x,
                            AP_STALE_TIMEOUT_SEC=60)
        env=dict(config=cfg,json=json,utility=SimpleNamespace(parse_local_dt=lambda s:datetime.fromisoformat(s)))
        source=Path(__file__).resolve().parents[1]/'m4Commands.py'
        nodes=[n for n in ast.parse(source.read_text(encoding='utf-8-sig')).body
               if isinstance(n,ast.FunctionDef) and n.name in ('_scan_channels','_radio_primary')]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source),'exec'),env)
        return env['_scan_channels']('2026-12-16T12:00:00')

    def ap(self, age=10, kind='ap', radio=None):
        from datetime import timedelta
        return dict(device_type=kind,last_ap_poll=(datetime(2026,12,16,12)-timedelta(seconds=age)).isoformat(),
                    interfaces_json=json.dumps([radio or dict(band='5g',channel=36)]))

    def test_any_ap_in_local_registry_is_used_without_site_list(self):
        self.assertEqual(self.channels({'AP1':self.ap(), 'AP3':self.ap(5)}), {'5180':55})

    def test_departed_stale_future_and_robot_entries_are_ignored(self):
        self.assertEqual(self.channels({'AP1':self.ap(60),'AP2':self.ap(-1),
                         'twin-scout-golf':self.ap(kind='robot'),'AP4':{}}), {})

    def test_all_bands_and_malformed_data(self):
        entries={'AP1':self.ap(radio=dict(band='2.4g',channel=1)),
                 'AP2':self.ap(radio=dict(band='6g',channel=5)),
                 'AP3':self.ap(radio=dict(band='6g',channel=2))}
        entries['AP4']=dict(device_type='ap',last_ap_poll='bad',interfaces_json='bad')
        self.assertEqual(self.channels(entries),{'2412':50,'5975':50})


if __name__=='__main__': unittest.main(verbosity=2)
