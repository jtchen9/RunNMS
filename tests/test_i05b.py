"""I05-B. The manual AP2 ACK is a fixture, never an I04-C observation."""
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT/'tools'))
import ap_qos as qos
import temporal_dataset_core as core
import temporal_dataset_export as export

ACK = json.loads((ROOT/'tests/fixtures/I05A_AP2_5G.json').read_text(encoding='utf-8-sig'))
EXP = dict(lab_id='SharedOffice', experiment_id='I05', session_id='default',
           registration_uid='test-registration', state='running')


def report():
    return dict(ACK, **{k:EXP[k] for k in qos.SCOPE}, scanner='AP2', requested_band='5G',
                action='ap.qos.get', raw=json.loads(ACK['detail']))


def batch(item):
    return dict(session_uid='default__v000001', raw=dict(experiment=EXP, ap_qos_reports=[item]))


def source(items):
    archive = dict(manifest=dict(site_id='SharedOffice', experiment_id='I05',
                   session_id='default',session_uid='default__v000001'),
                   registration_meta=EXP, frames=[], measurements=[batch(i) for i in items])
    return core.Source(None, 'a'*64, dict(window=dict(start='2026-12-31T12:21:00+08:00'),
                       duration_sec=120), [],[],[],[],{}, {},{},[],archive)


def project(*items, offset=0):
    sources = {'default':source(items)}
    return export.build_data(sources, core.plan_clips(sources,[('default',offset,60)]))


class Profiles(unittest.TestCase):
    def test_ap2(self):
        d = project(report(), report())
        row, = d['records']
        self.assertEqual(row['kind'], 'ap_qos')
        self.assertEqual(len(row['provenance']), 2)
        data = row['data']
        self.assertEqual(data['ack']['detail'], ACK['detail'])
        self.assertEqual(data['clip_positions'][0]['dataset_offset_sec'], 7)
        p = data['profiles']
        self.assertEqual((p['radio_id'],p['band']), ('ath12k_hw1','5G'))
        self.assertEqual([b['kind'] for b in p['bsses']], ['fronthaul','backhaul'])
        for b in p['bsses']+[p['ap_transmit']]:
            v = [b['edca'][k] for k in qos.ACS]
            self.assertEqual([x['w'] for x in v], [4,8,16,16])
            self.assertEqual([x['m'] for x in v], [1,1,2,6])
            self.assertEqual([x['txop_limit_us'] for x in v], [1504,3008,0,0])
            self.assertEqual(v[0]['aifsn'], 2 if 'bssid' in b else 1)
        self.assertFalse(p['ap_transmit']['firmware_verified'])
        self.assertIsNone(p['ap_transmit']['edca']['BK']['acm'])
        self.assertFalse(p['bsses'][0]['edca']['BK']['acm'])

    def test_invalid_and_wrong_scope(self):
        for change in (dict(status='error'),dict(detail='{'),dict(requested_band='6G')):
            row, = project(dict(report(), **change))['records']
            self.assertIsNone(row['data']['profiles'])
            self.assertTrue(row['data']['issues'])
        for k in qos.SCOPE:
            self.assertFalse(project(dict(report(), **{k:'wrong'}))['records'])
        self.assertIsNone(project(report(), offset=60)['records'][0]['data']['profiles'])
        self.assertIsNone(project(report(),dict(report(),status='error'))['records'][0]['data']['profiles'])

    def test_nonbinary(self):
        item = report()
        item['raw']['bsses'][0]['edca']['BE']['cwmax'] = 47
        item['detail'] = json.dumps(item['raw'])
        data = project(item)['records'][0]['data']
        self.assertIsNone(data['profiles']['bsses'][0]['edca']['BE']['m'])
        self.assertIn('nonbinary CW growth',data['issues'])

    @unittest.skipUnless(os.getenv('I04C_ZIP'), 'Set I04C_ZIP for actual archive')
    def test_real_archive(self):
        sources = core.load_sources([Path(os.environ['I04C_ZIP'])])
        clips = core.plan_clips(sources)
        d = export.build_data(sources, clips)
        self.assertEqual([len(d[k]) for k in ('topology','observations','radio_observations','records')],
                         [132,1106,1638,3202])
        self.assertFalse(any(r['kind']=='ap_qos' for r in d['records']))
        s, = sources.values()
        # Even a matching envelope must not backdate the later manual sample.
        exp = s.archive['measurements'][10]['raw']['experiment']
        item = dict(report(), **{k:exp[k] for k in qos.SCOPE})
        s.archive['measurements'].append(dict(raw=dict(experiment=exp, ap_qos_reports=[item])))
        issues = []
        rows = []
        qos.project(s,clips,lambda k,i,data,prov: rows.append(data),issues)
        self.assertIsNone(rows[0]['profiles'])
        self.assertEqual(issues[0]['detail'],'outside experiment')


class Delivery(unittest.TestCase):
    def setUp(self):
        import fakeredis
        self.r = fakeredis.FakeRedis(decode_responses=True)
        self.cfg = SimpleNamespace(r=self.r, KEY_PREFIX='nms:',key_cmd_stream=lambda s:'cmd:'+s)

    def capture(self, manual=False):
        cmd = dict(action='ap.qos.get', category='ap', args_json='{"band":"5G"}')
        if not manual:
            cmd.update(EXP)
        self.r.xadd('cmd:AP2',cmd,id=ACK['cmd_id'])
        for _ in range(2):
            qos.capture(self.cfg,'AP2',SimpleNamespace(**ACK),ACK['finished_at'], ACK['finished_at'])

    def test_manual(self):
        self.capture(True)
        self.assertFalse(self.r.keys('nms:qos:*'))

    def test_retries_and_scope(self):
        self.capture()
        name = qos.key(self.cfg, EXP['registration_uid'])
        self.assertEqual(self.r.hlen(name),1)
        self.assertGreater(self.r.ttl(name),0)
        send = Mock(side_effect=[(False,'timeout',0,0),(True,'ok',0,0)])
        qos.forward(self.cfg,dict(EXP,registration_uid='other'),send)
        qos.forward(self.cfg,dict(EXP,experiment_id='other'),send)
        send.assert_not_called()
        for n in (0,1,0):
            self.assertEqual(qos.forward(self.cfg,EXP,send)['sent_ap_qos_reports'], n)
        self.assertEqual(send.call_count,2)
        item, = send.call_args.kwargs['ap_qos_reports']
        self.assertEqual(item['detail'],ACK['detail'])
        self.assertEqual(qos.normalize(item),qos.normalize(report()))
