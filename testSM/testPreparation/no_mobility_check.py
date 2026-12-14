"""Offline checks: fake Redis only; no installed config or robot/network calls.
Run: python testSM/testPreparation/no_mobility_check.py
Test dependency: fakeredis. FastAPI is already an NMS dependency.
"""
import ast
import importlib
import asyncio
import contextlib
import csv
import io
import json
import sys
import tempfile
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT),str(ROOT/'sitemap/CommonCheckers')]
import fakeredis
from fastapi import HTTPException
from sitemap.CommonCheckers.checker.registration_csv import parse_registration_csv,CSV_COLUMNS,CsvFormatError
from tools.preparation.nms_preparation_policy import apply_policy,check_policy_unchanged,mobility_positions
from tools.preparation.nms_preparation_registration import validate,compile_operations
from tools.preparation.nms_preparation_lifecycle import Lifecycle
from tools.preparation.nms_preparation_delivery import Conflict
import tools.preparation.nms_preparation_gate as gate
import tools.preparation.nms_preparation_runtime as runtime

A,E='twin-scout-alpha','twin-scout-echo'
NOW='2026-11-29-08:00:02'
FMT='%Y-%m-%d-%H:%M:%S'
def mod(name,**kw):
 m=types.ModuleType(name);m.__dict__.update(kw);return m

def selected(filename,names,env):
 tree=ast.parse((ROOT/filename).read_text(encoding='utf-8-sig'))
 nodes=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in names]
 exec(compile(ast.Module(body=nodes,type_ignores=[]),filename,'exec'),env)
 return env

def raw(xy='',robot=E,action='scan.start',category='scan',args=None):
 f=io.StringIO(newline='');w=csv.writer(f)
 w.writerow(CSV_COLUMNS)
 w.writerow([robot,0,category,action,json.dumps(args or {}),'','','',robot,xy])
 w.writerow([robot,60,'scan','scan.stop','{}','','','','',''])
 return f.getvalue().encode()

class FakeRedis(fakeredis.FakeRedis):
 def xadd(self,key,fields,*args,**kw):
  xid=super().xadd(key,fields,*args,**kw)
  if fields.get('action')=='health.check.static':
   scanner=key.removeprefix('cmd:')
   req=json.loads(fields['args_json'])['request_id']
   super().xadd('ack:'+scanner,dict(cmd_id=xid,status='ok',detail=json.dumps(dict(schema='static_health_v1',request_id=req,status='PASS'))))
  if fields.get('action') == 'health.check.ax210_profiles':
   scanner = key.removeprefix('cmd:')
   args = json.loads(fields['args_json'])
   detail = dict(schema='ax210_profile_health_v1', request_id=args['request_id'],
                 status='PASS', profile_uuids=args['profile_uuids'])
   status = 'ok'
   if getattr(self, 'reject_ax210_profile', False):
    status = 'error'
    detail.update(status='FAIL', reason='profile must be bound to the AX210 interface')
   super().xadd('ack:'+scanner, dict(cmd_id=xid, status=status, detail=json.dumps(detail)))
  return xid

class Checks(unittest.TestCase):
 def setUp(self):
  self.r=FakeRedis(decode_responses=True)
  self.flags={A:True,E:False}
  self.config=mod('config',r=self.r,KEY_PREFIX='test:',KEY_REGISTRY='robots',KEY_EXPERIMENT_REGISTRY='experiments',
    KEY_MOBILITY_CMD_STREAM='moves',KEY_TRAFFIC_CMD_STREAM='traffic',TIME_FMT=FMT,MOBILITY_ROBOT_RESTRICT_RADIUS_M=.5,
    key_scanner_meta=lambda s:'meta:'+s,key_cmd_stream=lambda s:'cmd:'+s,key_cmdack_stream=lambda s:'ack:'+s)
  self.utility=mod('utility',local_ts=lambda:NOW,parse_local_dt=lambda t:datetime.strptime(t,FMT),
    _hset_many=lambda k,v:self.r.hset(k,mapping=v))
  env=selected('m1Registry.py',{'_bool_from_meta'},dict(Dict=dict,Any=object))
  self.registry=mod('m1Registry',whitelist_meta_get=lambda s:({'mobility_pose_required_on_register':self.flags[s]} if s in self.flags else {}),
    _bool_from_meta=env['_bool_from_meta'],require_whitelisted=lambda s:None)
  self.mods=patch.dict(sys.modules,{'config':self.config,'utility':self.utility,'m1Registry':self.registry})
  self.mods.start();self.addCleanup(self.mods.stop)
  for s in (A,E):self.r.hset('meta:'+s,mapping=dict(last_seen=NOW,last_poll=NOW,registration_status='ready',device_type='robot'))
  # Force the module to bind the current test's config instead of a prior fake.
  sys.modules.pop('tools.preparation.nms_static_readiness',None)
 def health(self,names,**kw):
  nms_static_readiness = importlib.import_module('tools.preparation.nms_static_readiness')
  return asyncio.run(nms_static_readiness.check_targets(names,**kw))
 def test_blank_j_preserves_robot_roster(self):
  m=apply_policy(parse_registration_csv(raw()))
  self.assertEqual(m['robot_count'],1);self.assertIsNone(m['initial_positions'][0]['x_m'])
  self.assertEqual(mobility_positions(m),[])
 def test_arbitrary_coordinates_ignored_for_nonmobility(self):
  m,report=validate(raw('(1000,-500)'),None,ROOT,'OfficeWithoutMap')
  self.assertTrue(report['ok']);self.assertFalse(m['initial_positions'][0]['pose_required'])
 def test_registration_validation_without_any_map_or_heading_lut(self):
  with patch.dict(sys.modules,{'preferred_direction_helper':None}):
   m,report=validate(raw(),None,ROOT,'OfficeWithoutMap')
  self.assertTrue(report['ok']);self.assertEqual(len(m['commands']),2)
 def test_default_policy_still_requires_initial_coordinates(self):
  self.flags.pop(E)
  with self.assertRaisesRegex(ValueError,'column J'):apply_policy(parse_registration_csv(raw()))
 def test_explicit_true_still_requires_initial_coordinates(self):
  with self.assertRaisesRegex(ValueError,'column J'):apply_policy(parse_registration_csv(raw(robot=A)))
 def test_no_mobility_commands_for_waived_robot(self):
  with self.assertRaisesRegex(ValueError,'not allowed'):apply_policy(parse_registration_csv(raw('(5,3)',action='mobility.move',category='mobility',args={'x_m':5,'y_m':2.8})))
 def test_missing_location_cannot_enable_mobility(self):
  with self.assertRaises(CsvFormatError):parse_registration_csv(raw(action='mobility.report.location',category='mobility'))
 def test_malformed_coordinates_still_rejected(self):
  with self.assertRaises(CsvFormatError):parse_registration_csv(raw('(oops,3)'))
 def test_policy_changes_require_reregistration(self):
  m=apply_policy(parse_registration_csv(raw()));self.flags[E]=True
  with self.assertRaisesRegex(ValueError,'changed'):check_policy_unchanged(m)
 def test_demoroom_keeps_preferred_heading_gate(self):
  with patch.dict(sys.modules,{'preferred_direction_helper':mod('preferred_direction_helper',lookup_preferred_direction=lambda **kw:dict(ok=False))}):
   with self.assertRaisesRegex(ValueError,'No preferred heading'):validate(raw('(0,0)',robot=A),None,ROOT,'DemoRoom')
 def test_ordinary_invalid_command_rejected(self):
  with self.assertRaises(HTTPException):validate(raw(action='scan.invalid'),None,ROOT,'OfficeWithoutMap')
 def test_shutdown_valid_without_coordinates(self):
  content=raw(action='system.shutdown',category='system').splitlines(keepends=True)
  m,report=validate(b''.join(content[:2]),None,ROOT,'OfficeWithoutMap')
  self.assertTrue(report['ok'])
 def test_health_skips_gyro_camera_commands(self):
  result=self.health([E]);self.assertIn('polling',result[E]);self.assertEqual(self.r.xlen('cmd:'+E),0)
 def test_health_mixed_checks_only_mobile_robot(self):
  result=self.health([A,E]);self.assertEqual(result[A],'static PASS')
  self.assertEqual(self.r.xlen('cmd:'+A),1);self.assertEqual(self.r.xlen('cmd:'+E),0)
 def test_stationary_robot_requires_requested_ax210_profile(self):
  profile = '03f94f7b-ea71-4266-8eb3-0fc75a1118f9'
  result = self.health([E], ax210_profiles={E: {profile}})
  self.assertIn('AX210 profile PASS', result[E])
  (_, row), = self.r.xrange('cmd:'+E)
  self.assertEqual(row['action'], 'health.check.ax210_profiles')
  self.assertEqual(json.loads(row['args_json'])['profile_uuids'], [profile])

 def test_failed_ax210_binding_blocks_preparation(self):
  self.r.reject_ax210_profile = True
  with self.assertRaises(HTTPException) as raised:
   self.health([E], ax210_profiles={E: {'03f94f7b-ea71-4266-8eb3-0fc75a1118f9'}})
  self.assertIn(E, raised.exception.detail)
  self.assertIn('profile must be bound', raised.exception.detail)
  self.assertEqual(self.r.xlen('cmd:'+E), 0)

 def test_offline_robot_still_fails(self):
  self.r.hset('meta:'+E,'last_seen','2026-11-29-07:58:00')
  with self.assertRaises(HTTPException):self.health([E])
 def test_reports_without_polls_still_fail(self):
  self.r.hdel('meta:'+E,'last_poll')
  import tools.preparation.nms_static_readiness as health
  with patch.object(health,'time',types.SimpleNamespace(monotonic=iter([0,0,31]).__next__)):
   with self.assertRaisesRegex(HTTPException,'not polling'):self.health([E])
 def test_health_respects_cancel(self):
  with self.assertRaises(HTTPException):self.health([E],owns_attempt=lambda:False)
 def setup_lifecycle(self,m):
  self.st=Lifecycle(self.r,gate.prefix());self.uid='test-run'
  self.st.create(dict(nms_id='Office',experiment_id='NoMobility',session_id='default',registered_at=NOW,command_count=len(m['commands'])),
    [('command_sheet_file',('NoMobility.csv',b'csv','text/csv'))],dict(phase='awaiting_attempt',attempt=0,updated_at=NOW),self.uid)
  self.st.activate(self.uid,m,self.config.KEY_EXPERIMENT_REGISTRY,dict(registration_uid=self.uid,state='preparing',start_at='',end_at=''),NOW)
  self.r.set(gate.prefix()+':worker_lock',gate.OWNER)
  self.st.claim(self.uid,gate.OWNER,NOW)
  return self.st.begin(self.uid,gate.OWNER,NOW)
 def invoke(self,m,cancel=False,fail=False):
  d=self.setup_lifecycle(m);calls=[]
  class Lock:
   def acquire(self,**kw):return True
   def owned(self):return True
   def release(self):pass
  async def health(*a,**kw):
   if cancel:self.st.request_cancel(self.uid,NOW)
   if fail:raise ValueError('offline')
   return {s:'connected' for s in a[0]}
  async def position(**kw):
   calls.append((kw['scanner'],kw['measure_only']))
   return dict(status='measured' if kw['measure_only'] else 'ready')
  modules={'tools.preparation.nms_static_readiness':mod('tools.preparation.nms_static_readiness',check_targets=health),
   'tools.preparation.nms_preparation_positioning':mod('tools.preparation.nms_preparation_positioning',NmsPositioningPort=lambda:object(),position_once=position,PositioningError=ValueError),
   'tools.experiment_completion.nms_experiment_completion':mod('tools.experiment_completion.nms_experiment_completion',lifecycle_lock=Lock,start_registration=lambda *a:calls.append('completion_timer')),
   'm8mobility_trace':mod('m8mobility_trace',experiment_trace_boundary=contextlib.nullcontext),
   'm4Commands':mod('m4Commands',_resolve_operator_args=lambda s,a,v:v,_resolve_ap_sta_alias=lambda a,v:v)}
  with patch.dict(sys.modules,modules),patch.object(runtime,'reset'),patch.object(runtime,'freeze'),patch.object(runtime,'now',return_value=NOW):
   asyncio.run(runtime._attempt(self.uid,d))
  return self.st.load(self.uid),calls
 def test_no_pose_worker_releases_commands_and_starts_completion_timer(self):
  m=apply_policy(parse_registration_csv(raw()));d,calls=self.invoke(m)
  self.assertTrue(d['runtime']['released']);self.assertEqual(d['runtime']['ready'],[E])
  self.assertEqual(calls,['completion_timer']);self.assertEqual(self.r.xlen('cmd:'+E),2)
  self.assertFalse(runtime.before_finalize({'registration_uid':self.uid}))
  def finish(d):
   d['registered']=True;d['state_queue']=[];d['snapshot']['state']='wrapping_up';return d
  self.st._edit(self.uid,finish)
  self.assertTrue(runtime.before_finalize({'registration_uid':self.uid}))
 def test_mixed_worker_positions_only_required_participant(self):
  m=apply_policy(parse_registration_csv(raw()))
  m['initial_positions'].append(dict(scanner=A,x_m=5.,y_m=3.,heading_deg=0.,pose_required=True))
  m['commands'].append(dict(scanner=A,category='scan',action='scan.start',args={},row_number=4,t_offset_sec=0))
  d,calls=self.invoke(m)
  self.assertTrue(d['runtime']['released']);self.assertEqual(set(d['runtime']['ready']),{A,E})
  self.assertEqual(calls,[(A,True),(A,False),'completion_timer'])
 def test_no_pose_failure_retries_in_sixty_seconds(self):
  d,calls=self.invoke(apply_policy(parse_registration_csv(raw())),fail=True)
  self.assertFalse(d['runtime']['released']);self.assertEqual(d['runtime']['retry_at'],'2026-11-29-08:01:02')
  self.assertEqual(self.r.xlen('cmd:'+E),0)
 def test_delete_during_health_cannot_release_commands(self):
  d,calls=self.invoke(apply_policy(parse_registration_csv(raw())),cancel=True)
  self.assertTrue(d['runtime']['cancel_requested']);self.assertFalse(d['runtime']['released'])
  self.assertEqual(self.r.xlen('cmd:'+E),0)
 def test_reset_waived_robot_never_resumes_mobility_or_loads_map(self):
  d=self.setup_lifecycle(apply_policy(parse_registration_csv(raw())))
  store=mod('m8mobility_state_store',key_state=lambda s:'state:'+s,key_pose=lambda s:'pose:'+s,_save_stop=lambda *a:None)
  def forbidden(*a):raise AssertionError('mobility must not run')
  with patch.dict(sys.modules,{'m8mobility':mod('m8mobility',_ensure_mobility_assets_ready=forbidden,manual_resume=forbidden),
                             'm8mobility_state_store':store}),patch.object(runtime,'quiescent',return_value=True):runtime.reset(d)
  self.assertEqual(self.r.hget('state:'+E,'stop_experiment'),'false')
 def test_actual_registration_with_blank_j_skips_route_preview(self):
  import tools.preparation.nms_preparation_registration as reg
  class Upload:
   filename='NoMobility.csv'
   async def read(self):return raw()
  class Lock:
   def acquire(self,**kw):return True
   def owned(self):return True
   def release(self):pass
  def forbidden(*a):raise AssertionError('must not render DemoRoom route')
  modules={'m4Commands':mod('m4Commands',__file__=str(ROOT/'m4Commands.py'),_nms_lab_id=lambda:'OfficeWithoutMap',
      m1Registry=self.registry,_require_empty_experiment_registry=lambda:None,_registration_route_previews=forbidden),
    'm8mobility':mod('m8mobility',_get_state=lambda s:'s7stopped'),
    'tools.experiment_completion.nms_experiment_completion':mod('tools.experiment_completion.nms_experiment_completion',lifecycle_lock=Lock)}
  with patch.dict(sys.modules,modules):result=asyncio.run(reg.register(Upload(),None,'trial'))
  self.assertTrue(result['registered']);self.assertEqual(result['state'],'preparing')
  self.assertEqual(result['route_preview']['status'],'not_applicable')
  self.assertEqual(self.r.xlen('cmd:'+E),0)
  d=Lifecycle(self.r,gate.prefix()).load(result['registration_uid'])
  self.assertEqual(d['runtime']['manifest']['initial_positions'][0]['scanner'],E)
  self.assertEqual(d['runtime']['registry_fields']['mobility_scanners_json'],'[]')
 def test_offline_authoring_accepts_blank_j_but_does_not_override_whitelist(self):
  from checker.checker_runner import validate_script
  with tempfile.TemporaryDirectory() as tmp:
   p=Path(tmp)/'scan.csv';p.write_bytes(raw())
   report=validate_script(script_csv=p,common_dir=ROOT/'sitemap/CommonCheckers',site_dir=ROOT/'sitemap/OfficeWithoutMap')
  self.assertTrue(report['ok'])
  self.flags[E]=True
  with self.assertRaisesRegex(ValueError,'column J'):validate(raw(),None,ROOT,'OfficeWithoutMap')
 def test_waived_robot_registration_is_not_experiment_failure(self):
  states=[]
  env=dict(Dict=dict,Any=object,RegisterReq=object,utility=self.utility,S7_STOPPED='s7stopped',
     key_state=lambda s:'state:'+s,_set_state=lambda *a:states.append(a),_save_registration_mobility_report=lambda *a:None)
  selected('m1Registry.py',{'_bool_from_meta','_mark_mobility_not_ready','_process_registration_mobility'},env)
  result=env['_process_registration_mobility'](E,{'mobility_pose_required_on_register':False},types.SimpleNamespace(mobility_report_at_registration=None),NOW)
  self.assertFalse(result['mobility_ready']);self.assertEqual(states[0][1],'s7stopped')
  self.assertEqual(self.r.hget('state:'+E,'stop_experiment'),'false')

if __name__=='__main__':unittest.main(verbosity=2)
