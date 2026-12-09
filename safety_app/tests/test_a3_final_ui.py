"""Offline verification of the explicit end-user publication workflow."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
import pandas as pd

from services import zone_apply as za, rules_sync as rs, qualification_rules as qr
from services.zones import save_one_zone, delete_all_zones, load_zones
from services import s1_integration as s1
from services.live_configuration import load_live_risk_policy
from services.dashboard_view import dashboard_rows, name_for

SHAPE={'points':[{'x':0.1,'y':0.1},{'x':0.8,'y':0.1},{'x':0.8,'y':0.8}]}
CONFIG={'risk_level':'ATTENTION','max_people':3,'dwell_seconds':10,'person_class':'pessoa'}

class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name); self.root=root
        self.env=patch.dict(os.environ,{'A3_ZONES_PATH':str(root/'zones.json'),'A3_RISK_POLICY_PATH':str(root/'risk.json'),
            'A3_RULES_REGISTRY_DIR':str(root/'rules'),'A3_HTTP_ZONES_DIR':str(root/'registry'),
            'A3_ZONES_MODE':'http','A3_REGISTRY_BASE_URL':'http://10.0.0.9:8502','A3_SOURCE_ID':'VER6',
            'A3_S1_ARTIFACT_ID':'zones-a3','A3_KAFKA_BOOTSTRAP_SERVERS':'offline:9092','A3_ZONES_NEXT_VERSION':'zones-a3-5',
            'A3_RULES_MIN_VERSION':'1','A3_LOG_DIR':str(root/'logs')},clear=True)
        self.env.start();self.addCleanup(self.env.stop)
        self.patch_draft=patch.object(qr,'DRAFT_PATH',root/'draft.json');self.patch_draft.start();self.addCleanup(self.patch_draft.stop)
        self.seq=[]
        def send(msg,*args,**kwargs):self.seq.append(('S1',msg['payload']['artifact_version']))
        def reply(rules,version,broker):
            self.seq.append(('S2',version))
            return {'command':{'message_id':str(uuid4())},'reply':{'status':'OK','applied_rule_ids':[r['rule_id'] for r in rules]}}
        self.sender=patch.object(s1,'_send',side_effect=send);self.sender.start();self.addCleanup(self.sender.stop)
        self.http=patch.object(s1,'verify_http_bytes',return_value=b'');self.http.start();self.addCleanup(self.http.stop)
        self.floor=patch.object(za.remote,'cloud_publication_floor',side_effect=lambda b,a,m:(m,1,[]));self.floor.start();self.addCleanup(self.floor.stop)
        self.rpc=patch.object(qr,'send_s2_rules',side_effect=reply);self.rpc.start();self.addCleanup(self.rpc.stop)

    def apply(self):
        zones=load_zones();p,r,_,_=za.plan_changes(zones)
        return za.apply_changes(zones,100,100,500,1500,approved_digest=za.approval_digest(zones,p,r,100,100,500,1500))

    def test_create_edit_delete_last_publish_and_preserve_versions(self):
        row=save_one_zone([],SHAPE,'Passagem',CONFIG)
        first=self.apply(); self.assertEqual([x[0] for x in self.seq],['S1','S2']); self.assertEqual(first['rules_count'],3)
        self.assertTrue(za.current_configuration(load_zones()))
        old_policy=load_live_risk_policy();self.assertEqual(old_policy['zones'][row['zone_id']]['name'],'Passagem')
        first_file=self.root/'registry'/(first['zones_version']+'.json');original=first_file.read_bytes()
        save_one_zone(load_zones(),SHAPE,'Travessia',{**CONFIG,'max_people':4},edit_id=row['zone_id'])
        self.assertFalse(za.current_configuration(load_zones()))
        second=self.apply(); self.assertNotEqual(first['zones_version'],second['zones_version']);self.assertEqual(first_file.read_bytes(),original)
        self.assertEqual(load_zones()[0]['zone_id'],row['zone_id'])
        self.assertEqual(name_for(row['zone_id'],{'policy_version':old_policy['version']},{}),'Passagem')
        delete_all_zones(load_zones()); third=self.apply(); self.assertEqual(third['rules_count'],0)
        self.assertEqual(json.loads((self.root/'registry'/(third['zones_version']+'.json')).read_text())['zones'],[])
        self.assertEqual(load_live_risk_policy()['zones'],{});self.assertEqual(qr.load_draft(),{'rules':[]})
        self.assertEqual(len(rs.state()['confirmed']),3);self.assertTrue(za.current_configuration([]))

    def test_retry_after_s2_timeout_does_not_mint_new_zones(self):
        save_one_zone([],SHAPE,'Passagem',CONFIG)
        with patch.object(qr,'send_s2_rules',side_effect=TimeoutError('offline timeout')):
            with self.assertRaises(TimeoutError):self.apply()
        self.assertEqual(rs.state()['rules']['status'],'UNCONFIRMED')
        self.assertFalse(za.current_configuration(load_zones()))
        version=rs.state()['zones']['version']; result=self.apply()
        self.assertEqual(result['zones_version'],version)
        self.assertEqual([x[0] for x in self.seq],['S1','S2'])
        self.assertTrue(za.current_configuration(load_zones()))

    def test_stale_approval_no_network_or_policy_write(self):
        row=save_one_zone([],SHAPE,'Passagem',CONFIG);zones=load_zones();p,r,_,_=za.plan_changes(zones)
        digest=za.approval_digest(zones,p,r,100,100,500,1500)
        save_one_zone(zones,SHAPE,'Alterada',CONFIG,edit_id=row['zone_id'])
        with self.assertRaisesRegex(ValueError,'mudaram'):
            za.apply_changes(zones,100,100,500,1500,approved_digest=digest)
        self.assertFalse((self.root/'risk.json').exists());self.assertEqual(self.seq,[])

    def test_approval_includes_draft_and_policy(self):
        row=save_one_zone([],SHAPE,'Passagem',CONFIG); zones=load_zones();p,r,_,_=za.plan_changes(zones)
        digest=za.approval_digest(zones,p,r,100,100,500,1500)
        qr.save_draft(qr.append_zone_rule({'rules':[]},row['zone_id'],'ZONE_EXIT'))
        with self.assertRaisesRegex(ValueError,'mudou'):
            za.apply_changes(zones,100,100,500,1500,approved_digest=digest)
        self.assertEqual(self.seq,[])

    def test_manual_rules_other_zone_preserved_deleted_zone_removed(self):
        row=save_one_zone([],SHAPE,'Passagem',CONFIG)
        draft=qr.append_zone_rule({'rules':[]},row['zone_id'],'ZONE_EXIT')
        draft=qr.append_zone_rule(draft,'obsolete','ZONE_EXIT'); qr.save_draft(draft)
        policy,proposal,removed,warnings=za.plan_changes(load_zones())
        self.assertIn('a3-zone_exit-obsolete',removed)
        self.assertTrue(any(r['event_type']=='ZONE_EXIT' and r.get('zone_id')==row['zone_id'] for r in proposal['rules']))
        self.assertFalse(any(r.get('zone_id')=='obsolete' for r in proposal['rules']))

class PresentationTests(unittest.TestCase):
    def test_user_labels_time_confidence_and_no_fake_name(self):
        df=pd.DataFrame([{'ID do evento':'e','Zona (ID)':'z','Risco':'ATTENTION','Tipo':'ZONE_ENTER',
            'Grau de violação':2,'Horário da violação':'2026-12-04T02:16:17.896Z'}])
        records=[{'event_id':'e','payload':{'confidence':.937},'decision':{}}]
        row=dashboard_rows(df,records,{'z':{'Faixa'}}).iloc[0]
        self.assertEqual(row['Horário'],'03/12/2026 23:16:17'); self.assertEqual(row['Zona'],'Faixa')
        self.assertEqual(row['Ocorrência'],'Entrada na zona');self.assertEqual(row['Gravidade'],'2 — Média')
        self.assertAlmostEqual(row['Confiança (%)'],93.7)
        row=dashboard_rows(df,[],{'z':{'Antigo','Novo'}}).iloc[0]
        self.assertEqual(row['Zona'],'Zona histórica (nome não identificado)'); self.assertTrue(pd.isna(row['Confiança (%)']))

class DashboardLatencyTests(unittest.TestCase):
    def test_real_dashboard_latency_not_registration_latency_or_preview_average(self):
        source = {'ID do evento':'e','Zona (ID)':'z','Risco':'ATTENTION','Tipo':'ZONE_ENTER',
            'Grau de violação':2,'Horário da violação':'2026-12-04T02:16:17.896Z',
            'Latência (ms)':1234,'Latência Dashboard (ms)':19876}
        frame = pd.DataFrame([source, {**source,'ID do evento':'f','Latência Dashboard (ms)':7321}])
        result = dashboard_rows(frame, [], {'z':{'Faixa'}})
        self.assertEqual(result['Latência (s)'].tolist(),[19.88,7.32])
        self.assertEqual(frame['Latência Dashboard (ms)'].tolist(),[19876,7321])

    def test_missing_invalid_and_zero_dashboard_latency(self):
        source = {'ID do evento':'e','Zona (ID)':'z','Risco':'ATTENTION','Tipo':'ZONE_ENTER',
            'Grau de violação':2,'Horário da violação':'2026-12-04T02:16:17.896Z'}
        for value in (None,pd.NA,-1):
            result=dashboard_rows(pd.DataFrame([{**source,'Latência Dashboard (ms)':value}]),[],{})
            self.assertTrue(pd.isna(result.iloc[0]['Latência (s)']))
        self.assertEqual(dashboard_rows(pd.DataFrame([{**source,'Latência Dashboard (ms)':0}]),[],{}).iloc[0]['Latência (s)'],0)

    def test_alert_bridge_measures_content_and_deduplicates_height(self):
        js=(Path(__file__).resolve().parents[1]/'components/b6_alert_console_frontend/bridge.js').read_text()
        self.assertIn('root.getBoundingClientRect().height',js)
        self.assertIn('if (height === lastHeight) return',js)
        self.assertIn('heightObserver.observe',js)
        self.assertNotIn('document.documentElement.scrollHeight',js)

if __name__=='__main__':unittest.main()
