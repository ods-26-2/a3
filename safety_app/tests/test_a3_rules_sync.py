"""Regression tests for actual A3 launch path. No external network."""
import json
import tempfile
import unittest
import os
from pathlib import Path
from unittest.mock import Mock, patch
from services import rules_sync as rs
from services import qualification_rules as qr
from services.diagnostics import Observation, TOPICS
from services.simulation_control import SimulationControl
from services.zones import to_s1_pixels
from services.kafka_engine import A3KafkaEngine
from test_a3_zone_automation_and_dashboard import zone, event, ZONE


class SyncTests(unittest.TestCase):
    def setUp(self):
        from services.run_guard import bind_control
        self.addCleanup(bind_control,None)
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.zones = [zone()]
        self.env = patch.dict(os.environ, {'A3_RULES_REGISTRY_DIR':str(self.root/'rules'), 'A3_SOURCE_ID':'VER6', 'A3_RULES_MIN_VERSION':'1', 'A3_ZONES_MODE':'manual', 'A3_MANUAL_ZONES_DIR':str(self.root/'zones')})
        self.env.start(); self.addCleanup(self.env.stop)
        self.draft = patch.object(qr, 'DRAFT_PATH', self.root/'draft.json'); self.draft.start(); self.addCleanup(self.draft.stop)
        self.z = patch.object(rs,'load_zones',side_effect=lambda:self.zones); self.z.start(); self.addCleanup(self.z.stop)
        self.policy = patch.object(rs,'load_live_risk_policy',return_value={'version':'matrix-test'}); self.policy.start(); self.addCleanup(self.policy.stop)
        self.content = to_s1_pixels(self.zones,'VER6',100,100)
        (self.root/'zones').mkdir(); (self.root/'zones'/'zones-a3-4.json').write_text(json.dumps(self.content))
        rs.mark_zones('zones-a3-4', self.content, self.zones,manual=True)
        self.ids = [r['rule_id'] for r in qr.generated_zone_rules(self.zones)]
    def send(self, rules, version, broker):
        return {'command':qr.build_s2_rules_command(rules,version),'reply':{'status':'OK','applied_rule_ids':[r['rule_id'] for r in rules]}}
    def test_sync_reuses_immutable_version_and_new_rpc_id(self):
        a=rs.synchronize('fake',sender=self.send); b=rs.synchronize('fake',sender=self.send)
        self.assertEqual(a['version'],b['version']); self.assertNotEqual(a['command_id'],b['command_id'])
        self.assertEqual(b['rule_ids'],self.ids); self.assertEqual(b['matrix_version'],'matrix-test')
        self.assertEqual(rs.state()['rules']['status'],'CONFIRMED')
    def test_incomplete_ack_blocks(self):
        def wrong(r,v,b):
            a=self.send(r,v,b); a['reply']['applied_rule_ids']=[];return a
        with self.assertRaises(RuntimeError):rs.synchronize('fake',sender=wrong)
        self.assertEqual(rs.state()['rules']['status'],'UNCONFIRMED')
        self.assertFalse(rs.state()['confirmed'])
    def test_changed_zone_requires_new_publication(self):
        self.zones=[zone(maximum=3,risk='ATTENTION')]
        with self.assertRaises(ValueError):rs.synchronize('fake',sender=self.send)
    def test_empty_rules_confirmed_only_intentional(self):
        self.zones=[zone(maximum=None,risk='SAFE')]; c=to_s1_pixels(self.zones,'VER6',100,100)
        (self.root/'zones'/'zones-a3-5.json').write_text(json.dumps(c)); rs.mark_zones('zones-a3-5',c,self.zones,manual=True)
        info=rs.synchronize('fake',sender=self.send); self.assertEqual(info['rule_ids'],[])
    def test_manual_orphan_blocked(self):
        qr.save_draft(qr.append_zone_rule({'rules':[]},'other-zone','ZONE_EXIT'))
        with self.assertRaises(ValueError):rs.synchronize('fake',sender=self.send)
    def test_ownership_filters_class_source_version_and_rule(self):
        info=rs.synchronize('fake',sender=self.send)
        m=event(rule_id=self.ids[0]); m['artifact_version']=info['version']; self.assertTrue(rs.owns_event(m))
        for mod in ({'artifact_version':'rules-a5-1'}, {'source_id':'OTHER','payload':{**m['payload'],'source_ids':['OTHER']}}, {'payload':{**m['payload'],'rule_id':'other'}}, {'payload':{**m['payload'],'class':'vehicle'}}):
            self.assertFalse(rs.owns_event({**m,**mod}))
    def test_start_only_after_confirmed_rules(self):
        engine=Mock(); engine.is_ready.return_value=True
        control=Mock(); control.snapshot.return_value={'busy':False}
        observer=Mock(); observer.thread.is_alive.return_value=True
        sequence=[]
        def sender(r,v,b):sequence.append('RULES');return self.send(r,v,b)
        control.start.side_effect=lambda *a:sequence.append('START')
        with patch('services.operational_readiness.operational_readiness',return_value=[]), patch.object(qr,'send_s2_rules',side_effect=sender):
            rs.start_ready('fake',engine,control,observer,60,60)
        self.assertEqual(sequence,['RULES','START']);control.start.assert_called_once_with(60,60)
    def test_timeout_no_start(self):
        engine=Mock(); engine.is_ready.return_value=True
        control=Mock(); control.snapshot.return_value={'busy':False}; observer=Mock()
        with patch('services.operational_readiness.operational_readiness',return_value=[]), patch.object(qr,'send_s2_rules',side_effect=TimeoutError('no reply')):
            with self.assertRaises(TimeoutError):rs.start_ready('fake',engine,control,observer,60,60)
        control.start.assert_not_called();observer.stop.assert_called_once()
    def test_engine_unavailable_no_start_or_sync(self):
        engine=Mock(); engine.is_ready.return_value=False
        control=Mock(); control.snapshot.return_value={'busy':False}; observer=Mock()
        with patch('services.operational_readiness.operational_readiness',return_value=[]), patch.object(qr,'send_s2_rules') as send:
            with self.assertRaises(RuntimeError):rs.start_ready('fake',engine,control,observer,60,60)
        send.assert_not_called(); control.start.assert_not_called()
    def test_no_commit_on_processing_error(self):
        engine=A3KafkaEngine(history_path=self.root/'history.sqlite'); engine.process_message=Mock(side_effect=OSError('database'))
        c=Mock(); m=Mock(); m.value.return_value=b'{}'
        with self.assertRaises(OSError):engine._process_record(c,m)
        c.commit.assert_not_called()
    def test_adopt_existing_http_zones_without_new_version(self):
        from services.s1_integration import publish_artifact, registered_versions
        root=self.root/'http'; base='http://10.0.0.5:8502'
        with patch.dict(os.environ,{'A3_ZONES_MODE':'http','A3_REGISTRY_BASE_URL':base,'A3_MANUAL_ZONES_DIR':str(self.root/'unused-manual')}), patch.object(rs,'registry_root',return_value=root), patch('services.s1_integration.verify_http_bytes'), patch('services.s1_integration._send'):
            result=publish_artifact(self.content,root,bootstrap_servers='fake',base_url=base,min_version=4)
            rs.adopt_published(result['version'],self.content,self.zones,root,'zones-a3')
            self.assertEqual(rs.check_zones()['version'],'zones-a3-4')
            self.assertEqual(len(registered_versions(root)),1)
            self.assertEqual(rs.synchronize('fake',sender=self.send)['zones_version'],'zones-a3-4')
    def test_configuration_blocked_during_simulation(self):
        from services.run_guard import bind_control
        control=Mock(); control.snapshot.return_value={"busy":True}
        bind_control(control)
        try:
            with self.assertRaises(ValueError):qr.save_draft({"rules":[]})
        finally:bind_control(None)
    def test_temporal_fields_required(self):
        rule=qr.generated_zone_rules(self.zones)[0]
        for k in ('min_duration_ms','debounce_ms'):
            with self.assertRaises(ValueError):qr.validate_s2_rules({'rules':[{a:b for a,b in rule.items() if a!=k}]})
    def test_counts_do_not_merge_sessions_or_artifacts(self):
        obs=Observation('VER6'); topic='ods.s1.position'
        for sid,v in [('s1','zones-a3-4'),('s2','zones-a3-4'),('s2','zones-a8-2')]:
            obs.ingest(topic,{'schema':topic,'producer':TOPICS[topic],'source_id':'VER6','session_id':sid,'artifact_version':v,'payload':{}})
        rows,_=obs.snapshot(); self.assertEqual(len(rows),3); self.assertTrue(all(r['Mensagens']==1 for r in rows))
    def test_duration_recorded_and_drain(self):
        c=SimulationControl('fake',lambda _:None,lambda *_:None)
        c.start(60,60); c.stop(); c.worker.join(1)
        snap=c.snapshot(); self.assertEqual(snap['duration_seconds'],60); self.assertTrue(snap['draining']); self.assertTrue(snap['stop_delivered'])
        self.assertIn('não confirmado',snap['state'])
