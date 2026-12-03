import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
from services import remote_zones as rz, rules_sync as rs, qualification_rules as qr
from services.zones import load_zones, save_one_zone, delete_one_zone, save_zone_monitoring

SHAPE={'points':[{'x':.1,'y':.1},{'x':.4,'y':.1},{'x':.4,'y':.4}]}
SHAPE2={'points':[{'x':.5,'y':.5},{'x':.8,'y':.5},{'x':.8,'y':.8}]}
CONFIG={'risk_level':'PROHIBITED','max_people':0,'dwell_seconds':0,'person_class':'pessoa'}
OTHER={'risk_level':'ATTENTION','max_people':3,'dwell_seconds':2,'person_class':'pessoa'}
VERSION='zones-a3-4'
ID='a3-81487c2f86e4-zona_3-1'
CONTENT={'coordinates':'PIXELS','source_ids':['VER6'],'zones':[{'zone_id':ID,'name':'Zona 3','polygon':[[10,10],[40,10],[40,40]],'enter_hysteresis_ms':500,'exit_hysteresis_ms':1500,'classes':['pessoa']}]}
RAW=json.dumps(CONTENT).encode(); SHA=hashlib.sha256(RAW).hexdigest()
DESC={'schema':'ods.artifact.published','message_type':'event','producer':'A3','payload':{'kind':'ZONES','owner':'A3','artifact_id':'zones-a3','artifact_version':VERSION,'hash_sha256':SHA,'uri':'http://10.0.0.5:8502/zones/'+VERSION+'.json'}}

class RemoteTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);root=Path(tmp.name)
        p=patch.dict(os.environ,{'A3_ZONES_PATH':str(root/'zones.json'),'A3_RULES_REGISTRY_DIR':str(root/'rules'),'A3_SOURCE_ID':'VER6','A3_S1_ARTIFACT_ID':'zones-a3','A3_REGISTRY_BASE_URL':'http://localhost:8502','A3_RULES_MIN_VERSION':'1','A3_ZONES_MODE':'http'});p.start();self.addCleanup(p.stop)
        p=patch.object(qr,'DRAFT_PATH',root/'draft.json');p.start();self.addCleanup(p.stop)
    def import_(self,**kw):
        args=dict(raw=RAW,version=VERSION,sha=SHA,width=100,height=100,expected_zones=load_zones(),rules_floor=9,descriptor=DESC);args.update(kw)
        return rz.import_zones(**args)
    def configured(self):
        self.import_(); return save_zone_monitoring(load_zones(),{ID:CONFIG})
    def test_import_without_publish_or_network(self):
        with patch('services.s1_integration._send') as send, patch.object(qr,'send_s2_rules') as rpc:
            z=self.import_();self.assertEqual(z[0]['zone_id'],ID);self.assertNotIn('monitoring',z[0]);self.assertEqual((rz.cache_dir()/(VERSION+'.json')).read_bytes(),RAW)
            send.assert_not_called();rpc.assert_not_called()
        with self.assertRaises(ValueError):rs.check_zones()
    def test_remote_preflight_and_version_floor(self):
        self.configured();self.assertEqual(rs.check_zones()['version'],VERSION)
        def sender(rules,version,broker):
            self.assertEqual(version,'rules-a3-9');self.assertEqual(rules[0]['zone_id'],ID)
            return {'command':qr.build_s2_rules_command(rules,version),'reply':{'status':'OK','applied_rule_ids':[r['rule_id'] for r in rules]}}
        with patch.object(rs,'load_live_risk_policy',return_value={'version':'matrix'}):
            self.assertEqual(rs.synchronize('fake',sender=sender)['status'],'CONFIRMED')
    def test_tamper_or_wrong_resolution_rejected(self):
        with self.assertRaises(ValueError):self.import_(raw=RAW+b' ')
        with self.assertRaises(ValueError):self.import_(width=20)
        self.assertEqual(load_zones(),[])
    def test_remote_limits_geometry_and_detach(self):
        z=self.configured()
        with self.assertRaises(ValueError):rs.check_zones([{**z[0],'points':SHAPE2['points']}])
        with self.assertRaises(ValueError):rs.check_zones([{**z[0],'monitoring':OTHER}])
        rz.detach_remote();self.assertEqual(load_zones(),z)
        with self.assertRaises(ValueError):rs.check_zones()
    def test_descriptor_exact_uri(self):
        with patch.object(rz,'verify_http_bytes',return_value=RAW) as get:
            self.assertEqual(rz.download_descriptor(DESC,'http://10.0.0.5:8502'),RAW)
            with self.assertRaises(ValueError):rz.download_descriptor(DESC,'http://10.0.0.6:8502')
            get.assert_called_once()
    def test_discovery_preserves_scope_and_floor(self):
        rules=[{'producer':'A3','payload':{'artifact_version':'rules-a3-8'}},{'producer':'A5','payload':{'artifact_version':'rules-a3-99'}}]
        with patch.object(rz,'read_tail',side_effect=[([DESC],False),(rules,True),([{'producer':'S1','source_id':'VER6','artifact_version':VERSION}],False)]):
            r=rz.discover('fake');self.assertEqual(r['rules_floor'],9);self.assertEqual(r['observed'],[VERSION]);self.assertTrue(r['notes'])
    def test_reimport_preserves_confirmed_settings(self):
        z=self.configured();self.assertEqual(self.import_(),z)
    def test_import_not_allowed_on_cloud(self):
        with patch.dict(os.environ,{'A3_REGISTRY_BASE_URL':'http://10.0.0.5:8502'}), self.assertRaises(ValueError):self.import_()
    def test_create_two_zones_preserves_risk_and_ids(self):
        a=save_one_zone([],SHAPE,'Primeira',CONFIG)
        b=save_one_zone(load_zones(),SHAPE2,'Segunda',OTHER)
        self.assertNotEqual(a['zone_id'],b['zone_id']);self.assertEqual(load_zones(),[a,b]);self.assertEqual(a['monitoring'],CONFIG)
        edited=save_one_zone(load_zones(),SHAPE2,'Outra',OTHER,edit_id=b['zone_id'])
        self.assertEqual(load_zones(),[a,edited]);self.assertEqual(edited['zone_id'],b['zone_id'])
        delete_one_zone(load_zones(),b['zone_id']);self.assertEqual(load_zones(),[a])
    def test_duplicate_and_stale_writes_rejected(self):
        a=save_one_zone([],SHAPE,'Primeira',CONFIG)
        for shape,name in [(SHAPE,'Outra'),({'points':SHAPE['points'][::-1]},'Invertida'),(SHAPE2,'primeira')]:
            with self.assertRaises(ValueError):save_one_zone(load_zones(),shape,name,OTHER)
        with self.assertRaises(ValueError):save_one_zone([],SHAPE2,'Segunda',OTHER)
        self.assertEqual(load_zones(),[a])
    def test_recovery_floor_increases_only(self):
        self.configured();rz.update_rules_floor(15);self.assertEqual(rs.state()['remote_rules_floor'],15)
        with self.assertRaises(ValueError):rz.update_rules_floor(10)

    def test_tail_explicit_assignment_no_commits_or_producer(self):
        import sys
        from types import SimpleNamespace
        from unittest.mock import Mock
        consumer=Mock()
        consumer.list_topics.return_value=SimpleNamespace(topics={'ods.artifact.published':SimpleNamespace(error=None,partitions={0:None})})
        consumer.get_watermark_offsets.return_value=(0,2)
        messages=[]
        for offset in range(2):
            msg=Mock();msg.partition.return_value=0;msg.offset.return_value=offset;msg.error.return_value=None;msg.value.return_value=json.dumps(DESC).encode();messages.append(msg)
        consumer.poll.side_effect=messages
        ctor=Mock(return_value=consumer);producer=Mock()
        topic_partition=lambda topic,part,offset=None:SimpleNamespace(topic=topic,partition=part,offset=offset)
        fake=SimpleNamespace(Consumer=ctor,Producer=producer,TopicPartition=topic_partition)
        with patch.dict(sys.modules,{'confluent_kafka':fake}):
            rows,partial=rz.read_tail('fake','ods.artifact.published',limit=10)
        self.assertEqual(rows,[DESC,DESC]);self.assertFalse(partial)
        config=ctor.call_args.args[0]
        self.assertFalse(config['enable.auto.commit']);self.assertFalse(config['enable.auto.offset.store']);self.assertFalse(config['allow.auto.create.topics'])
        consumer.assign.assert_called_once();consumer.subscribe.assert_not_called();consumer.commit.assert_not_called();consumer.close.assert_called_once();producer.assert_not_called()

    def test_remote_positive_capacity_requires_exact_limit_and_class(self):
        item={**CONTENT['zones'][0],'max_occupancy':3}
        raw=json.dumps({**CONTENT,'zones':[item]}).encode()
        self.import_(raw=raw,sha=hashlib.sha256(raw).hexdigest(),descriptor=None)
        z=save_zone_monitoring(load_zones(),{ID:OTHER})
        self.assertEqual(rs.check_zones()['version'],VERSION)
        with self.assertRaises(ValueError):rs.check_zones([{**z[0],'monitoring':{**OTHER,'person_class':'person'}}])
        with self.assertRaises(ValueError):rs.check_zones([{**z[0],'monitoring':{**OTHER,'max_people':4}}])

    def test_source_mismatch_rejected(self):
        raw=json.dumps({**CONTENT,'source_ids':['OTHER']}).encode()
        with self.assertRaises(ValueError):self.import_(raw=raw,sha=hashlib.sha256(raw).hexdigest(),descriptor=None)
        self.assertEqual(load_zones(),[])
