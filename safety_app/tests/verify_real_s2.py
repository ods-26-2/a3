#!/usr/bin/env python3
"""A3 + actual S2 2.1.0 adapter/store, simulated Kafka transport only.

Usage: python tests/verify_real_s2.py /path/to/S2_6C_COMPATIBILIDADE
Does not open a socket, publish to the broker or change the external S2 files.
"""
import json
import os
import sys
import tempfile
import types
from pathlib import Path
from unittest.mock import Mock, patch

A3 = Path(__file__).resolve().parents[1]
if len(sys.argv) != 2:
    raise SystemExit('Usage: python tests/verify_real_s2.py /path/to/S2_6C_COMPATIBILIDADE')
S2 = Path(sys.argv[1]).resolve()
sys.path[:0] = [str(A3), str(S2), str(S2/'tests')]
from test_s2 import (ZONE, BASE, i2, position, trans, occ, RULE_CMD, RULE_REPLY, EVENT, records, cmd, rule)
from components.S2.config import Settings
from components.S2.kafka_adapter import DurableStore, AdaptadorKafkaS2
from services import rules_sync as rs, qualification_rules as qr
from services.kafka_engine import A3KafkaEngine
from services.risk_policy import default_policy, validate_policy
from services.zones import to_s1_pixels, load_zones, save_zone_monitoring
from services.remote_zones import import_zones, cloud_publication_floor
from services.s1_integration import publish_artifact
import hashlib
from test_a3_zone_automation_and_dashboard import zone


class Message:
    def __init__(self, body): self.body = body
    def error(self): return None
    def value(self): return json.dumps(self.body).encode()


def run(risk, cap, expected, grade, remote=False, cloud=False):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp); queue=[]; sent=[]; delivered=[]; commands=[]
        zones=[zone(ZONE,cap,risk)]
        policy=default_policy(); policy['zones'][ZONE]={'risk_level':risk,'monitoring':zones[0]['monitoring']}; policy=validate_policy(policy)
        env={'A3_RULES_REGISTRY_DIR':str(root/'rules'),'A3_ZONES_MODE':'manual','A3_MANUAL_ZONES_DIR':str(root/'zones'),'A3_SOURCE_ID':'VER6','A3_RULES_MIN_VERSION':'1','S2_STRICT_ZONES':'0','A3_ZONES_PATH':str(root/'zones.json'),'A3_REGISTRY_BASE_URL':'http://localhost:8502'}
        if cloud:
            env.update(A3_ZONES_MODE='http', A3_REGISTRY_BASE_URL='http://10.158.0.3:8502', A3_HTTP_ZONES_DIR=str(root/'zones'))
        with patch.dict(os.environ,env), patch.object(qr,'DRAFT_PATH',root/'draft.json'), patch.object(rs,'load_zones',side_effect=load_zones if remote else lambda: zones), patch.object(rs,'load_live_risk_policy',return_value=policy), patch('services.operational_readiness.operational_readiness',return_value=[]):
            content=to_s1_pixels(zones,'VER6',100,100)
            if cloud:
                history={'descriptors':{'zones-a3-4':{}},'observed':['zones-a3-4'],'rules_floor':8,'notes':[]}
                with patch('services.remote_zones.discover',return_value=history), patch('services.s1_integration._send',return_value=True), patch('services.s1_integration.verify_http_bytes',return_value=b''):
                    minimum, _, _ = cloud_publication_floor('in-memory','zones-a3',5)
                    result=publish_artifact(content,root/'zones',bootstrap_servers='in-memory',base_url=env['A3_REGISTRY_BASE_URL'],min_version=minimum)
                assert result['version']=='zones-a3-5' and result['announced']
                rs.mark_zones(result['version'],content,zones)
                assert rs.check_zones()['mode']=='http'
            elif remote:
                raw=json.dumps(content).encode(); import_zones(raw,'zones-a3-4',hashlib.sha256(raw).hexdigest(),100,100,expected_zones=[],rules_floor=8)
                save_zone_monitoring(load_zones(),{ZONE:zones[0]['monitoring']})
                assert rs.check_zones()['mode']=='remote'
            else:
                (root/'zones').mkdir(); (root/'zones'/'zones-a3-4.json').write_text(json.dumps(content));rs.mark_zones('zones-a3-4',content,zones,manual=True)
            cfg=Settings(); store=DurableStore(root/'s2',cfg); adapter=AdaptadorKafkaS2(cfg)
            class OutProducer:
                def produce(self,topic,key,value,on_delivery):
                    message=json.loads(value); delivered.append(message)
                    if topic==RULE_REPLY: queue.append(Message(message))
                    on_delivery(None,None)
                def flush(self,timeout): return 0
            class Producer:
                def __init__(self,_): pass
                def produce(self,topic,value,on_delivery):
                    assert topic==RULE_CMD; request=json.loads(value); commands.append(request); sent.append('RULES'); on_delivery(None,None)
                    store.ingest([(topic,0,len(commands),value)],arrival=BASE+1000)
                    store.process_ready(at=BASE+2000,force=True); adapter.drain(store,OutProducer())
                def flush(self,timeout): return 0
            class Consumer:
                def __init__(self,_): pass
                def subscribe(self,topics): assert topics==[RULE_REPLY]
                def assignment(self): return [1]
                def poll(self,timeout): return queue.pop(0) if queue else None
                def close(self): pass
            fake=types.SimpleNamespace(Consumer=Consumer,Producer=Producer)
            engine=A3KafkaEngine(brokers='',history_path=root/'a3.sqlite',policy_provider=lambda:policy,event_filter=rs.owns_event)
            engine.is_ready=Mock(return_value=True)
            control=Mock();control.snapshot.return_value={'busy':False};control.start.side_effect=lambda *_:sent.append('START')
            observer=Mock();observer.thread.is_alive.return_value=True
            try:
                with patch.dict(sys.modules,{'confluent_kafka':fake}):
                    assert not store.summary()['rules']
                    info=rs.start_ready('in-memory',engine,control,observer,60,60)
                    assert sent==['RULES','START'],sent
                    assert (not (remote or cloud) or info['version']=='rules-a3-8')
                    assert info['status']=='CONFIRMED' and store.summary()['rules']['A3']['version']==info['version']
                    assert store.summary()['rules']['A3']['ids']==info['rule_ids']
                    # Persisted restart and full replacement with empty state both resynchronize.
                    store.close();store=DurableStore(root/'s2',cfg)
                    second=rs.synchronize('in-memory'); assert second['version']==info['version'];assert second['command_id']!=info['command_id']
                    store.close();store=DurableStore(root/'replacement',cfg);assert not store.summary()['rules']
                    rs.synchronize('in-memory');assert store.summary()['rules']['A3']['ids']==info['rule_ids']
                    # A5 rules must coexist and not become A3 violations.
                    a5=cmd([rule('ZONE_ENTER',rid='a5-test-entry')],version='rules-a5-1',owner='A5',t=999)
                    store.ingest(records([a5]),arrival=BASE+2000);store.process_ready(at=BASE+3000,force=True);adapter.drain(store,OutProducer())
                    assert {'A3','A5'}==set(store.summary()['rules'])
                    inputs=[i2(0,100),position(0,100),trans(100),occ(100,1),i2(1,200),position(1,200),occ(200,4)]
                    store.ingest(records(inputs),arrival=BASE+4000);store.process_ready(at=BASE+6000,force=True);adapter.drain(store,OutProducer())
                    decisions=[];foreign=0
                    for message in delivered:
                        if message['schema']==EVENT:
                            decision=engine.process_message(message)
                            if message['artifact_version']=='rules-a5-1':
                                assert decision is None;foreign+=1
                            elif message['payload']['event_type']==expected and message['payload']['phase']=='STARTED':
                                assert decision and decision.grade==grade and decision.action=='ALERT',decision
                                decisions.append(decision)
                        elif message['schema']=='ods.s2.entity':engine.process_message(message)
                    assert decisions and foreign
                    assert store.summary()['outbox']==0
                    print(f'PASS {risk} ({"cloud HTTP ZONES" if cloud else "imported remote ZONES" if remote else "manual ZONES"}): actual A3 RPC -> actual S2 inbox/state/outbox -> actual A3 ownership filter and decision; event={expected}, grade={grade}; foreign={foreign} excluded; START after ACK; restart and replacement OK')
            finally:store.close()

if __name__=='__main__':
    run('PROHIBITED',0,'ZONE_ENTER',3)
    run('ATTENTION',3,'OCCUPANCY_ABOVE',2)
    run('PROHIBITED',0,'ZONE_ENTER',3,remote=True)
    run('ATTENTION',3,'OCCUPANCY_ABOVE',2,remote=True)
    run('PROHIBITED',0,'ZONE_ENTER',3,cloud=True)
    run('ATTENTION',3,'OCCUPANCY_ABOVE',2,cloud=True)
    print('PASS: 6 code regression scenarios; Kafka/remote HTTP transport mocked, no real deployment or network.')
