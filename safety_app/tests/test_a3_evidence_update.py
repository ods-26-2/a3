"""Offline regression checks; no live Kafka, Docker, or capture commands."""
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
from services import s4_evidence as e


class EvidenceTests(unittest.TestCase):
	def setUp(self):
		self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
		self.root = Path(self.tmp.name)
		self.history = self.root/'event_history.sqlite3'
		self.catalog = self.root/'catalog.sqlite3'
		self.env = patch.dict(os.environ, {'A3_EVENT_HISTORY_PATH':str(self.history),
			'A3_CLIP_CATALOG_PATH':str(self.catalog), 'A3_SOURCE_ID':'VER6',
			'A3_KAFKA_BOOTSTRAP_SERVERS':'offline:9092','A3_S4_HTTP_BASE_URL':'http://offline:18084',
			'A3_LOG_DIR':str(self.root/'logs'), 'A3_P6_RECORDING_ID':'rec-ver6-01'}, clear=False)
		self.env.start(); self.addCleanup(self.env.stop)
		self.eid, self.other, self.legacy, self.cid = (str(uuid4()) for _ in range(4))
		self.now = datetime.now(timezone.utc)
		self.session = str(uuid4())
		with sqlite3.connect(self.history) as db:
			db.execute('CREATE TABLE a3_events(event_id TEXT PRIMARY KEY, source_id TEXT, session_id TEXT, started_at TEXT, payload_json TEXT)')
			for eid, source, sources in [(self.eid,'VER6',['VER6']), (self.other,'cam-epi',['VER6']), (self.legacy,None,['VER6'])]:
				db.execute('INSERT INTO a3_events VALUES(?,?,?,?,?)',(eid,source,self.session,e.iso(self.now),json.dumps({'source_ids':sources})))
		self.clip = {'event_id':self.eid,'clip_id':self.cid,'start_at':e.iso(self.now-timedelta(seconds=5)),
			'end_at':e.iso(self.now+timedelta(seconds=5)), 'expires_at':e.iso(self.now+timedelta(days=1)),
			'hash_sha256':'a'*64,'media_type':'CLIP'}
		self.http = {'event_id':self.eid,'clip_id':self.cid,'start_time':self.clip['start_at'],
			'end_time':self.clip['end_at'],'sha256_hash':'a'*64,'media_type':'CLIP'}
		self.replay = {'schema':e.P6_STATE,'message_type':'event','producer':'P6','source_id':'VER6',
			'session_id':str(uuid4()),'published_at':e.iso(self.now),'payload':{'recording_id':'rec-ver6-01','state':'PLAYING','position_ms':12000}}

	def test_source_guard(self):
		self.assertEqual(set(e.owned_events([self.eid,self.other,self.legacy])),{self.eid,self.legacy})
		with patch.object(e,'request_reply') as rpc:
			with self.assertRaises(ValueError):e.lookup(self.other)
			rpc.assert_not_called()

	def test_empty_and_failed_refresh_preserve_archive(self):
		e.archive_append(self.eid,[self.clip])
		with patch.object(e,'request_reply',return_value={'status':'OK','clips':[]}):self.assertEqual(e.lookup(self.eid),[])
		with patch.object(e,'request_reply',side_effect=TimeoutError('offline')):
			with self.assertRaises(TimeoutError):e.lookup(self.eid)
		self.assertEqual(e.archive_for_event(self.eid),[self.clip])

	def test_fresh_query_always_executes_and_rejects_wrong_event(self):
		e.archive_append(self.eid,[self.clip])
		with patch.object(e,'request_reply',return_value={'status':'OK','clips':[self.clip]}) as rpc:
			self.assertEqual(e.lookup(self.eid),[self.clip]);self.assertEqual(e.lookup(self.eid),[self.clip])
			self.assertEqual(rpc.call_count,2)
		with patch.object(e,'request_reply',return_value={'status':'OK','clips':[{**self.clip,'event_id':self.other}]}):
			with self.assertRaises(ValueError):e.lookup(self.eid)

	def test_http_match(self):
		e.check_http_match(self.clip,self.eid,self.http)
		for field,value in [('event_id',self.other),('sha256_hash','b'*64),('clip_id',str(uuid4())),('start_time',self.clip['end_at'])]:
			with self.assertRaises(ValueError):e.check_http_match(self.clip,self.eid,{**self.http,field:value})

	def test_replay_rejects_other_source_recording_or_stale(self):
		self.assertEqual(e.validate_replay_state(e.require_event(self.eid),self.replay,self.now)['recording_id'],'rec-ver6-01')
		for invalid in [{**self.replay,'source_id':'cam-epi'}, {**self.replay,'payload':{**self.replay['payload'],'recording_id':'rec-epi-01'}},
			{**self.replay,'published_at':e.iso(self.now-timedelta(seconds=30))}, {**self.replay,'payload':{**self.replay['payload'],'state':'STOPPED'}}]:
			with self.assertRaises(RuntimeError):e.validate_replay_state(e.require_event(self.eid),invalid,self.now)

	def test_capture_requires_recent_timestamp_and_explicit_mapping(self):
		event=e.require_event(self.eid); old={**event,'started_at':e.iso(self.now-timedelta(days=1))}
		with self.assertRaises(ValueError):e.build_capture(old)
		cmd=e.build_capture(old,e.iso(self.now));self.assertEqual(cmd['payload']['source_id'],'VER6')
		self.assertNotIn('session_id',cmd['payload']);self.assertEqual(cmd['payload']['event_id'],self.eid)

	def test_capture_waits_for_new_exact_clip_and_never_deletes_old(self):
		e.archive_append(self.eid,[self.clip]); new={**self.clip,'clip_id':str(uuid4())}
		desc={**self.http,'clip_id':new['clip_id']}
		with patch.object(e,'replay_status',return_value={'session_id':self.replay['session_id']}), \
			patch.object(e,'request_reply',side_effect=[{'status':'OK','clip_id':new['clip_id']},{'status':'OK','clips':[new]}]) as rpc, \
			patch.object(e,'descriptor_http',return_value=desc),patch.object(e,'probe_media',return_value=(206,'video/mp4')):
			self.assertEqual(e.capture(self.eid)['clip']['clip_id'],new['clip_id'])
			self.assertEqual(rpc.call_args_list[0].args[0]['payload']['session_id'],self.replay['session_id'])
			self.assertEqual(rpc.call_args_list[1].args[0]['payload'],{'clip_id':new['clip_id']})
		self.assertEqual({x['clip_id'] for x in e.archive_for_event(self.eid)},{self.cid,new['clip_id']})

	def test_no_capture_if_replay_not_verified(self):
		with patch.object(e,'replay_status',side_effect=RuntimeError('wrong replay')),patch.object(e,'request_reply') as rpc:
			with self.assertRaises(RuntimeError):e.capture(self.eid)
			rpc.assert_not_called()

	def test_fixed_v5_id_and_confirmed_wrong_preserved(self):
		eid='26d39efc-49d6-5485-b5b9-b144692bcaa1'
		cid='f85e6d12-85c5-4c3a-8dfe-a80c8dbbb77b'
		with sqlite3.connect(self.history) as db:
			db.execute('INSERT INTO a3_events VALUES(?,?,?,?,?)',(eid,'VER6',self.session,e.iso(self.now),json.dumps({'source_ids':['VER6']})))
		old={**self.clip,'event_id':eid,'clip_id':cid}; new={**old,'clip_id':str(uuid4())}
		e.archive_append(eid,[old,new])
		self.assertEqual(e.build_capture(e.require_event(eid))['payload']['event_id'],eid)
		self.assertEqual(e.current_choices(eid,[old,new]),[new])
		self.assertEqual({c['clip_id'] for c in e.archive_for_event(eid)},{cid,new['clip_id']})

	def test_manual_review_and_capture_audit(self):
		e.archive_append(self.eid,[self.clip]); other={**self.clip,'clip_id':str(uuid4())}
		e.archive_append(self.eid,[other])
		e._audit_capture(str(uuid4()),self.eid,{'recording_id':'rec-ver6-01'},'VERIFIED',self.cid)
		self.assertEqual(e.current_choices(self.eid,[other,self.clip])[0],self.clip)
		e.mark_wrong(self.eid,self.cid)
		self.assertEqual(e.current_choices(self.eid,[other,self.clip]),[other])
		self.assertEqual(len(e.archive_for_event(self.eid)),2)

	def test_bridge_no_height_feedback(self):
		root=Path(__file__).resolve().parents[1]; js=(root/'components/b6_video_player_frontend/bridge.js').read_text()
		self.assertIn('root.getBoundingClientRect().height',js);self.assertIn('if (height === lastHeight) return',js)
		self.assertNotIn('scrollHeight',js);self.assertIn('heightObserver.observe(root)',js)

if __name__=='__main__':unittest.main()
