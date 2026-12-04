"""UUID v4 egress and durable request identity; no network or live databases."""
import json
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from uuid import UUID, NAMESPACE_URL, uuid4, uuid5
from unittest.mock import Mock

from services.decision_matrix import evaluate_event
from services.kafka_engine import A3KafkaEngine, build_s3_alert_command
from services.risk_policy import demo_policy
from services.s3_alerts import S3AlertStore, valid_uuid_v4, build_alert_action_command
from tests.test_a3_s3_operational import EVENT, s2_event

# Exact format of S3 main d56496a, src/s3/envelope.py:20-23.
S3_UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}', re.I)


class UUID4ContractTests(unittest.TestCase):
	def setUp(self):
		self.tmp = tempfile.TemporaryDirectory()
		self.addCleanup(self.tmp.cleanup)
		self.root = Path(self.tmp.name)
		self.event = {**EVENT, 'event_id': str(uuid4())}
		self.decision = evaluate_event(self.event, policy=demo_policy())
		self.legacy = str(uuid5(NAMESPACE_URL, 'legacy-test-only'))

	def test_matches_strict_s3_uuid_format(self):
		for candidate in [self.event['event_id'], self.event['event_id'].upper(), self.legacy,
			UUID(self.event['event_id']).hex, '{'+self.event['event_id']+'}', None, 42,
			'12345678-1234-4123-0123-123456789abc']:
			self.assertEqual(valid_uuid_v4(candidate), isinstance(candidate, str) and bool(S3_UUID.fullmatch(candidate)))
		command = build_s3_alert_command(self.event, self.decision)
		self.assertIsNotNone(S3_UUID.fullmatch(command['message_id']))
		self.assertEqual(command['payload']['event_id'], self.event['event_id'])
		with self.assertRaisesRegex(ValueError, 'UUID v4'):
			build_alert_action_command(self.legacy, 'ACKNOWLEDGE', 'user:test')

	def test_legacy_event_is_preserved_but_not_sent(self):
		sender = Mock()
		engine = A3KafkaEngine(brokers='', publish_alerts=True, history_path=self.root/'events.sqlite',
			policy_provider=demo_policy, alert_sender=sender)
		event = {**self.event, 'event_id': self.legacy}
		with self.assertRaisesRegex(ValueError, 'UUID v4'):
			build_s3_alert_command(event, self.decision)
		decision = engine.process_message(s2_event(event))
		self.assertEqual(decision.grade, self.decision.grade)
		self.assertEqual(engine.history.get(self.legacy)['attempted_grade'], 0)
		self.assertEqual(engine.s3_store.list_requests(), [])
		sender.assert_not_called()
		engine.stop()

	def test_store_rejects_invalid_new_ids(self):
		store = S3AlertStore(self.root/'requests.sqlite')
		command = build_s3_alert_command(self.event, self.decision)
		for bad in [{**command, 'message_id': self.legacy},
			{**command, 'payload': {**command['payload'], 'event_id': self.legacy}}]:
			with self.assertRaisesRegex(ValueError, 'UUID v4'):
				store.record_attempt(bad, self.decision.grade)
		self.assertEqual(store.list_requests(), [])

	def test_durable_dedup_keeps_original_command_after_reopen(self):
		path = self.root/'requests.sqlite'
		store = S3AlertStore(path)
		first = build_s3_alert_command(self.event, self.decision)
		second = build_s3_alert_command(self.event, self.decision)
		self.assertNotEqual(first['message_id'], second['message_id'])
		self.assertTrue(store.record_attempt(first, self.decision.grade))
		store.record_reply(first['message_id'], error=TimeoutError('unconfirmed'))
		store = S3AlertStore(path)
		self.assertFalse(store.record_attempt(second, self.decision.grade))
		with sqlite3.connect(path) as db:
			row = db.execute('SELECT message_id, command_json, status FROM a3_s3_requests').fetchone()
		self.assertEqual(row, (first['message_id'], json.dumps(first, ensure_ascii=False), 'UNKNOWN'))

	def test_existing_v5_rows_are_not_rewritten(self):
		path = self.root/'legacy.sqlite'
		store = S3AlertStore(path)
		command = build_s3_alert_command(self.event, self.decision)
		command['message_id'] = self.legacy
		with sqlite3.connect(path) as db:
			db.execute('INSERT INTO a3_s3_requests(message_id,event_id,grade,status,command_json,updated_at) VALUES (?,?,?,?,?,?)',
				(self.legacy, self.event['event_id'], self.decision.grade, 'UNKNOWN', json.dumps(command), command['published_at']))
			before = db.execute('SELECT * FROM a3_s3_requests').fetchall()
		store = S3AlertStore(path)
		new = build_s3_alert_command(self.event, self.decision)
		self.assertFalse(store.record_attempt(new, self.decision.grade))
		with sqlite3.connect(path) as db:
			self.assertEqual(db.execute('SELECT * FROM a3_s3_requests').fetchall(), before)


if __name__ == '__main__':
	unittest.main()
