"""Offline latency, SQLite migration, replay, and first confirmed violation tests."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from services.decision_matrix import evaluate_event
from services.event_history import EventHistory
from services.kafka_engine import A3KafkaEngine
from services.registration_latency import measure_registration_latency
from services.risk_policy import demo_policy

START = '2026-12-02T14:30:00.123Z'
REGISTERED = '2026-12-02T14:30:00.923Z'
ZONE = 'a3-zona-restrita-1'


def envelope(**overrides):
    payload = {'event_id': str(uuid4()), 'event_type': 'ZONE_ENTER', 'rule_id': 'entry',
               'zone_id': ZONE, 'entity_id': 'person1', 'class': 'pessoa',
               'status': 'CONFIRMED', 'phase': 'STARTED', 'confidence': 0.99,
               'started_at': START, 'duration_ms': 0, 'source_ids': ['VER6'], 'details': {}}
    payload.update(overrides)
    return {'schema': 'ods.s2.event', 'message_type': 'event', 'producer': 'S2',
            'source_id': 'VER6', 'session_id': 'session-1',
            'published_at': '2026-12-02T14:30:00.700Z', 'payload': payload}


class RegistrationLatencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'history.sqlite3'
        self.policy = demo_policy()

    def engine(self):
        return A3KafkaEngine(brokers='', publish_alerts=False, history_path=self.path,
                             policy_provider=lambda: self.policy)

    def test_measure_milliseconds_and_timezone(self):
        self.assertEqual(measure_registration_latency(START, REGISTERED), (800, 'Medido'))
        self.assertEqual(measure_registration_latency('2026-12-02T11:30:00.123-03:00', REGISTERED)[0], 800)
        self.assertEqual(measure_registration_latency(START, START)[0], 0)
        self.assertEqual(measure_registration_latency('2026-12-02T14:30:00.123499Z', REGISTERED)[0], 800)

    def test_missing_invalid_and_negative_are_not_zero(self):
        for start, end in [(None, REGISTERED), (START, None), ('invalid', REGISTERED),
                           ('2026-12-02T14:30:00.123', REGISTERED), (REGISTERED, START)]:
            self.assertIsNone(measure_registration_latency(start, end)[0])
        self.assertIn('Relógios', measure_registration_latency(REGISTERED, START)[1])

    def test_first_registration_persists_and_dashboard_uses_it(self):
        e = self.engine()
        msg = envelope()
        event_id = msg['payload']['event_id']
        with patch('services.event_history._utc_now', return_value=REGISTERED):
            self.assertEqual(e.process_message(msg).grade, 3)
        with patch('services.event_history._utc_now', return_value='2026-12-02T14:31:00Z'):
            e.process_message(msg)  # replay
            e.process_message({**msg, 'payload': {**msg['payload'], 'phase': 'UPDATED', 'duration_ms': 3000}})
            e.process_message({**msg, 'payload': {**msg['payload'], 'phase': 'ENDED', 'duration_ms': 4000}})
        restarted = self.engine()
        row = restarted.history.get(event_id)
        self.assertEqual(row['first_violation_at'], REGISTERED)
        self.assertEqual(row['first_violation_risk'], 'PROHIBITED')
        self.assertEqual(row['duration_ms'], 4000)
        df = restarted.snapshot_violations()
        self.assertEqual(len(df), 1)
        self.assertEqual(df.iloc[0]['Latência (ms)'], 800)
        self.assertEqual(df.iloc[0]['Risco'], 'PROHIBITED')
        self.assertEqual(df.iloc[0]['Zona (ID)'], ZONE)
        self.assertEqual(df.iloc[0]['Registro A3 (UTC)'].isoformat(), '2026-12-02T14:30:00.923000+00:00')

    def test_uncertain_start_measures_first_confirmed_violation(self):
        e = self.engine()
        msg = envelope(status='UNCERTAIN')
        with patch('services.event_history._utc_now', return_value='2026-12-02T14:30:00.400Z'):
            self.assertEqual(e.process_message(msg).grade, 0)
        self.assertIsNone(e.history.get(msg['payload']['event_id'])['first_violation_at'])
        updated = {**msg, 'payload': {**msg['payload'], 'phase': 'UPDATED', 'status': 'CONFIRMED', 'duration_ms': 500}}
        with patch('services.event_history._utc_now', return_value=REGISTERED):
            self.assertEqual(e.process_message(updated).grade, 3)
        self.assertEqual(e.snapshot_violations().iloc[0]['Latência (ms)'], 800)

    def test_first_seen_updated_and_ended_no_fake_latency(self):
        e = self.engine()
        for phase in ('UPDATED', 'ENDED'):
            msg = envelope(phase=phase, duration_ms=100)
            e.process_message(msg)
            row = e.history.get(msg['payload']['event_id'])
            self.assertIsNone(row['first_start_recorded_at'])
            self.assertIsNone(row['first_violation_at'])

    def test_existing_history_migrates_without_retroactive_measurement(self):
        msg = envelope()
        p = msg['payload']
        d = evaluate_event(p, policy=self.policy)
        with sqlite3.connect(self.path) as db:
            db.execute('''CREATE TABLE a3_events (event_id TEXT PRIMARY KEY, session_id TEXT, source_id TEXT,
                event_type TEXT, zone_id TEXT, entity_id TEXT, phase TEXT, started_at TEXT, updated_at TEXT,
                duration_ms INTEGER, payload_json TEXT NOT NULL, decision_json TEXT NOT NULL,
                alerted_grade INTEGER NOT NULL DEFAULT 0, attempted_grade INTEGER NOT NULL DEFAULT 0)''')
            db.execute('''INSERT INTO a3_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                       (p['event_id'], 'session-1', 'VER6', p['event_type'], ZONE, p['entity_id'], 'STARTED',
                        START, msg['published_at'], 0, json.dumps(p), json.dumps(d.to_dict()), 1, 2))
        history = EventHistory(self.path)
        self.assertIsNone(history.get(p['event_id'])['first_violation_at'])
        self.assertEqual(history.get(p['event_id'])['attempted_grade'], 2)
        e = self.engine()
        with patch('services.event_history._utc_now', return_value=REGISTERED):
            e.process_message({**msg, 'payload': {**p, 'phase': 'UPDATED', 'duration_ms': 1000}})
        self.assertIsNone(e.history.get(p['event_id'])['first_violation_at'])
        self.assertTrue(e.snapshot_violations()['Latência (ms)'].isna().all())
        self.assertEqual(len(e.history.recent()), 1)

    def test_first_recorded_risk_is_frozen_when_policy_changes(self):
        e = self.engine()
        msg = envelope()
        with patch('services.event_history._utc_now', return_value=REGISTERED):
            e.process_message(msg)
        self.policy['zones'][ZONE]['risk_level'] = 'ATTENTION'
        e.process_message({**msg, 'payload': {**msg['payload'], 'phase': 'UPDATED', 'duration_ms': 1000}})
        self.assertEqual(e.history.get(msg['payload']['event_id'])['first_violation_risk'], 'PROHIBITED')


if __name__ == '__main__':
    unittest.main()
