"""Zero capacity, automatic rules and dashboard publication: isolated, no Kafka."""
import json
import os
import sqlite3
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from services.zones import confirm_zone_config, load_zones, save_zone_monitoring, to_s1_pixels
from services.zone_monitoring import validate_monitoring, apply_monitoring_to_policy, configuration_matches
from services.qualification_rules import (generated_zone_rules, reconcile_zone_rules,
    validate_current_zone_rules, append_zone_rule, build_s2_rules_command)
from services.risk_policy import demo_policy, validate_policy
from services.decision_matrix import evaluate_event
from services.kafka_engine import A3KafkaEngine
from services.event_history import EventHistory

POINTS = [{'x': .1, 'y': .1}, {'x': .8, 'y': .1}, {'x': .8, 'y': .8}, {'x': .1, 'y': .8}]
ZONE = 'a3-teste'
START = '2026-12-02T14:30:00.000Z'
RECORDED = '2026-12-02T14:30:00.250Z'
DASHBOARD = '2026-12-02T14:30:00.900Z'


def config(maximum=None, risk='SAFE', dwell=0, cls='pessoa'):
    return {'risk_level': risk, 'max_people': maximum, 'dwell_seconds': dwell, 'person_class': cls}


def zone(zid=ZONE, maximum=0, risk='SAFE', dwell=0, cls='pessoa'):
    return {'zone_id': zid, 'name': zid, 'type': risk, 'points': POINTS,
            'monitoring': validate_monitoring(config(maximum, risk, dwell, cls))}


def event(**updates):
    p = {'event_id': str(uuid4()), 'event_type': 'ZONE_ENTER', 'zone_id': ZONE,
         'entity_id': 'p1', 'class': 'pessoa', 'status': 'CONFIRMED', 'phase': 'STARTED',
         'confidence': 1.0, 'started_at': START, 'duration_ms': 0, 'source_ids': ['VER6'], 'details': {}}
    p.update(updates)
    return {'message_type': 'event', 'schema': 'ods.s2.event', 'producer': 'S2', 'source_id': 'VER6',
            'session_id': 'test-session', 'published_at': '2026-12-02T14:30:00.150Z', 'payload': p}


class ZoneAutomationTests(unittest.TestCase):
    def test_zero_is_not_unlimited_and_forces_prohibited(self):
        self.assertEqual(validate_monitoring(config(0))['risk_level'], 'PROHIBITED')
        self.assertEqual(validate_monitoring(config(0))['max_people'], 0)
        self.assertIsNone(validate_monitoring(config(None))['max_people'])
        self.assertEqual(validate_monitoring(config(None, 'PROHIBITED'))['max_people'], 0)
        for bad in (False, -1, '0', 1.2):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_monitoring(config(bad))
        with self.assertRaises(ValueError):
            validate_monitoring(config(2, 'PROHIBITED'))

    def test_per_zone_rules_and_s1_artifact_compatible(self):
        zones = [zone(), zone('a3-limitada', 2, dwell=5, cls='person'), zone('a3-livre', None),
                 zone('a3-atencao', None, 'ATTENTION')]
        rules = generated_zone_rules(zones)
        self.assertEqual([(r['zone_id'], r['event_type'], r.get('threshold')) for r in rules],
                         [(ZONE, 'ZONE_ENTER', None), ('a3-limitada', 'OCCUPANCY_ABOVE', 2),
                          ('a3-limitada', 'DWELL_EXCEEDED', 5), ('a3-atencao', 'ZONE_ENTER', None)])
        self.assertEqual(rules[1]['class'], 'person')
        self.assertEqual(build_s2_rules_command(rules, 'rules-a3-1')['payload']['rules'], rules)
        for r in rules:
            self.assertNotIn('risk_level', r)
            self.assertIn('min_duration_ms', r)
            self.assertIn('debounce_ms', r)
        artifact = to_s1_pixels(zones, 'VER6', 1918, 1076)
        z0, z2, free, attention = artifact['zones']
        self.assertNotIn('max_occupancy', z0)  # actual S1 rejects zero; transition is used instead
        self.assertNotIn('monitoring', z0)
        self.assertEqual(z0['classes'], ['pessoa'])
        self.assertEqual(z2['max_occupancy'], 2)
        self.assertEqual(z2['classes'], ['person'])
        self.assertNotIn('max_occupancy', free)
        self.assertNotIn('max_occupancy', attention)

    def test_save_geometry_and_settings_and_stale_update(self):
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {'A3_ZONES_PATH': str(Path(temp)/'zones.json')}):
            shape = {'name': 'Teste', 'type': 'DANGER', 'points': POINTS}
            confirm_zone_config([shape])
            previous = load_zones()
            self.assertNotIn('monitoring', previous[0])
            saved = save_zone_monitoring(previous, {ZONE: config(0)})
            self.assertEqual(load_zones(), saved)
            self.assertEqual(len(generated_zone_rules(load_zones())), 1)
            confirm_zone_config([shape])
            self.assertEqual(load_zones(), saved)
            with self.assertRaises(ValueError):
                save_zone_monitoring(previous, {ZONE: config(1)})
            confirm_zone_config([])
            self.assertEqual(load_zones(), [])
            self.assertEqual(generated_zone_rules(load_zones()), [])

    def test_reconcile_preserves_manual_rules_and_removes_obsolete_generated(self):
        zones = [zone(), zone('a3-other', 2)]
        manual = append_zone_rule({'rules': []}, 'external-zone', 'ZONE_EXIT')['rules'][0]
        data, warnings = reconcile_zone_rules({'rules': [manual]}, zones)
        self.assertEqual(data['rules'][0], manual)
        self.assertTrue(warnings)  # stale external zone is disclosed, not deleted
        self.assertEqual(len(data['rules']), 3)
        self.assertEqual(reconcile_zone_rules(data, zones)[0], data)
        changed, _ = reconcile_zone_rules(data, [zone('a3-other', 3)])
        self.assertEqual(len(changed['rules']), 2)
        self.assertEqual(changed['rules'][1]['threshold'], 3)
        self.assertEqual(changed['rules'][0], manual)
        with self.assertRaises(ValueError):
            validate_current_zone_rules(data, [zone('a3-other', 3)])

    def test_legacy_opposite_rule_removed_only_for_zero_zone(self):
        legacy = append_zone_rule({'rules': []}, ZONE, 'OCCUPANCY_BELOW')['rules'][0]
        other = append_zone_rule({'rules': []}, 'a3-other', 'OCCUPANCY_BELOW')['rules'][0]
        data, warnings = reconcile_zone_rules({'rules': [legacy, other]}, [zone(), zone('a3-other', 3)])
        self.assertNotIn(legacy, data['rules'])
        self.assertIn(other, data['rules'])
        self.assertTrue(any('legada' in w for w in warnings))
        self.assertEqual(len([r for r in data['rules'] if r['zone_id'] == ZONE]), 1)

    def test_manual_equivalent_is_reused_without_duplicate(self):
        manual = append_zone_rule({'rules': []}, ZONE, 'ZONE_ENTER')['rules'][0]
        manual['min_confidence'] = .4
        data, _ = reconcile_zone_rules({'rules': [manual]}, [zone()])
        self.assertEqual(data['rules'], [manual])
        self.assertEqual(validate_current_zone_rules(data, [zone()]), data)

    def test_positive_cap_updates_and_missing_generated_rule_blocked(self):
        auto, _ = reconcile_zone_rules({'rules': []}, [zone(maximum=1)])
        auto['rules'][0]['threshold'] = 99
        with self.assertRaises(ValueError):
            validate_current_zone_rules(auto, [zone(maximum=1)])
        stale = deepcopy(zone()); stale.pop('monitoring')
        manual = append_zone_rule({'rules': []}, ZONE, 'ZONE_ENTER')
        with self.assertRaises(ValueError):
            validate_current_zone_rules(manual, [stale])

    def test_advanced_threshold_zero_only_for_occupancy_above(self):
        rule = append_zone_rule({'rules': []}, ZONE, 'OCCUPANCY_ABOVE', 0)['rules'][0]
        self.assertEqual(rule['threshold'], 0)
        for kind in ('DWELL_EXCEEDED', 'OCCUPANCY_BELOW'):
            with self.assertRaises(ValueError):
                append_zone_rule({'rules': []}, ZONE, kind, 0)


class DecisionAndDashboardTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/'events.sqlite3'
        self.policy = demo_policy()
        self.policy['zones'][ZONE] = apply_monitoring_to_policy({'risk_level': 'SAFE', 'alert_on_empty': True}, config(0))
        self.policy = validate_policy(self.policy)

    def engine(self):
        return A3KafkaEngine(brokers='', publish_alerts=False, history_path=self.path, policy_provider=lambda: self.policy)

    def test_zero_means_entry_violation_even_if_matrix_has_grade_zero(self):
        self.assertNotIn('alert_on_empty', self.policy['zones'][ZONE])
        self.assertTrue(configuration_matches(self.policy['zones'][ZONE], validate_monitoring(config(0))))
        for r in self.policy['rules']:
            if r['risk_level'] == 'PROHIBITED' and r['event_type'] == 'ZONE_ENTER':
                r.update(grade=0, action='MONITOR')
        self.assertEqual(evaluate_event(event()['payload'], policy=self.policy).grade, 3)
        for changes in ({'status':'UNCERTAIN'}, {'phase':'ENDED'}, {'event_type':'ZONE_EXIT'},
                        {'event_type':'OCCUPANCY_BELOW', 'details':{'count':0}}):
            self.assertEqual(evaluate_event(event(**changes)['payload'], policy=self.policy).grade, 0)
        self.assertEqual(evaluate_event(event(event_type='OCCUPANCY_ABOVE',details={'count':1})['payload'], policy=self.policy).grade, 3)
        self.assertEqual(evaluate_event(event(event_type='OCCUPANCY_ABOVE',details={'count':0})['payload'], policy=self.policy).grade, 0)
        self.assertEqual(evaluate_event(event(**{'class':'vehicle'})['payload'], policy=self.policy).grade, 0)

    def test_positive_cap_violation_safe_zone(self):
        self.policy['zones'][ZONE] = apply_monitoring_to_policy({}, config(2))
        msg = event(event_type='OCCUPANCY_ABOVE', details={'count':3})
        d = evaluate_event(msg['payload'], policy=self.policy)
        self.assertEqual((d.grade,d.action),(2,'ALERT'))
        self.assertEqual(evaluate_event(event(event_type='OCCUPANCY_ABOVE',details={'count':2})['payload'],policy=self.policy).grade, 0)

    def test_explicit_zero_overrides_schedule(self):
        self.policy['zones'][ZONE]['schedule'] = [{'weekdays':list(range(7)), 'start':'00:00','end':'00:00','risk_level':'SAFE'}]
        decision = evaluate_event(event()['payload'],policy=validate_policy(self.policy))
        self.assertEqual((decision.risk_level,decision.grade),('PROHIBITED',3))

    def test_registration_and_dashboard_publication_are_distinct_and_persistent(self):
        engine = self.engine(); msg = event(); eid = msg['payload']['event_id']
        with patch('services.event_history._utc_now', return_value=RECORDED):
            engine.process_message(msg)
        first = engine.snapshot_violations().iloc[0]
        self.assertEqual(first['Latência (ms)'],250)
        self.assertTrue(__import__('pandas').isna(first['Latência Dashboard (ms)']))
        self.assertIsNone(engine.history.get(eid)['first_dashboard_at'])
        with patch('services.event_history._utc_now', return_value=DASHBOARD):
            row = engine.snapshot_violations(for_dashboard=True).iloc[0]
        self.assertEqual(row['Latência Dashboard (ms)'],900)
        self.assertEqual(row['Latência (ms)'],250)
        with patch('services.event_history._utc_now', return_value='2026-12-02T14:31:00Z'):
            engine.process_message({**msg,'payload':{**msg['payload'],'phase':'ENDED','duration_ms':1000}})
            row2 = self.engine().snapshot_violations(for_dashboard=True).iloc[0]
        self.assertEqual(row2['Latência Dashboard (ms)'],900)
        self.assertEqual(self.engine().history.get(eid)['first_dashboard_at'],DASHBOARD)

    def test_pre_upgrade_row_does_not_acquire_fake_dashboard_timestamp(self):
        e = self.engine(); msg = event(); eid = msg['payload']['event_id']
        with patch('services.event_history._utc_now', return_value=RECORDED):
            e.process_message(msg)
        # Reproduce a DB created by the preceding ZIP, before dashboard tracking columns existed.
        with sqlite3.connect(self.path) as db:
            db.execute('ALTER TABLE a3_events DROP COLUMN first_dashboard_at')
            db.execute('ALTER TABLE a3_events DROP COLUMN dashboard_tracking')
        restarted = self.engine()
        with patch('services.event_history._utc_now',return_value=DASHBOARD):
            row = restarted.snapshot_violations(for_dashboard=True).iloc[0]
        self.assertEqual(row['Latência (ms)'],250)
        self.assertTrue(__import__('pandas').isna(row['Latência Dashboard (ms)']))
        self.assertIsNone(restarted.history.get(eid)['first_dashboard_at'])

    def test_invalid_clock_and_uncertain_event_not_fake_published(self):
        e = self.engine(); msg = event()
        with patch('services.event_history._utc_now',return_value=RECORDED):
            e.process_message(msg)
            uncertain=event(status='UNCERTAIN'); e.process_message(uncertain)
        with patch('services.event_history._utc_now',return_value='2026-12-02T14:30:00.100Z'):
            row=e.snapshot_violations(for_dashboard=True).iloc[0]
        self.assertTrue(__import__('pandas').isna(row['Latência Dashboard (ms)']))
        self.assertIsNone(e.history.get(uncertain['payload']['event_id'])['first_dashboard_at'])


if __name__ == '__main__':
    unittest.main()
