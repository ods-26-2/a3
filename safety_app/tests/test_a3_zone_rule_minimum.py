"""Zone rule builder and per-zone minimum occupancy; no Kafka required."""
import unittest
from services.qualification_rules import append_zone_rule, build_s2_rules_command
from services.risk_policy import demo_policy, validate_policy
from services.decision_matrix import evaluate_event


ZONE = 'a3-zona-espera'
EVENT = {
    'event_type': 'OCCUPANCY_BELOW', 'zone_id': ZONE, 'class': 'person',
    'status': 'CONFIRMED', 'phase': 'STARTED', 'confidence': 1.0,
    'started_at': '2026-10-16T00:05:00Z', 'details': {'count': 0},
}


class ZoneRuleMinimumTests(unittest.TestCase):
    def test_builder_uses_id_and_preserves_other_rules(self):
        first = append_zone_rule({'rules': []}, ZONE, 'ZONE_ENTER')
        updated = append_zone_rule(first, ZONE, 'OCCUPANCY_BELOW')
        self.assertEqual(len(first['rules']), 1)
        self.assertEqual(updated['rules'][0], first['rules'][0])
        rule = updated['rules'][1]
        self.assertEqual(rule['zone_id'], ZONE)
        self.assertEqual(rule['class'], 'pessoa')
        self.assertEqual(append_zone_rule({'rules': []}, ZONE, 'OCCUPANCY_BELOW', person_class='person')['rules'][0]['class'], 'person')
        self.assertEqual(rule['threshold'], 1)
        self.assertNotIn('name', rule)
        cmd = build_s2_rules_command(updated['rules'], 'rules-a3-1')
        self.assertEqual(cmd['payload']['rules'][1], rule)
        with self.assertRaises(ValueError):
            append_zone_rule(updated, ZONE, 'OCCUPANCY_BELOW')

    def test_invalid_zone_and_threshold(self):
        for zone, kind, threshold in [('Nome da zona', 'ZONE_ENTER', None),
                                      (ZONE, 'OCCUPANCY_BELOW', 0),
                                      (ZONE, 'OCCUPANCY_ABOVE', -1)]:
            with self.subTest(zone=zone, kind=kind):
                with self.assertRaises(ValueError):
                    append_zone_rule({'rules': []}, zone, kind, threshold)

    def test_opt_in_alert_only_in_configured_zone(self):
        policy = demo_policy()
        self.assertEqual(evaluate_event(EVENT, policy=policy).grade, 0)
        policy['zones'][ZONE]['alert_on_empty'] = True
        policy = validate_policy(policy)
        decision = evaluate_event(EVENT, policy=policy)
        self.assertEqual((decision.grade, decision.action), (2, 'ALERT'))
        self.assertEqual(decision.matched_rule, f'a3-empty-{ZONE}')
        self.assertEqual(evaluate_event({**EVENT, 'class': 'pessoa'}, policy=policy).grade, 2)
        self.assertEqual(evaluate_event({**EVENT, 'zone_id': 'a3-zona-acesso'}, policy=policy).grade, 0)
        self.assertEqual(evaluate_event(EVENT, policy=policy, recurrence_count=2).grade, 3)

    def test_missing_zero_unconfirmed_and_other_class(self):
        policy = demo_policy()
        policy['zones'][ZONE]['alert_on_empty'] = True
        for change in ({'details': {}}, {'details': {'count': 1}},
                       {'details': {'count': False}}, {'details': {'count': '0'}},
                       {'status': 'UNCERTAIN'}, {'phase': 'ENDED'}, {'class': 'vehicle'},
                       {'class': None}, {'event_type': 'ZONE_EXIT'}):
            with self.subTest(change=change):
                self.assertNotEqual(evaluate_event({**EVENT, **change}, policy=policy).action, 'ALERT')
        policy['min_decision_confidence'] = 0.95
        self.assertEqual(evaluate_event({**EVENT, 'confidence': 0.8}, policy=policy).action, 'REVIEW')

    def test_boolean_policy_validation(self):
        policy = demo_policy()
        policy['zones'][ZONE]['alert_on_empty'] = 'true'
        with self.assertRaises(ValueError):
            validate_policy(policy)


if __name__ == '__main__':
    unittest.main()
