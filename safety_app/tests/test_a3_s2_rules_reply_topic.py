"""Regression: S2 command replies use ods.s2.rules.reply."""
import unittest
from unittest.mock import patch
from services.qualification_rules import send_s2_rules


RULES = [{'rule_id': 'a3-entry', 'event_type': 'ZONE_ENTER', 'class': 'pessoa',
          'zone_id': 'a3-portao', 'min_confidence': 0.7, 'uncertain_below': 0.85, 'min_duration_ms': 0, 'debounce_ms': 0}]


class S2ReplyTopicTests(unittest.TestCase):
    @patch('services.qualification_rules.request_reply', return_value={'status': 'OK', 'applied_rule_ids': ['a3-entry']})
    def test_uses_official_topic(self, rpc):
        response = send_s2_rules(RULES, 'rules-a3-2', 'broker.example:9093')
        rpc.assert_called_once_with(response['command'], 'ods.s2.rules.command',
            reply_topic='ods.s2.rules.reply', brokers='broker.example:9093', timeout=10)
        self.assertEqual(response['reply']['applied_rule_ids'], ['a3-entry'])

    @patch('services.qualification_rules.request_reply', return_value={'status': 'ERROR'})
    def test_rejected_command_not_success(self, _rpc):
        with self.assertRaises(RuntimeError):
            send_s2_rules(RULES, 'rules-a3-2', 'broker.example:9093')
