"""Local real-only configuration and runtime packaging regressions; no broker."""
import ast
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from services.alert_delivery import default_delivery_policy
from services.risk_policy import demo_policy
from services.live_configuration import (
    empty_risk_draft, empty_delivery_draft, load_live_risk_policy,
    load_live_delivery_policy, kafka_offset_reset,
)

APP = Path(__file__).resolve().parents[1]


class CleanHomologationTests(unittest.TestCase):
    def test_blank_editors_contain_no_zones_rules_or_recipients(self):
        self.assertEqual(empty_risk_draft()['zones'], {})
        self.assertEqual(empty_risk_draft()['rules'], [])
        self.assertEqual(empty_risk_draft()['version'], '')
        for route in empty_delivery_draft()['routes']:
            self.assertEqual(route['recipients'], [])
            self.assertEqual(route['channels'], [])

    def test_missing_policies_are_not_replaced_by_defaults(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json'),
            'A3_ALERT_DELIVERY_PATH': str(Path(tmp) / 'delivery.json'),
        }, clear=True):
            with self.assertRaisesRegex(ValueError, 'política de risco operacional'):
                load_live_risk_policy()
            with self.assertRaisesRegex(ValueError, 'destinatários e canais'):
                load_live_delivery_policy()

    def test_demo_policy_versions_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json'),
            'A3_ALERT_DELIVERY_PATH': str(Path(tmp) / 'delivery.json'),
        }, clear=True):
            Path(os.environ['A3_RISK_POLICY_PATH']).write_text(json.dumps(demo_policy()), encoding='utf-8')
            Path(os.environ['A3_ALERT_DELIVERY_PATH']).write_text(json.dumps(default_delivery_policy()), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'demonstrativa'):
                load_live_risk_policy()
            with self.assertRaisesRegex(ValueError, 'demonstrativa'):
                load_live_delivery_policy()

    def test_saved_valid_policies_are_loaded(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json'),
            'A3_ALERT_DELIVERY_PATH': str(Path(tmp) / 'delivery.json'),
        }, clear=True):
            # Data deliberately created in a test-only temporary directory.
            risk = {**demo_policy(), 'version': 'test-risk-1'}
            delivery = {**default_delivery_policy(), 'version': 'test-delivery-1'}
            Path(os.environ['A3_RISK_POLICY_PATH']).write_text(json.dumps(risk), encoding='utf-8')
            Path(os.environ['A3_ALERT_DELIVERY_PATH']).write_text(json.dumps(delivery), encoding='utf-8')
            self.assertEqual(load_live_risk_policy(), risk)
            self.assertEqual(load_live_delivery_policy(), delivery)

    def test_runtime_navigation_has_no_simulator_imports_or_fixture_access(self):
        files = [APP / 'main.py', *[p for p in (APP / 'pages').glob('*.py') if p.name != 'simulator.py']]
        for path in files:
            source = path.read_text(encoding='utf-8')
            tree = ast.parse(source)
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom):
                    self.assertFalse((node.module or '').startswith(('tests.', 'services.mock_validation', 'services.integrated_simulator', 'pages.simulator')))
            self.assertNotIn('get_mock_', source)
            self.assertNotIn('a3_demo_video.mp4', source)
        main = (APP / 'main.py').read_text(encoding='utf-8')
        self.assertIn('policy_provider=load_live_risk_policy', main)
        self.assertIn('delivery_policy_provider=load_live_delivery_policy', main)

    def test_offset_reset_is_latest_by_default_and_validated(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(kafka_offset_reset(), 'latest')
        with patch.dict(os.environ, {'A3_KAFKA_AUTO_OFFSET_RESET': 'earliest'}, clear=True):
            self.assertEqual(kafka_offset_reset(), 'earliest')
        with patch.dict(os.environ, {'A3_KAFKA_AUTO_OFFSET_RESET': 'invalid'}, clear=True):
            with self.assertRaisesRegex(ValueError, 'A3_KAFKA_AUTO_OFFSET_RESET'):
                kafka_offset_reset()

    def test_image_build_does_not_copy_local_data_or_tests(self):
        docker = (APP / 'Dockerfile').read_text(encoding='utf-8')
        ignore = (APP / '.dockerignore').read_text(encoding='utf-8').splitlines()
        self.assertNotIn('COPY . .', docker)
        for name in ('tests', 'data', 'data_homologacao', '.env', 'pages/simulator.py', 'services/mock_validation.py'):
            self.assertIn(name, ignore)


if __name__ == '__main__':
    unittest.main()
