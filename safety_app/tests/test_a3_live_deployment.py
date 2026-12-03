"""Tests for real-only deployment boundaries; no network or external service."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from services.clips import s4_media_url
from services.operational_readiness import operational_readiness

class LiveDeploymentTests(unittest.TestCase):
    def test_s4_media_url_uses_documented_http_route(self):
        clip = {'clip_id': 'clip/with space'}
        self.assertEqual(s4_media_url(clip, 'http://s4.example:18084'),
            'http://s4.example:18084/api/v1/clips/clip%2Fwith%20space/media')

    def test_s4_media_url_requires_configured_base(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, 'A3_S4_HTTP_BASE_URL'):
                s4_media_url({'clip_id': 'clip-1'})

    def test_readiness_blocks_missing_production_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {
                'A3_KAFKA_BOOTSTRAP_SERVERS': '',
                'A3_S4_HTTP_BASE_URL': '',
                'A3_S1_REGISTRY_DIR': str(Path(directory) / 'missing'),
                'A3_RISK_POLICY_PATH': str(Path(directory) / 'missing-policy.json'),
                'A3_ZONES_PATH': str(Path(directory) / 'missing-zones.json'),
            }, clear=True):
                errors = operational_readiness()
        self.assertGreaterEqual(len(errors), 4)
        self.assertTrue(any('Kafka' in error for error in errors))
        self.assertTrue(any('política A3' in error for error in errors))

if __name__ == '__main__':
    unittest.main()
