"""Network-free regression tests for local ZONES delivery and readiness."""
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from services.zone_delivery import save_manual_zones, zones_delivery_mode
from services.operational_readiness import operational_readiness


ARTIFACT = {
    'coordinates': 'PIXELS', 'source_ids': ['VER6'],
    'zones': [{'zone_id': 'a3-portao', 'name': 'Portao',
        'polygon': [[0, 0], [100, 0], [100, 100]],
        'enter_hysteresis_ms': 100, 'exit_hysteresis_ms': 300, 'classes': ['pessoa']}],
}


class ZoneDeliveryTests(unittest.TestCase):
    def test_default_and_legacy_modes(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(zones_delivery_mode(), 'manual')
        with patch.dict(os.environ, {'A3_S1_REGISTRY_DIR': '/real/registry'}, clear=True):
            self.assertEqual(zones_delivery_mode(), 'shared')
        with patch.dict(os.environ, {'A3_ZONES_MODE': 'manual', 'A3_S1_REGISTRY_DIR': '/stale'}, clear=True):
            self.assertEqual(zones_delivery_mode(), 'manual')
        with patch.dict(os.environ, {'A3_ZONES_MODE': 'unknown'}, clear=True):
            with self.assertRaises(ValueError):
                zones_delivery_mode()

    def test_manual_export_preserves_content_and_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = save_manual_zones(ARTIFACT, 'zones-a3-2', tmp)
            data = Path(first['path']).read_bytes()
            self.assertEqual(json.loads(data), ARTIFACT)
            self.assertEqual(first['content'], data)
            self.assertEqual(first['sha256'], hashlib.sha256(data).hexdigest())
            self.assertEqual(save_manual_zones(ARTIFACT, 'zones-a3-2', tmp), first)
            self.assertEqual(len(list(Path(tmp).iterdir())), 1)  # No descriptor or announcement.
            changed = {**ARTIFACT, 'source_ids': ['other']}
            with self.assertRaisesRegex(ValueError, 'versão já existe'):
                save_manual_zones(changed, 'zones-a3-2', tmp)
            self.assertEqual(Path(first['path']).read_bytes(), data)

    def test_manual_export_rejects_bad_version_and_empty_zones(self):
        with tempfile.TemporaryDirectory() as tmp:
            for version in ('', '../zones-a3-2', 'zones-a3-0', 'zones-other-2'):
                with self.assertRaises(ValueError):
                    save_manual_zones(ARTIFACT, version, tmp)
            with self.assertRaises(ValueError):
                save_manual_zones({**ARTIFACT, 'zones': []}, 'zones-a3-2', tmp)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def _readiness(self, extra_env, policy_zones=True, real_zones=True):
        with tempfile.TemporaryDirectory() as tmp:
            policy = Path(tmp) / 'policy.json'
            policy.write_text('{}', encoding='utf-8')
            config = {'A3_KAFKA_BOOTSTRAP_SERVERS': 'broker.example:9093',
                'A3_S4_HTTP_BASE_URL': 'http://s4.example:18084', 'A3_RISK_POLICY_PATH': str(policy)}
            config.update(extra_env)
            with patch.dict(os.environ, config, clear=True), \
                    patch('services.operational_readiness.load_live_risk_policy', return_value={'zones': {'a3-portao': {'risk_level': 'PROHIBITED'}} if policy_zones else {}}), \
                    patch('services.operational_readiness.load_zones', return_value=[{'zone_id': 'a3-portao'}] if real_zones else []):
                return operational_readiness()

    def test_manual_does_not_require_shared_registry(self):
        self.assertEqual(self._readiness({'A3_ZONES_MODE': 'manual'}), [])
        self.assertEqual(self._readiness({'A3_ZONES_MODE': 'manual', 'A3_S1_REGISTRY_DIR': '/nonexistent'}), [])

    def test_shared_still_requires_registry(self):
        self.assertTrue(any('A3_S1_REGISTRY_DIR' in s for s in self._readiness({'A3_ZONES_MODE': 'shared'})))
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(self._readiness({'A3_ZONES_MODE': 'shared', 'A3_S1_REGISTRY_DIR': tmp}), [])
            self.assertTrue(any('não está montado' in s for s in self._readiness({'A3_ZONES_MODE': 'shared', 'A3_S1_REGISTRY_DIR': str(Path(tmp) / 'missing')})))

    def test_manual_still_requires_real_zones_and_risk_policy(self):
        self.assertTrue(any('nível de risco' in s for s in self._readiness({'A3_ZONES_MODE': 'manual'}, policy_zones=False)))
        self.assertTrue(any('Nenhuma zona real' in s for s in self._readiness({'A3_ZONES_MODE': 'manual'}, real_zones=False)))

    def test_invalid_mode_and_missing_broker_s4(self):
        errors = self._readiness({'A3_ZONES_MODE': 'oops', 'A3_KAFKA_BOOTSTRAP_SERVERS': '', 'A3_S4_HTTP_BASE_URL': ''})
        for token in ('A3_ZONES_MODE', 'A3_KAFKA_BOOTSTRAP_SERVERS', 'A3_S4_HTTP_BASE_URL'):
            self.assertTrue(any(token in error for error in errors), errors)


if __name__ == '__main__':
    unittest.main()
