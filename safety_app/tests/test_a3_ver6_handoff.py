"""Offline tests: config precedence, source discovery and exact frame correlation."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock

from scripts.local_env import read_settings, broker_from
from scripts.diagnostico_i2 import Observation, I1, I2
from scripts import request_i1


def message(topic, source='VER6', session='session-a', frame=1, dims=(1280, 720), cls='pessoa', point=(400, 500)):
    p = {'frame_index': frame}
    if topic == I1:
        p.update(image_width=dims[0], image_height=dims[1], detections=[{'class': cls}] if cls else [])
    else:
        p['tracks'] = [{'class': cls, 'point_px': list(point)}] if cls else []
    return {'schema': topic, 'producer': 'I1' if topic == I1 else 'I2', 'source_id': source,
            'session_id': session, 'artifact_version': 'version-test', 'payload': p}


class HandoffTests(unittest.TestCase):
    def test_env_settings_file_and_process_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '.env'
            path.write_text('# comentario\nA3_KAFKA_BOOTSTRAP_SERVERS="test:9093"\nA3_SOURCE_ID=VER6\nIGNORED=ignored\n', encoding='utf-8')
            self.assertEqual(read_settings(path, {}), {'A3_KAFKA_BOOTSTRAP_SERVERS': 'test:9093', 'A3_SOURCE_ID': 'VER6'})
            self.assertEqual(broker_from(read_settings(path, {'A3_KAFKA_BOOTSTRAP_SERVERS': 'override:9092'})), 'override:9092')

    def test_request_uses_env_broker_without_forcing_source_id(self):
        with patch('scripts.request_i1.read_settings', return_value={'A3_KAFKA_BOOTSTRAP_SERVERS': 'example:9093', 'A3_SOURCE_ID': 'cam0'}):
            args = request_i1.parser().parse_args(['start'])
        self.assertEqual(args.broker, 'example:9093')
        self.assertIsNone(args.source_id)
        self.assertNotIn('source_id', request_i1.build_command('START', source_id=args.source_id))
        self.assertEqual(request_i1.parser().parse_args(['start', '--source-id', 'cam0']).source_id, 'cam0')

    def test_i2_before_i1_correlates_same_frame(self):
        obs = Observation()
        obs.ingest(I2, message(I2))
        obs.ingest(I1, message(I1))
        row = obs.report()['sessoes'][0]
        self.assertEqual(row['quadros_correlacionados'], 1)
        self.assertEqual(row['classes_i2'], ['pessoa'])
        self.assertEqual(row['max_point_px'], [400, 500])
        self.assertEqual(row['resolucao_metadados_correlacionados'], [1280, 720])

    def test_same_frame_index_different_source_or_session_not_joined(self):
        obs = Observation()
        obs.ingest(I1, message(I1))
        obs.ingest(I2, message(I2, source='cam0'))
        obs.ingest(I2, message(I2, session='session-b'))
        self.assertTrue(all(r['resolucao_metadados_correlacionados'] is None for r in obs.report()['sessoes']))

    def test_no_i1_no_dimensions_and_no_detection_no_class(self):
        obs = Observation()
        obs.ingest(I2, message(I2, cls=None))
        row = obs.report()['sessoes'][0]
        self.assertEqual(row['classes_i2'], [])
        self.assertEqual(row['max_point_px'], [None, None])
        self.assertIsNone(row['resolucao_metadados_correlacionados'])

    def test_mixed_dimensions_not_suggested(self):
        obs = Observation()
        obs.ingest(I1, message(I1))
        obs.ingest(I2, message(I2))
        obs.ingest(I1, message(I1, frame=2, dims=(1920, 1080)))
        row = obs.report()['sessoes'][0]
        self.assertTrue(row['conflito_dimensoes'])
        self.assertIsNone(row['resolucao_metadados_correlacionados'])

    def test_repeated_frame_with_conflicting_dimensions(self):
        obs = Observation()
        obs.ingest(I1, message(I1))
        obs.ingest(I1, message(I1, dims=(1920, 1080)))
        obs.ingest(I2, message(I2))
        row = obs.report()['sessoes'][0]
        self.assertTrue(row['conflito_dimensoes'])
        self.assertIsNone(row['resolucao_metadados_correlacionados'])

    def test_invalid_payload_not_counted(self):
        obs = Observation()
        obs.ingest(I1, message(I1, dims=(0, 0)))
        obs.ingest(I2, {'schema': I2, 'payload': {}})
        self.assertEqual(obs.report()['mensagens_invalidas'], 2)
        self.assertEqual(obs.report()['sessoes'], [])

    def test_config_version_forwarded(self):
        root = Path(__file__).resolve().parents[1]
        self.assertIn('A3_ZONES_NEXT_VERSION=zones-a3-5', (root / '.env.example').read_text(encoding='utf-8'))
        self.assertIn('A3_ZONES_NEXT_VERSION:', (root / 'docker-compose.yml').read_text(encoding='utf-8'))
        self.assertIn("os.getenv('A3_ZONES_NEXT_VERSION', '')", (root / 'pages/zone_editor.py').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
