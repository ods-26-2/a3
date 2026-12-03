"""A3 live Kafka configuration tests; no network is used."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from services.clips import query_s4
from services.kafka_config import get_kafka_bootstrap_servers
from services.kafka_engine import A3KafkaEngine

class LiveKafkaConfigurationTests(unittest.TestCase):
    def test_no_implicit_broker(self):
        with patch.dict('os.environ', {}, clear=True):
            self.assertEqual(get_kafka_bootstrap_servers(), '')

    def test_a3_env_override(self):
        with patch.dict('os.environ', {'A3_KAFKA_BOOTSTRAP_SERVERS': ' custom.kafka:29092 '}):
            self.assertEqual(get_kafka_bootstrap_servers(), 'custom.kafka:29092')

    def test_legacy_compose_env_is_supported(self):
        with patch.dict('os.environ', {'KAFKA_BOOTSTRAP_SERVERS': 'kafka:9092'}, clear=True):
            self.assertEqual(get_kafka_bootstrap_servers(), 'kafka:9092')

    def test_engine_does_not_guess_broker(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict('os.environ', {}, clear=True):
                engine = A3KafkaEngine(history_path=str(Path(directory) / 'events.sqlite'),
                    s3_store_path=str(Path(directory) / 's3.sqlite'))
                self.assertEqual(engine.brokers, '')
                self.assertIsNone(engine._thread)

    def test_s4_requires_explicit_broker(self):
        with patch.dict('os.environ', {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, 'A3_KAFKA_BOOTSTRAP_SERVERS'):
                query_s4(event_id='00000000-0000-0000-0000-000000000001')

    def test_s4_uses_explicit_broker(self):
        with patch('services.kafka_rpc.request_reply', return_value={'status': 'OK', 'clips': []}) as rpc:
            self.assertEqual(query_s4(event_id='00000000-0000-0000-0000-000000000001',
                brokers='kafka.example:9092'), [])
            self.assertEqual(rpc.call_args.kwargs['brokers'], 'kafka.example:9092')

if __name__ == '__main__':
    unittest.main()
