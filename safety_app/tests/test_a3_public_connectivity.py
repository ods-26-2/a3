"""Read-only Kafka connectivity tests; all network operations are mocked."""
import unittest
from unittest.mock import patch
from services.connectivity import check_tcp, probe_broker

class ConnectivityTests(unittest.TestCase):
    def test_tcp_accepts_socket_connection(self):
        with patch('services.connectivity.socket.create_connection') as connect:
            connect.return_value.__enter__.return_value = object()
            self.assertTrue(check_tcp('kafka.example', 9092)[0])
            connect.assert_called_once_with(('kafka.example', 9092), timeout=2.0)

    def test_tcp_errors_are_reported(self):
        with patch('services.connectivity.socket.create_connection', side_effect=TimeoutError('timeout')):
            status, message = check_tcp('kafka.example', 9093)
            self.assertFalse(status)
            self.assertIn('timeout', message)

    def test_probe_does_not_request_kafka_on_tcp_failure(self):
        with patch('services.connectivity.check_tcp', return_value=(False, 'closed')):
            with patch('services.connectivity.check_kafka_metadata') as kafka:
                result = probe_broker('kafka.example', 9092)
                self.assertFalse(result.kafka_ok)
                kafka.assert_not_called()

    def test_probe_reports_tcp_and_kafka_independently(self):
        with patch('services.connectivity.check_tcp', return_value=(True, 'connected')):
            with patch('services.connectivity.check_kafka_metadata', return_value=(False, 'not kafka')):
                result = probe_broker('kafka.example', 9093)
                self.assertTrue(result.tcp_ok)
                self.assertFalse(result.kafka_ok)
                self.assertEqual(result.address, 'kafka.example:9093')

    def test_rejects_invalid_port(self):
        with self.assertRaises(ValueError):
            check_tcp('kafka.example', 65536)

if __name__ == '__main__':
    unittest.main()
