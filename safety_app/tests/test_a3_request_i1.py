"""Tests of the standalone I1 command publisher; never connects to Kafka."""
import json
import unittest
from unittest.mock import Mock, patch
from scripts import request_i1


class FakeProducer:
    def __init__(self, error=None, remaining=0):
        self.messages = []
        self.error = error
        self.remaining = remaining
        self.callback = None

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, json.loads(value)))
        self.callback = on_delivery

    def flush(self, _timeout):
        if not self.remaining:
            self.callback(self.error, None)
        return self.remaining


class I1RequestTests(unittest.TestCase):
    def test_start_payload_and_key(self):
        command = request_i1.build_command('START', 60, 'VER6', '/video/VER6.mp4', 100)
        self.assertEqual(command, {'action': 'START', 'squad': 'VER6', 'ttl_seconds': 60,
            'source_id': 'VER6', 'source': '/video/VER6.mp4', 'max_frames': 100})
        producer = FakeProducer()
        request_i1.send_command(producer, command)
        self.assertEqual(producer.messages, [('ods.i1.command', b'VER6', command)])
        self.assertNotIn('force', command)

    def test_stop_and_heartbeat(self):
        self.assertEqual(request_i1.build_command('STOP'), {'action': 'STOP', 'squad': 'VER6'})
        self.assertEqual(request_i1.build_command('HEARTBEAT', 60), {'action': 'HEARTBEAT', 'squad': 'VER6', 'ttl_seconds': 60})

    def test_invalid_command(self):
        for ttl in (0, -1, float('inf'), float('nan'), True):
            with self.assertRaises(ValueError):
                request_i1.build_command('START', ttl)
        with self.assertRaises(ValueError):
            request_i1.build_command('START', source_id=' ')

    def test_delivery_error_and_timeout(self):
        for producer in (FakeProducer(error='error'), FakeProducer(remaining=1)):
            with self.assertRaises(RuntimeError):
                request_i1.send_command(producer, request_i1.build_command('STOP'))

    def test_dry_run_never_constructs_producer(self):
        factory = Mock(side_effect=AssertionError('Unexpected network'))
        self.assertEqual(request_i1.main(['hold', '--dry-run'], factory), 0)
        factory.assert_not_called()

    def test_hold_renews_start_and_stops(self):
        event = Mock()
        event.is_set.return_value = False
        event.wait.side_effect = [False, True]
        producer = FakeProducer()
        with patch.object(request_i1.threading, 'Event', return_value=event):
            result = request_i1.main(['hold', '--broker', 'test:9093'], lambda _: producer)
        self.assertEqual(result, 0)
        self.assertEqual([message[2]['action'] for message in producer.messages], ['START', 'START', 'STOP'])

    def test_hold_heartbeat_option(self):
        event = Mock()
        event.is_set.return_value = False
        event.wait.side_effect = [False, True]
        producer = FakeProducer()
        with patch.object(request_i1.threading, 'Event', return_value=event):
            result = request_i1.main(['hold', '--broker', 'test:9093', '--renew', 'heartbeat'], lambda _: producer)
        self.assertEqual(result, 0)
        self.assertEqual([message[2]['action'] for message in producer.messages], ['START', 'HEARTBEAT', 'STOP'])

    def test_hold_attempts_stop_if_start_fails(self):
        producer = FakeProducer(error='fail')
        result = request_i1.main(['hold', '--broker', 'test:9093'], lambda _: producer)
        self.assertEqual(result, 1)
        self.assertEqual([message[2]['action'] for message in producer.messages], ['START', 'STOP'])


if __name__ == '__main__':
    unittest.main()
