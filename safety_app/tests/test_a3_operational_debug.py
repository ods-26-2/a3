"""Offline tests: no real broker, no Jetson commands, local HTTP only."""
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

from services.diagnostics import Observation, preflight, s5_query, TOPICS
from services.simulation_control import SimulationControl
from services.artifact_http import handler
from services.logging_config import redact


class SimulationTests(unittest.TestCase):
    def test_start_stop_commands_no_force(self):
        sent = []
        control = SimulationControl('fake', lambda _: object(), lambda _, cmd: sent.append(cmd))
        control.start(60, 30)
        self.assertTrue(control.snapshot()['renewing'])
        with self.assertRaises(RuntimeError):
            control.start(60, 30)
        control.stop()
        control.worker.join(1)
        self.assertEqual([x['action'] for x in sent], ['START', 'STOP'])
        self.assertTrue(all(x['squad'] == 'VER6' and 'force' not in x for x in sent))
        self.assertFalse(control.snapshot()['renewing'])
        self.assertIn('não confirmado', control.snapshot()['state'])

    def test_renewal_does_not_restart_video(self):
        sender = Mock()
        control = SimulationControl('fake', lambda _: None, sender)
        control.cancel = Mock()
        control.cancel.wait.side_effect = [False, True]
        control.cancel.is_set.return_value = False
        control._renew(60, 90)
        self.assertEqual(sender.call_args.args[1]['action'], 'HEARTBEAT')

    def test_start_failure_does_not_launch_renewal(self):
        control = SimulationControl('fake', lambda _: None, Mock(side_effect=TimeoutError('broker')))
        with self.assertRaises(TimeoutError):
            control.start(60, 30)
        self.assertFalse(control.snapshot()['renewing'])
        self.assertIn('não confirmado', control.snapshot()['state'])

    def test_stop_failure_remains_unknown(self):
        sender = Mock(side_effect=[None, TimeoutError('broker')])
        ended = Mock()
        control = SimulationControl('fake', lambda _: None, sender, on_end=ended)
        control.start(60, 30)
        with self.assertRaises(TimeoutError):
            control.stop()
        control.worker.join(1)
        self.assertFalse(control.snapshot()['renewing'])
        self.assertIn('STOP não confirmado', control.snapshot()['state'])
        ended.assert_called_once()


class ObservationTests(unittest.TestCase):
    def message(self, topic, source=None, session='s1', **payload):
        return {'schema':topic, 'producer':TOPICS[topic], 'source_id':source, 'session_id':session, 'payload':payload}

    def test_isolation_and_correlation(self):
        obs = Observation('VER6')
        self.assertFalse(obs.ingest('ods.i1.detections', self.message('ods.i1.detections', 'VER3')))
        self.assertTrue(obs.ingest('ods.i1.detections', self.message('ods.i1.detections', 'VER6', frame_index=4)))
        self.assertFalse(obs.ingest('ods.i2.tracks', self.message('ods.i2.tracks', 'VER3')))
        self.assertTrue(obs.ingest('ods.s2.event', self.message('ods.s2.event', event_id='e1')))
        self.assertTrue(obs.ingest('ods.s3.alert', self.message('ods.s3.alert', session=None, event_id='e1', recipients=['private'])))
        rows, samples = obs.snapshot()
        self.assertEqual(len(rows), 3)
        self.assertNotIn('private', json.dumps(samples))

    def test_no_unrelated_event_or_bad_envelope(self):
        obs = Observation('VER6')
        self.assertFalse(obs.ingest('ods.s2.event', self.message('ods.s2.event', event_id='unknown')))
        self.assertFalse(obs.ingest('ods.i1.detections', {'schema':'wrong', 'payload':{}}))
        self.assertEqual(obs.snapshot()[0], [])

    def test_s5_read_only_query(self):
        msg = s5_query()
        self.assertEqual((msg['target'], msg['message_type'], msg['schema']), ('S5','query','ods.s5.metrics.query'))
        self.assertLess(msg['payload']['period_start_at'], msg['payload']['period_end_at'])

    def test_missing_topics_skip_rpc(self):
        with patch('services.diagnostics.metadata', return_value=set()), patch('services.diagnostics.request_reply') as rpc, patch('services.diagnostics.get_http', side_effect=OSError('offline')), patch('services.diagnostics.reference_frame', return_value=None):
            rows, topics = preflight('fake')
        rpc.assert_not_called()
        self.assertTrue(any(r['Componente']=='I1' and r['Estado']=='Não confirmado' for r in rows))
        self.assertTrue(all(r['Metadados']=='Não confirmado' for r in topics))


class LogAndHealthTests(unittest.TestCase):
    def test_redact_secrets(self):
        with patch.dict(os.environ, {'A3_KAFKA_SASL_PASSWORD':'secret-value-123'}):
            self.assertNotIn('secret-value-123', redact('failure secret-value-123'))
        self.assertNotIn('mytoken', redact('token=mytoken'))
        self.assertNotIn('user:pass', redact('http://user:pass@host/path'))

    def test_registry_health(self):
        with tempfile.TemporaryDirectory() as tmp:
            server=ThreadingHTTPServer(('127.0.0.1',0),handler(Path(tmp)))
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            try:
                with urlopen(f'http://127.0.0.1:{server.server_port}/healthz') as response:
                    self.assertEqual(json.load(response), {'status':'ok'})
            finally:
                server.shutdown();server.server_close();thread.join()

    def test_docker_script_allowlist(self):
        root=Path(__file__).resolve().parents[1]
        self.assertIn('!scripts/request_i1.py',(root/'.dockerignore').read_text())
        self.assertIn('./logs:/app/logs',(root/'docker-compose.yml').read_text())
