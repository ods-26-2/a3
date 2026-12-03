"""Offline HTTP/S1 contract checks. No shared Kafka or Jetson traffic."""
import hashlib
import json
import os
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen
from urllib.error import HTTPError
from unittest.mock import patch, MagicMock
from services.artifact_http import handler
from services.registry_contract import MAX_BYTES, verify_http_bytes, is_local_url
from services.s1_integration import publish_artifact, send_announcement, register_artifact, registered_versions
from scripts.cloud_registry import gce_private_ip
from test_a3_zone_delivery_modes import ARTIFACT


class HTTPRegistryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), handler(self.root))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.thread.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.base = f'http://127.0.0.1:{self.server.server_port}'

    def test_download_and_announcement(self):
        with patch('services.s1_integration._send') as send:
            result = publish_artifact(ARTIFACT, self.root, base_url=self.base, min_version=3)
            self.assertFalse(result['announced'])
            send.assert_not_called()
            descriptor = result['message']['payload']
            self.assertEqual(result['version'], 'zones-a3-3')
            data = verify_http_bytes(descriptor['uri'], descriptor['hash_sha256'])
            self.assertEqual(json.loads(data), ARTIFACT)
            # Production disallows localhost publication. In this one isolated
            # test substitute the network classification, not the HTTP GET.
            with patch('services.s1_integration.is_local_url', return_value=False):
                with patch.dict(os.environ, {'A3_REGISTRY_BASE_URL': self.base}):
                    msg = send_announcement(self.root, result['version'], 'fake-broker')
            self.assertEqual(send.call_args.args[0]['payload'], descriptor)
            self.assertNotEqual(msg['message_id'], result['message']['message_id'])
            self.assertEqual(registered_versions(self.root)[0]['status'], 'broker_ack')
        for path in ('zones-a3-3.announcement.json', 'zones-a3-3.delivery.json', '../.a3-registry.lock'):
            with self.assertRaises(HTTPError):
                urlopen(self.base + '/zones/' + path)
        Path(result['path']).write_text('{}')
        with self.assertRaises(HTTPError):
            urlopen(descriptor['uri'])

    def test_local_uri_never_announced(self):
        result = register_artifact(ARTIFACT, self.root, base_url=self.base, min_version=3)
        with patch('services.s1_integration._send') as send:
            with self.assertRaisesRegex(ValueError, 'Registro local'):
                send_announcement(self.root, result['version'], 'fake-broker')
            send.assert_not_called()
        self.assertEqual(registered_versions(self.root)[0]['status'], 'failed')

    def test_http_error_blocks_kafka_and_same_version_can_retry(self):
        with patch('services.s1_integration.is_local_url', return_value=False), \
                patch.dict(os.environ, {'A3_REGISTRY_BASE_URL': self.base}), \
                patch('services.s1_integration._send') as send:
            result = register_artifact(ARTIFACT, self.root, base_url=self.base, min_version=3)
            path = Path(result['path'])
            original = path.read_bytes()
            path.unlink()
            # Simulate a failed HTTP response while the local file is valid.
            path.write_bytes(original)
            with patch('services.s1_integration.verify_http_bytes', side_effect=OSError('unavailable')):
                with self.assertRaises(OSError):
                    send_announcement(self.root, result['version'], 'fake-broker')
            send.assert_not_called()
            self.assertEqual(registered_versions(self.root)[0]['status'], 'failed')
            with patch('services.s1_integration._send', side_effect=RuntimeError('broker down')):
                with self.assertRaises(RuntimeError):
                    send_announcement(self.root, result['version'], 'fake-broker')
            self.assertEqual(registered_versions(self.root)[0]['status'], 'failed')
            send_announcement(self.root, result['version'], 'fake-broker')
            send.assert_called_once()
            self.assertEqual(registered_versions(self.root)[0]['status'], 'broker_ack')
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(len(registered_versions(self.root)), 1)

    def test_no_republish_old_address(self):
        result = register_artifact(ARTIFACT, self.root, base_url='http://10.0.0.1:8502', min_version=3)
        with patch.dict(os.environ, {'A3_REGISTRY_BASE_URL': 'http://10.0.0.2:8502'}), patch('services.s1_integration._send') as send:
            with self.assertRaisesRegex(ValueError, 'outro endereço'):
                send_announcement(self.root, result['version'], 'fake-broker')
            send.assert_not_called()

    def test_limit_and_digest(self):
        huge = {**ARTIFACT, 'extra': 'x' * MAX_BYTES}
        with self.assertRaisesRegex(ValueError, '1.000.000'):
            register_artifact(huge, self.root, base_url=self.base)
        self.assertEqual(registered_versions(self.root), [])
        result = register_artifact(ARTIFACT, self.root, base_url=self.base)
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            verify_http_bytes(result['message']['payload']['uri'], '0' * 64)

    def test_version_high_water_and_concurrent_registration(self):
        (self.root / 'zones-a3-8.json').write_text('{}')  # Orphan: never reuse.
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: register_artifact(ARTIFACT, self.root, base_url=self.base, min_version=3), range(8)))
        self.assertEqual(sorted(int(r['version'].rsplit('-', 1)[1]) for r in results), list(range(9, 17)))
        for r in results:
            d = r['message']['payload']
            verify_http_bytes(d['uri'], d['hash_sha256'])
        self.assertEqual((self.root / 'zones-a3-8.json').read_text(), '{}')

    def test_manual_version_reserved(self):
        with tempfile.TemporaryDirectory() as manual:
            (Path(manual) / 'zones-a3-20.json').write_text('{}')
            with patch.dict(os.environ, {'A3_MANUAL_ZONES_DIR': manual}):
                result = register_artifact(ARTIFACT, self.root, base_url=self.base, min_version=3)
            self.assertEqual(result['version'], 'zones-a3-21')

    def test_uri_validation(self):
        for url in ('http://127.2.3.4:8502', 'http://localhost', 'http://[::1]', 'http://0.0.0.0', 'http://registry:8502'):
            self.assertTrue(is_local_url(url))
        self.assertFalse(is_local_url('http://10.0.0.10:8502'))
        for url in ('http://user:secret@example.org', 'http://host/zones', 'ftp://host', 'http://host?x=1'):
            with self.assertRaises(ValueError):
                is_local_url(url)


class HTTPNoRedirectTests(unittest.TestCase):
    def test_redirect_rejected(self):
        class Redirect(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(302)
                self.send_header('Location', '/another')
                self.end_headers()
            def log_message(self, *_): pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Redirect)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with self.assertRaises(HTTPError) as ctx:
                verify_http_bytes(f'http://127.0.0.1:{server.server_port}/zones/a.json', '0' * 64)
            self.assertEqual(ctx.exception.code, 302)
        finally:
            server.shutdown(); server.server_close(); thread.join()


class CloudAddressTests(unittest.TestCase):
    def test_gce_private_ip_and_header(self):
        with patch('scripts.cloud_registry.build_opener') as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {'Metadata-Flavor': 'Google'}
            response.read.return_value = b'10.128.0.7'
            self.assertEqual(gce_private_ip(), '10.128.0.7')
            request = opener.return_value.open.call_args.args[0]
            self.assertEqual(request.get_header('Metadata-flavor'), 'Google')
            self.assertTrue(request.full_url.endswith('/network-interfaces/0/ip'))
            for invalid in (b'127.0.0.1', b'169.254.169.254', b'0.0.0.0', b'8.8.8.8', b'not-an-ip'):
                response.read.return_value = invalid
                with self.assertRaises(ValueError):
                    gce_private_ip()
            response.headers = {}
            response.read.return_value = b'10.128.0.7'
            with self.assertRaises(ValueError):
                gce_private_ip()
