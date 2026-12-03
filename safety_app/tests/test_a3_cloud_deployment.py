"""Host deployment command contract, with fake Docker and metadata (no external calls)."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class CloudDeploymentTests(unittest.TestCase):
    def run_deploy(self, *args, metadata_ok=True):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docker = root / 'docker'
            docker.write_text('#!/bin/bash\nprintf "%s|%s|%s|%s\\n" "$A3_REGISTRY_BASE_URL" "$A3_REGISTRY_BIND" "$A3_ZONES_MODE" "$*" >> "$CALL_LOG"\n')
            docker.chmod(0o755)
            python = root / 'python3'
            # Discovery is simulated; the actual response validation has its own tests.
            python.write_text('#!/bin/bash\n' + ('echo 10.128.0.7\n' if metadata_ok else 'exit 1\n'))
            python.chmod(0o755)
            log = root / 'calls'
            env = {**os.environ, 'PATH': str(root) + ':' + os.environ['PATH'], 'CALL_LOG': str(log),
                   'A3_REGISTRY_BASE_URL': 'http://localhost:8502', 'A3_REGISTRY_BIND': '127.0.0.1'}
            result = subprocess.run(['bash', str(ROOT / 'subir.sh'), *args], cwd=tmp, env=env, capture_output=True, text=True)
            return result, log.read_text() if log.exists() else ''

    def test_cloud_resolves_host_and_passes_to_compose(self):
        result, calls = self.run_deploy()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('http://10.128.0.7:8502|10.128.0.7|http|compose up --build -d --wait', calls)
        self.assertIn('http://10.128.0.7:8502/healthz', calls)
        self.assertIn('S1_REGISTRY_URL=http://10.128.0.7:8502/zones/', result.stdout)

    def test_local_never_announces_loopback(self):
        result, calls = self.run_deploy('--local', metadata_ok=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('http://localhost:8502|127.0.0.1|http|compose up', calls)
        self.assertIn('http://registry:8502/healthz', calls)
        self.assertNotIn('S1_REGISTRY_URL=', result.stdout)

    def test_missing_metadata_fails_closed(self):
        result, calls = self.run_deploy(metadata_ok=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, '')
        self.assertIn('--local', result.stderr)
