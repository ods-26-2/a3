"""Host deployment command contract, with fake Docker (no external calls)."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class CloudDeploymentTests(unittest.TestCase):
    def run_deploy(self, *args, base='http://34.39.226.106:8502', bind='0.0.0.0', config_exists=True):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copy2(ROOT / 'subir.sh', root / 'subir.sh')
            if config_exists:
                (root / '.env').write_text(f'A3_REGISTRY_BASE_URL={base}\nA3_REGISTRY_BIND={bind}\n')
            docker = root / 'docker'
            # Simulate resolved Compose config including the host's explicit URI.
            docker.write_text('''#!/bin/bash
printf "%s|%s|%s|%s\\n" "$A3_REGISTRY_BASE_URL" "$A3_REGISTRY_BIND" "$A3_ZONES_MODE" "$*" >> "$CALL_LOG"
if [[ "$*" == "compose config --format json" ]]; then
  printf '{"services":{"app":{"environment":{"A3_REGISTRY_BASE_URL":"%s"}},"registry":{"ports":[{"host_ip":"%s","published":"8502","target":8502}]}}}\\n' "$A3_REGISTRY_BASE_URL" "$A3_REGISTRY_BIND"
fi
''')
            docker.chmod(0o755)
            log = root / 'calls'
            env = {**os.environ, 'PATH': str(root) + ':' + os.environ['PATH'], 'CALL_LOG': str(log),
                   'A3_REGISTRY_BASE_URL': base, 'A3_REGISTRY_BIND': bind}
            result = subprocess.run(['bash', str(root / 'subir.sh'), *args], cwd=tmp, env=env, capture_output=True, text=True)
            return result, log.read_text() if log.exists() else ''

    def test_cloud_preserves_configured_public_address(self):
        result, calls = self.run_deploy()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('http://34.39.226.106:8502|0.0.0.0|http|compose up --build -d --wait', calls)
        self.assertIn('Registro anunciado: http://34.39.226.106:8502', result.stdout)

    def test_local_never_announces_loopback(self):
        result, calls = self.run_deploy('--local')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('http://localhost:8502|127.0.0.1|http|compose up', calls)
        self.assertIn('http://registry:8502/healthz', calls)
        self.assertNotIn('S1_REGISTRY_URL=', result.stdout)

    def test_missing_config_fails_closed(self):
        result, calls = self.run_deploy(config_exists=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, '')
        self.assertIn('.env', result.stderr)

    def test_loopback_cloud_config_fails_before_deploy(self):
        result, calls = self.run_deploy(base='http://localhost:8502', bind='127.0.0.1')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('compose up', calls)

    def test_explicit_private_override_is_still_supported(self):
        result, calls = self.run_deploy('--ip', '10.158.0.3')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('http://10.158.0.3:8502|10.158.0.3|http|compose up', calls)
