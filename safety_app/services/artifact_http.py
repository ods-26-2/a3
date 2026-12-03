"""Read-only A3 ZONES registry; never exposes sidecars or other data."""
import hashlib
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from services.registry_contract import MAX_BYTES
from services.logging_config import configure_logging, record


def registry_root():
    return Path(os.getenv('A3_HTTP_ZONES_DIR', str(Path(__file__).resolve().parents[1] / 'data' / 'zones_registry'))).resolve()


def handler(root):
    class RegistryHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            if self.path == "/healthz" and len(args) > 1 and str(args[1]) == "200":
                return
            record("A3 registry", "HTTP GET", fmt % args)

        def do_GET(self):
            if self.path == "/healthz":
                data = b'{"status":"ok"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            match = re.fullmatch(r'/zones/([a-z0-9_-]+-[1-9][0-9]*\.json)', self.path)
            if not match:
                self.send_error(404)
                return
            try:
                path = root / match[1]
                if path.is_symlink():
                    raise ValueError('symlink')
                with path.open('rb') as handle:
                    data = handle.read(MAX_BYTES + 1)
                if len(data) > MAX_BYTES:
                    raise ValueError('artifact too large')
                sidecar = path.with_suffix('.announcement.json')
                if sidecar.is_symlink():
                    raise ValueError('symlink')
                descriptor = json.loads(sidecar.read_text())['payload']
                digest = hashlib.sha256(data).hexdigest()
                if descriptor['hash_sha256'] != digest or descriptor['kind'] != 'ZONES' or descriptor['artifact_version'] + '.json' != path.name:
                    raise ValueError('invalid artifact')
            except (OSError, ValueError, KeyError, TypeError) as exc:
                record('A3 registry', 'download ZONES', f'{self.path}: {type(exc).__name__}: {exc}', 'WARNING')
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.send_header('X-Artifact-Hash', digest)
            self.end_headers()
            self.wfile.write(data)
    return RegistryHandler


if __name__ == '__main__':
    configure_logging('registry')
    ThreadingHTTPServer(('0.0.0.0', 8502), handler(registry_root())).serve_forever()
