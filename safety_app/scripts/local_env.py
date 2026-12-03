"""Read only the simple settings used by manual tools, without executing .env.

Explicit process environment takes precedence. A .env beside main.py is read
regardless of working directory; the Streamlit runtime does not import this.
"""
import os
from pathlib import Path

ENV_PATH = Path(__file__).resolve().parents[1] / '.env'
KEYS = frozenset({
    'A3_KAFKA_BOOTSTRAP_SERVERS', 'KAFKA_BOOTSTRAP_SERVERS', 'A3_SOURCE_ID',
    'A3_S4_HTTP_BASE_URL', 'A3_ZONES_NEXT_VERSION', 'A3_KAFKA_SECURITY_PROTOCOL',
    'A3_KAFKA_SASL_MECHANISM', 'A3_KAFKA_SASL_USERNAME',
    'A3_KAFKA_SASL_PASSWORD', 'A3_KAFKA_SSL_CA_LOCATION',
})


def read_settings(path=None, environ=None):
    """Plain KEY=value configuration only; no shell or variable expansion."""
    path = Path(path) if path is not None else ENV_PATH
    env = os.environ if environ is None else environ
    result = {}
    if path.is_file():
        for line in path.read_text(encoding='utf-8-sig').splitlines():
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            key, value = (part.strip() for part in line.split('=', 1))
            if key not in KEYS:
                continue
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                value = value[1:-1]
            result[key] = value
    result.update({key: env[key] for key in KEYS if key in env})
    return result


def broker_from(settings):
    return (settings.get('A3_KAFKA_BOOTSTRAP_SERVERS') or settings.get('KAFKA_BOOTSTRAP_SERVERS', '')).strip()
