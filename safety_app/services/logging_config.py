"""Persistent, bounded A3 diagnostic logs; never log complete event payloads."""
import functools
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import threading
from datetime import datetime, timezone
from collections import deque

_LOCK = threading.RLock()
ROOT = Path(__file__).resolve().parents[1]


def log_dir():
    return Path(os.getenv('A3_LOG_DIR', str(ROOT / 'logs')))


def redact(value):
    text = str(value)
    for key, secret in os.environ.items():
        if secret and len(secret) >= 4 and re.search(r'PASSWORD|TOKEN|SECRET|API_KEY|SASL_USERNAME', key, re.I):
            text = text.replace(secret, '[redacted]')
    text = re.sub(r'(https?://)[^/\s@]+@', r'\1[redacted]@', text)
    text = re.sub(r'(?i)(password|authorization|token|secret|sasl[._]username)(["\']?\s*[:=]\s*)([^\s,;}]+)', r'\1\2[redacted]', text)
    return text[:4000]


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({'time': datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec='milliseconds'),
            'level': record.levelname, 'component': getattr(record, 'component', record.name),
            'operation': getattr(record, 'operation', ''), 'detail': redact(record.getMessage())}, ensure_ascii=False)


def configure_logging(process='a3'):
    with _LOCK:
        logger = logging.getLogger('a3.operations')
        if not logger.handlers:
            root = log_dir()
            root.mkdir(parents=True, exist_ok=True)
            handler = RotatingFileHandler(root / f'{process}.log', maxBytes=2_000_000, backupCount=3, encoding='utf-8')
            handler.setFormatter(JsonFormatter())
            logger.addHandler(handler)
            logger.setLevel(logging.DEBUG)
            logger.propagate = False
        return logger


def record(component, operation, detail, level='INFO'):
    # Logging must not turn a successful integration into a failed operation.
    try:
        configure_logging().log(getattr(logging, level, logging.INFO), redact(detail),
            extra={'component': component, 'operation': operation})
    except Exception:
        logging.getLogger(__name__).warning('A3 log unavailable (%s/%s)', component, operation)


def traced(component, operation):
    def decorate(fn):
        @functools.wraps(fn)
        def wrapped(*args, **kwargs):
            try:
                result = fn(*args, **kwargs)
            except Exception as exc:
                record(component, operation, f'{type(exc).__name__}: {exc}', 'ERROR')
                raise
            record(component, operation, 'Concluído', 'DEBUG')
            return result
        return wrapped
    return decorate


def read_logs(limit=1000, predicate=None):
    rows = []
    for name in ('a3', 'registry'):
        recent = deque(maxlen=limit)
        for suffix in ('.3', '.2', '.1', ''):
            path = log_dir() / (name + '.log' + suffix)
            try:
                with path.open(encoding='utf-8') as stream:
                    for line in stream:
                        try:
                            row = json.loads(line)
                            if isinstance(row, dict) and all(k in row for k in ('time', 'level', 'component', 'operation', 'detail')):
                                if predicate is None or predicate(row):
                                    recent.append(row)
                        except ValueError:
                            continue
            except OSError:
                continue
        rows.extend(recent)
    return sorted(rows, key=lambda r: r['time'])[-limit:]
