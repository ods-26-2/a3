"""Serialize configuration changes and a single server's VER6 launch.
No remote lock or exclusive GPU claim is implied.
"""
from threading import RLock
from functools import wraps

LOCK = RLock()
_control = None


def bind_control(control):
    global _control
    _control = control


def ensure_idle():
    if _control is not None and _control.snapshot().get('busy'):
        raise ValueError('Configuração bloqueada durante solicitação VER6 ou drenagem. Pare e aguarde o encerramento da janela.')


def configuration_write(fn):
    @wraps(fn)
    def wrapped(*args, **kwargs):
        with LOCK:
            ensure_idle()
            return fn(*args, **kwargs)
    return wrapped
