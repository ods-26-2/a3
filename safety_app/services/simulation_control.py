"""One shared VER6 request per A3 server; no preemption, no invented I1 ACK."""
import threading
import os
from time import monotonic
from datetime import datetime, timezone, timedelta
from scripts.request_i1 import build_command, create_producer, send_command
from services.logging_config import record


class SimulationControl:
    def __init__(self, broker, producer_factory=create_producer, sender=send_command, on_end=None):
        self.on_end = on_end
        self.broker = broker
        self.factory = producer_factory
        self.sender = sender
        self.lock = threading.RLock()
        self.cancel = threading.Event()
        self.worker = None
        self.state = 'Não solicitada'
        self.started_at = None
        self.duration = None
        self.ttl = None
        self.deadline_at = None
        self.stopped_at = None
        self.drain_until = 0
        self.drain_seconds = max(5, min(300, int(os.getenv("A3_STOP_DRAIN_SECONDS", "30"))))
        self.stop_delivered = False
        self.uncertain = False

    def snapshot(self):
        with self.lock:
            return {'state': self.state, 'started_at': self.started_at, 'duration_seconds': self.duration, 'ttl_seconds': self.ttl, 'deadline_at': self.deadline_at, 'stopped_at': self.stopped_at, 'draining': monotonic() < self.drain_until, 'stop_delivered': self.stop_delivered, 'uncertain': self.uncertain, 'busy': bool(self.uncertain or (self.worker and self.worker.is_alive()) or monotonic() < self.drain_until),
                    'renewing': bool(self.worker and self.worker.is_alive() and not self.cancel.is_set())}

    def _send(self, action, ttl=60):
        try:
            self.sender(self.factory(self.broker), build_command(action, ttl))
            record('I1', 'ods.i1.command', f'{action} VER6 entregue ao broker (não é ACK do I1)')
        except Exception as exc:
            record('I1', 'ods.i1.command', f'{action} VER6: {type(exc).__name__}: {exc}', 'ERROR')
            raise

    def start(self, ttl=60, duration=1800):
        if not self.broker or not 15 <= ttl <= 600 or not 30 <= duration <= 7200:
            raise ValueError('Broker, TTL (15–600 s) ou duração (30–7200 s) inválidos')
        with self.lock:
            if self.uncertain or (self.worker and self.worker.is_alive()) or monotonic() < self.drain_until:
                raise RuntimeError('Já existe uma solicitação VER6 deste A3')
            self.cancel.clear()
            self.started_at = datetime.now(timezone.utc).isoformat()
            self.ttl, self.duration = ttl, duration
            self.deadline_at = None
            self.stopped_at = None
            self.stop_delivered = False
            record("I1", "START parâmetros", f"ttl={ttl}s; duration={duration}s")
            try:
                self._send('START', ttl)
            except Exception:
                self.uncertain = True
                self.state = 'START não confirmado; use Parar para cancelar possível solicitação'
                raise
            self.deadline_at = (datetime.now(timezone.utc) + timedelta(seconds=duration)).isoformat()
            record('I1', 'START prazo', self.deadline_at)
            self.state = 'START entregue — fila/execução não confirmadas'
            self.worker = threading.Thread(target=self._renew, args=(ttl, duration), daemon=True, name='a3-ver6-renew')
            self.worker.start()

    def _renew(self, ttl, duration):
        deadline = monotonic() + duration
        while not self.cancel.wait(max(0, min(ttl / 3, deadline - monotonic()))):
            with self.lock:
                if self.cancel.is_set():
                    return
                if monotonic() >= deadline:
                    try:
                        self._stop_locked('Limite de duração atingido')
                    except Exception:
                        pass
                    return
                try:
                    self._send('HEARTBEAT', ttl)
                except Exception:
                    try:
                        self._stop_locked('Falha na renovação')
                    except Exception:
                        pass
                    return

    def _stop_locked(self, reason):
        self.cancel.set()
        self.stop_delivered = False
        try:
            self._send('STOP')
            self.stop_delivered = True
            self.uncertain = False
            self.state = f'{reason}: STOP entregue — encerramento não confirmado'
        except Exception:
            self.uncertain = True
            self.state = f'{reason}: STOP não confirmado; reenvie manualmente'
            raise
        finally:
            self.stopped_at = datetime.now(timezone.utc).isoformat()
            self.drain_until = monotonic() + self.drain_seconds
            if self.on_end:
                self.on_end()

    def stop(self):
        self.cancel.set()
        with self.lock:
            self._stop_locked('Parada solicitada')
