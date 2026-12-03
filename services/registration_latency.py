"""S2 STARTED to A3 persistent registration, not video/browser latency."""
from datetime import datetime


def _parse_aware(value):
    if not isinstance(value, str):
        return None
    try:
        at = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return at if at.utcoffset() is not None else None
    except (ValueError, TypeError, OverflowError):
        return None


def measure_registration_latency(started_at, first_violation_at):
    if first_violation_at is None:
        return None, 'Sem medição (histórico ou início ausente)'
    start, registered = _parse_aware(started_at), _parse_aware(first_violation_at)
    if start is None or registered is None:
        return None, 'Horário ausente ou inválido'
    delta = registered - start
    microseconds = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    if microseconds < 0:
        return None, 'Relógios divergentes / início futuro'
    return (microseconds + 500) // 1000, 'Medido'
