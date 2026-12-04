"""Bounded background S4 queries so Streamlit rendering never waits for Kafka."""
from concurrent.futures import ThreadPoolExecutor
from threading import BoundedSemaphore

from services.clips import query_s4

_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix='a3-s4-query')
_SLOTS = BoundedSemaphore(4)


def submit_lookup(event_id):
    if not _SLOTS.acquire(blocking=False):
        raise RuntimeError('Consultas S4 ocupadas; aguarde as consultas existentes.')
    try:
        future = _POOL.submit(query_s4, event_id=event_id)
    except Exception:
        _SLOTS.release()
        raise
    future.add_done_callback(lambda _: _SLOTS.release())
    return future
