"""Persistent A3 projection of real S4 descriptors; no media stored or fabricated."""
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

CLIP_TOPIC = 'ods.s4.clip'
DEFAULT_PATH = Path(__file__).resolve().parents[1] / 'data' / 's4_clip_catalog.sqlite3'


def _time(value):
    if not isinstance(value, str):
        raise ValueError("S4 timestamp must be a string")
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('S4 timestamp must include timezone')
    return parsed


def validate_clip(clip, event_id=None):
    if not isinstance(clip, dict):
        raise ValueError('Invalid S4 clip descriptor')
    cid, eid = clip.get('clip_id'), clip.get('event_id')
    try:
        UUID(str(cid)); UUID(str(eid))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError('S4 descriptor requires clip_id and event_id UUIDs') from exc
    if event_id is not None and eid != event_id:
        raise ValueError('S4 descriptor belongs to another event')
    start, end, expires = (_time(clip.get(k) or '') for k in ('start_at', 'end_at', 'expires_at'))
    if end < start:
        raise ValueError('Invalid S4 capture window')
    digest = clip.get('hash_sha256')
    if not isinstance(digest, str) or len(digest) != 64 or any(c not in '0123456789abcdefABCDEF' for c in digest):
        raise ValueError('Invalid S4 descriptor hash')
    return expires


class ClipCatalog:
    def __init__(self, path=None):
        self.path = Path(path or os.getenv('A3_CLIP_CATALOG_PATH', str(DEFAULT_PATH)))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute('CREATE TABLE IF NOT EXISTS clips (clip_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, descriptor TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS clips_event ON clips(event_id)')

    def _connect(self):
        # sqlite connection context manager commits/rolls back, but does not close.
        from contextlib import contextmanager
        @contextmanager
        def connect():
            db = sqlite3.connect(self.path, timeout=5)
            try:
                with db:
                    yield db
            finally:
                db.close()
        return connect()

    def save(self, clip, event_id=None):
        expires = validate_clip(clip, event_id)
        if expires <= datetime.now(timezone.utc):
            return False
        with self._connect() as db:
            db.execute('INSERT INTO clips VALUES (?,?,?) ON CONFLICT(clip_id) DO UPDATE SET descriptor=excluded.descriptor WHERE clips.event_id=excluded.event_id',
                       (clip['clip_id'], clip['event_id'], json.dumps(clip, ensure_ascii=False)))
        return True

    def record_event(self, envelope):
        if envelope.get('schema') != CLIP_TOPIC or envelope.get('producer') != 'S4' or envelope.get('message_type') != 'event':
            return False
        if envelope.get('source_id') != os.getenv('A3_SOURCE_ID', 'VER6'):
            return False
        return self.save(envelope.get('payload'))

    def for_event(self, event_id):
        with self._connect() as db:
            rows = db.execute('SELECT descriptor FROM clips WHERE event_id=?', (event_id,)).fetchall()
        result = []
        for (raw,) in rows:
            clip = json.loads(raw)
            if validate_clip(clip, event_id) > datetime.now(timezone.utc):
                result.append(clip)
        return result

    def replace_event(self, event_id, clips):
        # An authoritative successful query supersedes a local projection,
        # including an empty list after retention/expurgo. Never on timeout.
        active = [c for c in clips if validate_clip(c, event_id) > datetime.now(timezone.utc)]
        with self._connect() as db:
            db.execute('DELETE FROM clips WHERE event_id=?', (event_id,))
            for clip in active:
                db.execute('INSERT INTO clips VALUES (?,?,?) ON CONFLICT(clip_id) DO UPDATE SET descriptor=excluded.descriptor WHERE clips.event_id=excluded.event_id',
                           (clip['clip_id'], event_id, json.dumps(clip, ensure_ascii=False)))
        return active
