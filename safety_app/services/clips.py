"""A3 client for S4 descriptors and HTTP media delivery; media never uses Kafka."""
from services.logging_config import traced, record
import os
from datetime import datetime, timezone
from urllib.parse import quote
from uuid import uuid4

QUERY_TOPIC = 'ods.s4.clip.query'
REPLY_TOPIC = 'ods.s4.clip.query.reply'

def build_clip_query(event_id=None, clip_id=None):
    if bool(event_id) == bool(clip_id):
        raise ValueError('Provide exactly one event_id or clip_id')
    return {
        'message_type': 'query', 'message_id': str(uuid4()),
        'schema': QUERY_TOPIC, 'target': 'S4', 'schema_version': '1.0', 'producer': 'A3',
        'published_at': datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z'),
        'payload': {'event_id': event_id} if event_id else {'clip_id': clip_id},
    }

@traced('S4', 'ods.s4.clip.query')
def query_s4(event_id=None, clip_id=None, brokers=None, timeout=None):
    from services.kafka_config import get_kafka_bootstrap_servers
    from services.kafka_rpc import request_reply
    brokers = brokers or get_kafka_bootstrap_servers()
    if not brokers:
        raise RuntimeError('Configure A3_KAFKA_BOOTSTRAP_SERVERS para consultar S4.')
    timeout = float(os.getenv('A3_S4_QUERY_TIMEOUT_SEC', '60')) if timeout is None else float(timeout)
    if not 0 < timeout <= 300:
        raise ValueError('S4 query timeout must be between 0 and 300 seconds')
    request = build_clip_query(event_id=event_id, clip_id=clip_id)
    payload = request_reply(request, QUERY_TOPIC, REPLY_TOPIC, brokers=brokers, timeout=timeout)
    if payload.get('status') != 'OK':
        raise RuntimeError(str(payload.get('error', 'S4 query failed')))
    clips = payload.get('clips', [])
    if not isinstance(clips, list):
        raise ValueError('Malformed S4 clip descriptor array')
    return clips

def playable_url(media_uri):
    """Accept only an explicit HTTP(S) URI returned by a trusted S4 deployment."""
    if isinstance(media_uri, str) and media_uri.startswith(('https://', 'http://')):
        return media_uri
    return None

def s4_media_url(clip, base_url=None):
    """Build the documented S4 media route from the configured public service base."""
    base = (base_url or os.getenv('A3_S4_HTTP_BASE_URL', '')).strip().rstrip('/')
    clip_id = clip.get('clip_id') if isinstance(clip, dict) else None
    if not base:
        raise RuntimeError('Configure A3_S4_HTTP_BASE_URL com a URL HTTP acessível do serviço S4.')
    if not isinstance(clip_id, str) or not clip_id:
        raise ValueError('Descritor S4 sem clip_id válido.')
    return f'{base}/api/v1/clips/{quote(clip_id, safe="")}/media'


def probe_media(clip, base_url=None, timeout=5):
    """Read only a byte of the documented S4 media route; no clip generation.

    This verifies reachability from the A3 server, not browser playback or SHA-256.
    """
    from urllib.request import Request, build_opener, ProxyHandler
    from services.registry_contract import NoRedirect
    from urllib.error import HTTPError
    url = s4_media_url(clip, base_url)
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        with opener.open(Request(url, headers={'Range': 'bytes=0-0'}), timeout=timeout) as response:
            if response.status not in (200, 206) or not response.read(1):
                raise RuntimeError('S4 returned an empty or invalid media response')
            kind = response.headers.get('Content-Type', '').split(';')[0].strip()
            if not kind.startswith(('video/', 'image/')) and kind != 'application/octet-stream':
                raise RuntimeError(f'S4 returned {kind or "unknown content type"}, not evidence media')
            return response.status, kind
    except HTTPError as exc:
        if exc.code == 410:
            raise RuntimeError('S4: clipe expirado (HTTP 410)') from exc
        if exc.code == 404:
            raise RuntimeError('S4: clipe ou arquivo não encontrado (HTTP 404)') from exc
        raise RuntimeError(f'S4: HTTP {exc.code}') from exc
