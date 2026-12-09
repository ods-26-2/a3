"""A3-only evidence workflow: authoritative lookup, explicit capture, preserved archive."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import BoundedSemaphore
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler
from uuid import UUID, uuid4

from services.clip_catalog import ClipCatalog, DEFAULT_PATH as CATALOG_PATH, validate_clip
from services.clips import build_clip_query, s4_media_url, probe_media, QUERY_TOPIC, REPLY_TOPIC
from services.event_history import DEFAULT_PATH as HISTORY_PATH
from services.kafka_config import get_kafka_bootstrap_servers
from services.kafka_rpc import request_reply
from services.logging_config import record
from services.registry_contract import NoRedirect

_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix='a3-evidence')
_SLOTS = BoundedSemaphore(4)
CAPTURE_TOPIC = 'ods.s4.capture.command'
CAPTURE_REPLY = 'ods.s4.capture.reply'
P6_STATE = 'ods.p6.replay.state'
# Incident confirmed by S4 on 08/12/2026. Exact pair only, never a blanket
# date/UUID-version filter. The descriptor remains available in the archive.
_CONFIRMED_WRONG = {
	('26d39efc-49d6-5485-b5b9-b144692bcaa1', 'f85e6d12-85c5-4c3a-8dfe-a80c8dbbb77b'):
		'S4 confirmou clipe de EPI criado em 04/12/2026 às 20:19 (Brasília).',
}



def uuid_text(value):
	if not isinstance(value, str) or str(UUID(value)) != value.lower():
		raise ValueError('Informe um UUID válido do evento ou clipe.')
	return value.lower()


def utc(value):
	if not isinstance(value, str) or not value.strip():
		raise ValueError('Horário não informado.')
	parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
	if parsed.tzinfo is None:
		raise ValueError('O horário deve incluir fuso, por exemplo 2026-12-08T22:19:00-03:00.')
	return parsed.astimezone(timezone.utc)


def iso(value):
	return value.astimezone(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def expected_source():
	return os.getenv('A3_SOURCE_ID', 'VER6').strip()


def _ro(path):
	return sqlite3.connect(Path(path).expanduser().resolve().as_uri() + '?mode=ro', uri=True, timeout=5)


def owned_events(ids, path=None):
	"""Only qualified local S2 projection, never an arbitrary S3 event or a mock."""
	ids = list(dict.fromkeys(str(x) for x in ids if x))
	path = Path(path or os.getenv('A3_EVENT_HISTORY_PATH', str(HISTORY_PATH)))
	if not ids or not path.is_file():
		return {}
	result = {}
	with closing(_ro(path)) as db:
		for index in range(0, len(ids), 300):
			chunk = ids[index:index+300]
			q = 'SELECT event_id, source_id, session_id, started_at, payload_json FROM a3_events WHERE event_id IN (' + ','.join('?' for _ in chunk) + ')'
			for eid, source, session, started, raw in db.execute(q, chunk):
				try:
					payload = json.loads(raw)
					if not isinstance(payload, dict):
						continue
					# S4 uses the envelope source; a contradictory envelope must never pass.
					if source:
						sources = payload.get('source_ids')
						if source != expected_source() or (sources and (not isinstance(sources, list) or expected_source() not in sources)):
							continue
						origin = 'envelope'
					elif payload.get('source_ids') == [expected_source()]:
						origin = 'payload histórico'
					else:
						continue
					result[eid] = {'event_id': eid, 'source_id': expected_source(), 'session_id': session,
						'started_at': started, 'source_origin': origin, 'event_type': payload.get('event_type')}
				except (TypeError, ValueError):
					continue
	return result


def require_event(event_id):
	event_id = uuid_text(event_id)
	event = owned_events([event_id]).get(event_id)
	if not event:
		raise ValueError('Evento não identificado como pertencente à fonte do A3 no histórico local. Nenhuma consulta ou captura foi enviada.')
	return event


def archive_for_event(event_id, path=None):
	"""Read existing descriptors even after expiry; never delete historical rows."""
	path = Path(path or os.getenv('A3_CLIP_CATALOG_PATH', str(CATALOG_PATH)))
	if not path.is_file():
		return []
	result = []
	with closing(_ro(path)) as db:
		for (raw,) in db.execute('SELECT descriptor FROM clips WHERE event_id=? ORDER BY clip_id', (event_id,)):
			try:
				clip = json.loads(raw)
				validate_clip(clip, event_id)
				result.append(clip)
			except (ValueError, TypeError, KeyError) as exc:
				record('A3/S4', 'Descritor histórico inválido (preservado)', f'event_id={event_id}; {exc}', 'WARNING')
	return result


def archive_append(event_id, clips):
	# Append-only for explicit lookups, including after an empty result or timeout.
	catalog = ClipCatalog()
	with catalog._connect() as db:
		for clip in clips:
			validate_clip(clip, event_id)
			db.execute('INSERT OR IGNORE INTO clips(clip_id,event_id,descriptor) VALUES (?,?,?)',
				(clip['clip_id'], event_id, json.dumps(clip, ensure_ascii=False)))


def _audit_schema(db):
	# Additive metadata only. No UPDATE/DELETE on existing event/clip tables.
	db.execute("""CREATE TABLE IF NOT EXISTS a3_evidence_capture_audit (
		command_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, clip_id TEXT,
		requested_at TEXT NOT NULL, context_json TEXT NOT NULL, status TEXT NOT NULL)""")
	db.execute("""CREATE TABLE IF NOT EXISTS a3_evidence_wrong_review (
		event_id TEXT NOT NULL, clip_id TEXT NOT NULL, reviewed_at TEXT NOT NULL,
		reason TEXT NOT NULL, PRIMARY KEY(event_id, clip_id))""")


def _audit_capture(command_id, event_id, context, status, clip_id=None):
	catalog = ClipCatalog()
	with catalog._connect() as db:
		_audit_schema(db)
		db.execute("""INSERT INTO a3_evidence_capture_audit VALUES (?,?,?,?,?,?)
			ON CONFLICT(command_id) DO UPDATE SET
			clip_id=COALESCE(excluded.clip_id,a3_evidence_capture_audit.clip_id), status=excluded.status""",
			(command_id, event_id, clip_id, iso(datetime.now(timezone.utc)), json.dumps(context), status))


def mark_wrong(event_id, clip_id):
	require_event(event_id)
	clip_id = uuid_text(clip_id)
	if not any(c['clip_id'] == clip_id for c in archive_for_event(event_id)):
		raise ValueError('Descritor não encontrado no histórico A3.')
	catalog = ClipCatalog()
	with catalog._connect() as db:
		_audit_schema(db)
		db.execute('INSERT OR IGNORE INTO a3_evidence_wrong_review VALUES (?,?,?,?)',
			(event_id, clip_id, iso(datetime.now(timezone.utc)), 'Conteúdo visual incorreto sinalizado pelo operador do A3.'))
	record('A3/S4', 'Evidência sinalizada', f'event_id={event_id}; clip_id={clip_id}; histórico mantido')


def evidence_labels(event_id):
	wrong = {cid: reason for (eid, cid), reason in _CONFIRMED_WRONG.items() if eid == event_id}
	captures = {}
	path = Path(os.getenv('A3_CLIP_CATALOG_PATH', str(CATALOG_PATH)))
	if not path.is_file():
		return wrong, captures
	with closing(_ro(path)) as db:
		tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
		if 'a3_evidence_wrong_review' in tables:
			wrong.update(db.execute('SELECT clip_id,reason FROM a3_evidence_wrong_review WHERE event_id=?', (event_id,)))
		if 'a3_evidence_capture_audit' in tables:
			for cid, stamp, raw, status in db.execute('SELECT clip_id,requested_at,context_json,status FROM a3_evidence_capture_audit WHERE event_id=? AND clip_id IS NOT NULL ORDER BY requested_at', (event_id,)):
				captures[cid] = {'requested_at': stamp, 'context': json.loads(raw), 'status': status}
	return wrong, captures


def current_choices(event_id, clips):
	wrong, captures = evidence_labels(event_id)
	# Prefer the latest verified explicit capture, not arbitrary SQLite row order.
	return sorted((c for c in clips if c['clip_id'] not in wrong), key=lambda c: (
		captures.get(c['clip_id'], {}).get('status') == 'VERIFIED',
		captures.get(c['clip_id'], {}).get('requested_at', ''), c['end_at']), reverse=True)


def _broker():
	brokers = get_kafka_bootstrap_servers()
	if not brokers:
		raise RuntimeError('Configure o broker Kafka do A3.')
	return brokers


def _timeout():
	value = float(os.getenv('A3_S4_QUERY_TIMEOUT_SEC', '60'))
	if not 0 < value <= 300:
		raise ValueError('A3_S4_QUERY_TIMEOUT_SEC deve estar entre 0 e 300.')
	return value


def _query(event_id, clip_id=None, timeout=None):
	brokers = _broker()
	request = build_clip_query(clip_id=clip_id) if clip_id else build_clip_query(event_id=event_id)
	record('A3/S4', 'Consulta evidência', f'broker={brokers}; event_id={event_id}; clip_id={clip_id}; message_id={request["message_id"]}; http={os.getenv("A3_S4_HTTP_BASE_URL", "")}')
	reply = request_reply(request, QUERY_TOPIC, REPLY_TOPIC, brokers=brokers, timeout=_timeout() if timeout is None else timeout)
	if reply.get('status') != 'OK' or not isinstance(reply.get('clips'), list):
		raise RuntimeError(f'S4 respondeu com erro: {reply.get("error", "descritores inválidos")}')
	clips = []
	for clip in reply['clips']:
		expires = validate_clip(clip, event_id)
		if clip_id and clip['clip_id'] != clip_id:
			raise ValueError('S4 retornou um clip_id diferente do solicitado.')
		if expires > datetime.now(timezone.utc):
			clips.append(clip)
	archive_append(event_id, clips)
	record('A3/S4', 'Consulta confirmada', f'event_id={event_id}; message_id={request["message_id"]}; clip_ids={[c["clip_id"] for c in clips]}')
	return clips


def lookup(event_id):
	require_event(event_id)
	return _query(event_id)


def descriptor_http(clip_id, timeout=5):
	url = s4_media_url({'clip_id': uuid_text(clip_id)}).removesuffix('/media')
	opener = build_opener(ProxyHandler({}), NoRedirect())
	with opener.open(Request(url, headers={'Accept': 'application/json'}), timeout=timeout) as response:
		data = response.read(262145)
		if len(data) > 262144:
			raise ValueError('Descritor HTTP excede o limite.')
		return json.loads(data)


def check_http_match(clip, event_id, descriptor):
	if not isinstance(descriptor, dict) or descriptor.get('clip_id') != clip['clip_id'] or descriptor.get('event_id') != event_id:
		raise ValueError('A API HTTP do S4 não confirmou o mesmo clip_id/event_id do descritor.')
	if str(descriptor.get('sha256_hash', '')).lower() != clip['hash_sha256'].lower():
		raise ValueError('Hash do descritor HTTP diverge do descritor Kafka/local.')
	if descriptor.get('media_type') != clip.get('media_type', 'CLIP'):
		raise ValueError('Tipo da mídia HTTP diverge do descritor.')
	for a, b in (('start_time','start_at'), ('end_time','end_at')):
		if utc(descriptor.get(a, '')) != utc(clip[b]):
			raise ValueError('Janela temporal do descritor HTTP diverge do descritor Kafka/local.')


def verify_playback(event_id, clip):
	require_event(event_id)
	if validate_clip(clip, event_id) <= datetime.now(timezone.utc):
		raise ValueError('Descritor expirado. Registro histórico preservado, mídia não confirmada.')
	url = s4_media_url(clip)
	record('A3/S4', 'Abrir evidência', f'event_id={event_id}; clip_id={clip["clip_id"]}; url={url}; hash={clip["hash_sha256"]}')
	check_http_match(clip, event_id, descriptor_http(clip['clip_id']))
	code, kind = probe_media(clip)
	record('A3/S4', 'Mídia HTTP confirmada', f'event_id={event_id}; clip_id={clip["clip_id"]}; url={url}; HTTP={code}; tipo={kind}')
	return {'clip': clip, 'url': url}


def replay_status(event_id):
	"""Read only the recent P6 state topic; never commit offsets or control replay."""
	event = require_event(event_id)
	from confluent_kafka import Consumer, TopicPartition
	from services.s1_integration import kafka_settings_from_env
	consumer = Consumer({**kafka_settings_from_env(), 'bootstrap.servers': _broker(),
		'group.id': 'a3-p6-diagnostic-' + str(uuid4()), 'enable.auto.commit': False,
		'enable.auto.offset.store': False, 'allow.auto.create.topics': False})
	latest = None
	try:
		metadata = consumer.list_topics(timeout=5)
		topic = metadata.topics.get(P6_STATE)
		if topic is None or topic.error or not topic.partitions:
			raise RuntimeError('Tópico de estado do P6 indisponível.')
		positions = []
		deadline = monotonic() + 8
		for partition in topic.partitions:
			remaining = deadline - monotonic()
			if remaining <= 0:
				raise TimeoutError('Não foi possível ler as posições do P6.')
			low, high = consumer.get_watermark_offsets(TopicPartition(P6_STATE, partition), timeout=remaining, cached=False)
			positions.append(TopicPartition(P6_STATE, partition, max(low, high - 12)))
		consumer.assign(positions)
		deadline = monotonic() + 2.5
		while monotonic() < deadline:
			msg = consumer.poll(min(0.25, max(0.01, deadline-monotonic())))
			if msg is None:
				continue
			if msg.error():
				raise RuntimeError(str(msg.error()))
			try:
				data = json.loads(msg.value())
				if data.get('schema') != P6_STATE or data.get('producer') != 'P6' or data.get('message_type') != 'event':
					continue
				stamp = utc(data.get('published_at'))
				if latest is None or stamp > latest[0]:
					latest = (stamp, data)
			except (ValueError, TypeError, AttributeError):
				continue
	finally:
		consumer.close()
	if latest is None:
		raise RuntimeError('Nenhum estado recente do P6 foi encontrado.')
	return validate_replay_state(event, latest[1])


def validate_replay_state(event, envelope, now=None):
	now = now or datetime.now(timezone.utc)
	stamp = utc(envelope.get('published_at'))
	age = (now - stamp).total_seconds()
	p = envelope.get('payload') or {}
	source = envelope.get('source_id')
	recording = p.get('recording_id')
	status = p.get('state')
	expected = os.getenv('A3_P6_RECORDING_ID', 'rec-ver6-01').strip()
	if not -3 <= age <= 8:
		raise RuntimeError(f'Estado do P6 desatualizado ({age:.1f} s); confirme o replay antes de solicitar captura.')
	if source != event['source_id'] or recording != expected or status != 'PLAYING':
		raise RuntimeError(f'P6 não está reproduzindo a gravação esperada: source_id={source}; recording_id={recording}; state={status}. Esperado: {event["source_id"]}/{expected}/PLAYING.')
	session = uuid_text(envelope.get('session_id'))
	result = {'source_id': source, 'recording_id': recording, 'session_id': session,
		'state': status, 'position_ms': p.get('position_ms'), 'published_at': iso(stamp)}
	record('A3/P6', 'Replay conferido', f'event_id={event["event_id"]}; {json.dumps(result)}')
	return result


def build_capture(event, mapped_at=None):
	"""No implicit wall-clock substitution. Old events require explicit replay mapping."""
	at = utc(mapped_at or event['started_at'])
	age = (datetime.now(timezone.utc) - at).total_seconds()
	if age > 60 or age < -5:
		raise ValueError('Instante fora da janela operacional (60 s). Para histórico, informe o instante correspondente no replay atual, somente se a sincronização for conhecida.')
	# The original S2 session is never used as the P6 session.
	return {'message_type': 'command', 'message_id': str(uuid4()), 'schema': CAPTURE_TOPIC,
		'schema_version': '1.0', 'producer': 'A3', 'target': 'S4', 'published_at': iso(datetime.now(timezone.utc)),
		'payload': {'event_id': event['event_id'], 'source_id': event['source_id'], 'media_type': 'CLIP',
			'start_at': iso(at - timedelta(seconds=5)), 'end_at': iso(at + timedelta(seconds=5))}}


def capture(event_id, mapped_at=None):
	"""Explicit new capture; OK from S4 is an ACK, not a completed video."""
	event = require_event(event_id)
	request = build_capture(event, mapped_at)
	replay = replay_status(event_id)
	# A freshly verified P6 session belongs to this exact recording and source.
	request['payload']['session_id'] = replay['session_id']
	brokers = _broker()
	p = request['payload']
	record('A3/S4', 'Solicitar nova evidência', f'broker={brokers}; message_id={request["message_id"]}; payload={json.dumps(p)}; original_started_at={event["started_at"]}; session_id_original={event["session_id"]}; mapeado={bool(mapped_at)}')
	context = {'request': p, 'replay': replay, 'original_started_at': event['started_at'],
		'original_session_id': event['session_id'], 'mapped_at': mapped_at}
	_audit_capture(request['message_id'], event_id, context, 'REQUESTED')
	try:
		reply = request_reply(request, CAPTURE_TOPIC, CAPTURE_REPLY, brokers=brokers, timeout=min(_timeout(), 30))
	except Exception:
		_audit_capture(request['message_id'], event_id, context, 'UNCONFIRMED')
		raise
	if reply.get('status') != 'OK':
		_audit_capture(request['message_id'], event_id, context, 'REFUSED')
		raise RuntimeError(f'S4 recusou captura: {reply.get("error", reply)}')
	cid = uuid_text(reply.get('clip_id'))
	_audit_capture(request['message_id'], event_id, context, 'ACCEPTED', cid)
	record('A3/S4', 'Captura aceita (não concluída)', f'event_id={event_id}; clip_id={cid}; message_id={request["message_id"]}')
	deadline = monotonic() + 45
	last = 'descritor não encontrado'
	while monotonic() < deadline:
		try:
			desc = descriptor_http(cid, timeout=min(3, max(0.1, deadline-monotonic())))
			if desc.get('event_id') != event_id or desc.get('clip_id') != cid:
				raise ValueError('Captura retornou descritor de outro evento/clipe.')
			break
		except HTTPError as exc:
			if exc.code != 404:
				raise
			last = f'HTTP {exc.code}'
		except OSError as exc:
			last = str(exc)
		sleep(min(1, max(0, deadline-monotonic())))
	else:
		raise TimeoutError(f'Captura não confirmada em 45 s; clip_id={cid}; {last}. Consulte os logs do S4 antes de repetir. Nenhum comando será reenviado automaticamente.')
	clips = _query(event_id, clip_id=cid, timeout=min(_timeout(), 15))
	if len(clips) != 1:
		raise RuntimeError(f'Novo clipe {cid} não confirmado por consulta ao S4. Nenhuma evidência antiga foi substituída.')
	at = utc(mapped_at or event['started_at'])
	if not utc(clips[0]['start_at']) <= at <= utc(clips[0]['end_at']):
		raise RuntimeError(f'O novo clipe {cid} não cobre o instante da ocorrência no replay. Metadados preservados; reprodução não confirmada.')
	verified = verify_playback(event_id, clips[0])
	_audit_capture(request['message_id'], event_id, context, 'VERIFIED', cid)
	return verified


def submit(function, *args):
	if not _SLOTS.acquire(blocking=False):
		raise RuntimeError('Consultas S4 ocupadas. Aguarde a conclusão das operações existentes.')
	try:
		future = _POOL.submit(function, *args)
	except BaseException:
		_SLOTS.release()
		raise
	future.add_done_callback(lambda _: _SLOTS.release())
	return future
