"""A3 Kafka adapter: consume S2 contracts, classify using A3 policy, and audit.

Live mode is opt-in and never sends media. S3 commands are opt-in separately;
S3 may also route S2 events automatically by ROUTING, so duplicate alert
commands must be excluded through the deployment configuration (default OFF).
"""
import json
import sqlite3
import logging
import os
import threading
from time import monotonic
from datetime import datetime, timezone
from dataclasses import replace
from uuid import UUID, uuid4
from pathlib import Path

import pandas as pd

from services.decision_matrix import Decision, evaluate_event
from services.logging_config import record
from services.event_history import EventHistory
from services.offset_batch import OffsetBatch
from services.clip_catalog import ClipCatalog, CLIP_TOPIC
from services.s4_projection import S4Projection
from services.registration_latency import measure_registration_latency
from services.kafka_rpc import request_reply
from services.kafka_config import get_kafka_bootstrap_servers
from services.risk_policy import load_policy
from services.live_configuration import kafka_offset_reset
from services.s1_integration import kafka_settings_from_env
from services.alert_delivery import resolve_delivery
from services.s3_alerts import ALERT_COMMAND_REPLY, S3AlertStore, ALERT_EVENT, valid_uuid, valid_uuid_v4

LOGGER = logging.getLogger(__name__)
S2_EVENT_TOPIC = 'ods.s2.event'
S2_ENTITY_TOPIC = 'ods.s2.entity'
S3_ALERT_COMMAND_TOPIC = 'ods.s3.alert.command'
DISPLAY_COLUMNS = ['ID do evento', 'Grau de violação', 'Nome da câmera', 'Zona (ID)',
	'Risco', 'Horário da violação', 'Registro A3 (UTC)', 'Latência (ms)', 'Situação da medição',
	'Primeira publicação no Dashboard (UTC)', 'Latência Dashboard (ms)', 'Situação Dashboard', 'Tipo']


def build_s3_alert_command(event_payload, decision, recipients=None, channels=None, delivery_policy=None):
	"""Build an S3 command only for an actual A3 alert decision.

	Generate a UUID v4 once per prepared command. The durable request store
	deduplicates by (event_id, grade) and preserves the original command.
	"""
	if decision.action != 'ALERT' or decision.grade < 1 or decision.status != 'CONFIRMED':
		raise ValueError('A3 decision does not require S3 alert')
	event_id = event_payload.get('event_id')
	if not valid_uuid_v4(event_id):
		raise ValueError('S3 alert command requires an S2 UUID v4 event_id; legacy IDs are not rewritten')
	route, _delivery_version = resolve_delivery(decision, policy=delivery_policy)
	zone = event_payload.get('zone_id') or 'sem zona'
	entity = event_payload.get('entity_id') or 'não informada'
	when = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
	return {'message_type': 'command',
		'message_id': str(uuid4()),
		'schema': S3_ALERT_COMMAND_TOPIC, 'schema_version': '1.0',
		'producer': 'A3', 'target': 'S3', 'published_at': when,
		'payload': {
			'title': f'Risco A3 · {decision.event_type}',
			'message': f'Entidade {entity}; zona {zone}; regra A3 {decision.matched_rule}.',
			'severity': decision.severity,
			'recipients': recipients if recipients is not None else route['recipients'],
			'channels': channels if channels is not None else route['channels'],
			'event_id': event_id,
		}}


class A3KafkaEngine:
	"""Optional live S2 consumer with durable, deduplicated A3 event history."""

	def __init__(self, brokers=None, publish_alerts=False, max_events=500, history_path=None, s3_store_path=None,
		alert_sender=None, policy_provider=None, delivery_policy_provider=None, event_filter=None):
		self.brokers = (brokers if brokers is not None else get_kafka_bootstrap_servers()).strip()
		self.publish_alerts = bool(publish_alerts)
		# Optional dependency injection for strictly offline contract simulations.
		# Defaults remain the persisted A3 policy and real Kafka request/reply.
		self.alert_sender = alert_sender
		self.event_filter = event_filter
		self._assigned = False
		self.accepted_events = 0
		self.rejected_events = 0
		self.policy_provider = policy_provider or load_policy
		self.delivery_policy_provider = delivery_policy_provider
		self.max_events = int(max_events)
		if self.max_events <= 0:
			raise ValueError('max_events must be positive')
		self.history = EventHistory(history_path)
		self.clips = None
		self._clip_topic_available = False
		self._s4_projection = None
		try:
			self.clips = ClipCatalog(str(Path(history_path).with_name("clips_" + Path(history_path).name)) if history_path is not None else None)
			self._s4_projection = S4Projection(self.brokers, self.clips)
		except (OSError, RuntimeError, sqlite3.Error) as exc:
			record('A3/S4', 'Catálogo de evidências indisponível', exc, 'WARNING')
		self._lag = {}
		if s3_store_path is None and history_path is not None:
			s3_store_path = str(Path(history_path).with_name('s3_' + Path(history_path).name))
		self.s3_store = S3AlertStore(path=s3_store_path)
		self._lock = threading.RLock()
		self._entities = {}
		self._last_error = None
		self._stop = threading.Event()
		self._thread = None
		self._ready = threading.Event()

	@property
	def last_error(self):
		with self._lock:
			return self._last_error

	def _record_error(self, error):
		LOGGER.warning('A3 Kafka: %s', error)
		record('A3/Kafka', 'Consumidor operacional S2/S3', error, 'WARNING')
		with self._lock:
			self._last_error = str(error)

	def is_ready(self):
		return bool(self._thread and self._thread.is_alive() and self._assigned and not self._stop.is_set())

	def start(self):
		if not self.brokers:
			raise RuntimeError('Configure A3_KAFKA_BOOTSTRAP_SERVERS; não existe modo mock no runtime.')
		try:
			from confluent_kafka.admin import AdminClient
			metadata = AdminClient({**kafka_settings_from_env(),
				'bootstrap.servers': self.brokers,
				'client.id': 'a3-startup-preflight',
				'socket.timeout.ms': 8000,
				'api.version.request.timeout.ms': 8000}).list_topics(timeout=8)
			if metadata is None or not metadata.brokers:
				raise RuntimeError('Kafka não retornou metadados de brokers.')
			missing = [topic for topic in (S2_EVENT_TOPIC, S2_ENTITY_TOPIC, ALERT_EVENT)
				if topic not in metadata.topics]
			self._clip_topic_available = CLIP_TOPIC in metadata.topics and not getattr(metadata.topics[CLIP_TOPIC], "error", None)
			if missing:
				raise RuntimeError('Tópicos consumidos pelo A3 ausentes ou sem ACL de leitura: ' + ', '.join(missing))
		except Exception as exc:
			raise RuntimeError(f'Falha no preflight Kafka ({self.brokers}): {exc}') from exc
		with self._lock:
			if self._thread is not None and self._thread.is_alive():
				return
			self._last_error = None
			self._assigned = False
			self._ever_ready = False
			self._stop.clear()
			self._ready.clear()
			self._thread = threading.Thread(target=self._supervise, name='a3-s2-consumer', daemon=True)
			self._thread.start()
		if not self._ready.wait(timeout=12):
			self.stop()
			raise TimeoutError('Consumidor A3 não obteve atribuição de partições Kafka em 12 segundos.')
		if self.last_error:
			self.stop()
			raise RuntimeError(f'Consumidor A3 não iniciou: {self.last_error}')
		if self._clip_topic_available and self._s4_projection is not None:
			self._s4_projection.start()

	def stop(self):
		self._stop.set()
		if self._s4_projection is not None:
			self._s4_projection.stop()
		thread = self._thread
		if thread is not None and thread.is_alive():
			thread.join(timeout=3)

	def process_message(self, envelope):
		"""Consume real/fixture 6c envelopes; no broker needed to unit-test."""
		if not isinstance(envelope, dict):
			return None
		if envelope.get('schema') == CLIP_TOPIC:
			if self.clips is None:
				return None
			try:
				return self.clips.record_event(envelope)
			except (ValueError, TypeError, KeyError) as exc:
				self._record_error(f'Invalid S4 descriptor: {exc}')
				return None
		if envelope.get('schema') == ALERT_EVENT:
			try:
				return self.s3_store.record_event(envelope)
			except (ValueError, TypeError, KeyError) as exc:
				self._record_error(f'Invalid S3 alert event: {exc}')
				return None
		if envelope.get('producer') != 'S2':
			return None
		schema, payload = envelope.get('schema'), envelope.get('payload')
		if envelope.get('message_type') != 'event' or not isinstance(payload, dict):
			return None
		if schema == S2_ENTITY_TOPIC:
			entities = payload.get('entities', [])
			if not isinstance(entities, list):
				return None
			with self._lock:
				for entity in entities:
					if isinstance(entity, dict) and entity.get('entity_id'):
						self._entities[entity['entity_id']] = {
							'class': entity.get('class'),
							'track_refs': entity.get('track_refs', []),
						}
			return None
		if schema != S2_EVENT_TOPIC:
			return None
		if self.event_filter is not None and not self.event_filter(envelope):
			self.rejected_events += 1
			record('A3/S2', 'Evento fora da configuração confirmada', f'version={envelope.get("artifact_version")}; rule={payload.get("rule_id")}', 'DEBUG')
			return None
		event_id = payload.get('event_id')
		try:
			UUID(str(event_id))
		except (ValueError, TypeError, AttributeError):
			return None
		phase, status = payload.get('phase'), payload.get('status')
		if phase not in ('STARTED', 'UPDATED', 'ENDED') or status not in ('CONFIRMED', 'UNCERTAIN'):
			self._record_error(f'Invalid S2 status/phase for {event_id}')
			return None
		self.accepted_events += 1
		with self._lock:
			old = self.history.get(event_id)
			if old and old['phase'] == 'ENDED':
				return Decision(**{**old['decision'], 'reasons': tuple(old['decision']['reasons'])})
			if old and phase == 'STARTED':
				# STARTED replay after the first accepted event is not a new incident.
				return Decision(**{**old['decision'], 'reasons': tuple(old['decision']['reasons'])})
			if old and phase == 'UPDATED' and isinstance(payload.get('duration_ms'), int):
				if old.get('duration_ms') is not None and payload['duration_ms'] < old['duration_ms']:
					return Decision(**{**old['decision'], 'reasons': tuple(old['decision']['reasons'])})
			if old and phase == 'ENDED':
				# Preserve the peak classification for historical audit, but stop
				# presenting an ended incident as an active alert request.
				previous = Decision(**{**old['decision'], 'reasons': tuple(old['decision']['reasons'])})
				decision = replace(previous, status=status, action='MONITOR',
					reasons=previous.reasons + ('S2 phase ENDED: incident closed.',))
				self.history.upsert(envelope, decision, old['alerted_grade'], old['attempted_grade'])
				return decision
			policy = self.policy_provider()
			eid = payload.get('entity_id')
			context = self._entities.get(eid, {}) if eid else {}
			recurrence = (old['decision']['recurrence_count'] if old else
				self.history.recurrence_count(eid, payload.get('started_at'),
					policy['recurrence_window_hours'], event_id))
			decision = evaluate_event(payload, recurrence_count=recurrence, policy=policy, context=context)
			record('A3', 'Matriz de decisão', f'event_id={event_id}; grade={decision.grade}; action={decision.action}', 'DEBUG')
			if (old and status == 'CONFIRMED' and decision.status == 'CONFIRMED'
				and decision.action != 'REVIEW' and old['decision']['grade'] > decision.grade):
				# An UPDATED confirmation must not erase a previously higher
				# risk grade. Never override UNCERTAIN/REVIEW in this way.
				previous = Decision(**{**old['decision'], 'reasons': tuple(old['decision']['reasons'])})
				decision = replace(previous, confidence=decision.confidence,
					reasons=previous.reasons + ('Peak grade preserved on UPDATED.',))
			self.history.upsert(envelope, decision,
				old['alerted_grade'] if old else 0,
				old['attempted_grade'] if old else 0)
			should_send = (self.publish_alerts and decision.status == 'CONFIRMED'
				and decision.action == 'ALERT' and decision.grade > 0
				and decision.grade > (old['attempted_grade'] if old else 0))
		if should_send and not valid_uuid_v4(event_id):
			record('A3/S3', 'Alerta não enviado: event_id legado incompatível',
				f'event_id={event_id}; UUID v4 exigido pelo S3; histórico preservado', 'WARNING')
			return decision
		if should_send:
			command, registered, reply_received = None, False, False
			try:
				# Validate delivery policy BEFORE declaring an attempted send.
				command = build_s3_alert_command(payload, decision,
						delivery_policy=self.delivery_policy_provider() if self.delivery_policy_provider else None)
				registered = self.s3_store.record_attempt(command, decision.grade)
				self.history.mark_alert_attempted(event_id, decision.grade)
				if not registered:
					return decision  # Already attempted; never resend after timeout.
				reply = self._send_alert(command)
				reply_received = True
				status = self.s3_store.record_reply(command['message_id'], reply=reply)
				if status != 'CONFIRMED':
					self._record_error(f'S3 rejected or did not confirm {event_id}: status={reply.get("status")}; error={reply.get("error", {}).get("code") if isinstance(reply.get("error"), dict) else "não informado"}')
				else:
					self.history.mark_alert_acknowledged(event_id, decision.grade)
			except Exception as exc:
				if registered and not reply_received:
					self.s3_store.record_reply(command['message_id'], error=exc)
				if registered:
					self._record_error(f'S3 reply unconfirmed for {event_id}; inspect S3 before retry: {exc}')
				else:
					self._record_error(f'S3 command not prepared for {event_id}: {exc}')
		return decision

	def _send_alert(self, envelope):
		if self.alert_sender is not None:
			return self.alert_sender(envelope)
		return request_reply(
			envelope,
			S3_ALERT_COMMAND_TOPIC,
			reply_topic=ALERT_COMMAND_REPLY,
			brokers=self.brokers,
			timeout=float(os.getenv('A3_RPC_TIMEOUT_SEC', '8'))
		)

	def snapshot_violations(self, *, for_dashboard=False):
		rows = []
		items = [item for item in self.history.recent(self.max_events) if item['decision']['grade'] > 0]
		pending = [item['event_id'] for item in items if item['dashboard_tracking'] and item['first_violation_at'] is not None and item['first_dashboard_at'] is None]
		publication = self.history.mark_dashboard_published(pending) if for_dashboard else {}
		for item in items:
			decision = item['decision']
			if decision['grade'] <= 0:
				continue
			sources = item['payload'].get('source_ids') or []
			camera = sources[0] if isinstance(sources, list) and sources else item['source_id'] or '—'
			latency, measurement = measure_registration_latency(item['started_at'], item['first_violation_at'])
			dashboard_at = publication.get(item['event_id'], item['first_dashboard_at'])
			dashboard_latency, dashboard_status = measure_registration_latency(item['started_at'], dashboard_at)
			if dashboard_at is None:
				dashboard_status = 'Não medida (histórico ou Dashboard ainda não publicado)'
			elif measure_registration_latency(item['first_violation_at'], dashboard_at)[0] is None:
				dashboard_latency, dashboard_status = None, 'Horário de publicação inválido / relógio divergente'
			rows.append({'ID do evento': item['event_id'], 'Grau de violação': decision['grade'],
				'Nome da câmera': camera, 'Zona (ID)': item['zone_id'],
				'Risco': item['first_violation_risk'] or decision.get('risk_level'),
				'Horário da violação': item['started_at'], 'Registro A3 (UTC)': item['first_violation_at'],
				'Latência (ms)': latency, 'Situação da medição': measurement,
				'Primeira publicação no Dashboard (UTC)': dashboard_at, 'Latência Dashboard (ms)': dashboard_latency,
				'Situação Dashboard': dashboard_status, 'Tipo': item['event_type']})
		df = pd.DataFrame(rows, columns=DISPLAY_COLUMNS)
		if not df.empty:
			for column in ('Horário da violação', 'Registro A3 (UTC)', 'Primeira publicação no Dashboard (UTC)'):
				df[column] = pd.to_datetime(df[column], format='mixed', utc=True, errors='coerce')
			df['Latência (ms)'] = df['Latência (ms)'].astype('Int64')
			df['Latência Dashboard (ms)'] = df['Latência Dashboard (ms)'].astype('Int64')
		return df

	def snapshot_decisions(self):
		return {item['event_id']: item['decision'] for item in self.history.recent(self.max_events)}

	def snapshot_all_events(self):
		return self.history.recent(self.max_events)

	def entity_tracks(self, entity_id):
		with self._lock:
			return [x.get('track_id') for x in self._entities.get(entity_id, {}).get('track_refs', [])
				if isinstance(x, dict)]

	def _process_record(self, consumer, msg, batch=None):
		received = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
		begin = monotonic()
		envelope = None
		try:
			envelope = json.loads(msg.value())
		except (ValueError, TypeError, UnicodeDecodeError) as exc:
			self._record_error(f'Invalid JSON: {exc}')
		else:
			# Invalid wire data can be rejected; processing/database/configuration failures must not advance offsets.
			if isinstance(envelope, dict) and envelope.get('schema') == S2_EVENT_TOPIC and isinstance(envelope.get('payload'), dict):
				confidence = envelope['payload'].get('confidence')
				if isinstance(confidence, bool) or not isinstance(confidence, (int,float)) or not 0 <= confidence <= 1:
					self._record_error('Invalid S2 confidence; record rejected')
				else:
					self.process_message(envelope)
			else:
				self.process_message(envelope)
		if isinstance(envelope, dict) and envelope.get('schema') == S2_EVENT_TOPIC:
			payload = envelope.get('payload')
			if isinstance(payload, dict):
				record('A3/Kafka', 'Latência operacional',
					f'event_id={payload.get("event_id")}; phase={payload.get("phase")}; started_at={payload.get("started_at")}; published_at={envelope.get("published_at")}; received_at={received}; processing_ms={round((monotonic()-begin)*1000, 2)}', 'DEBUG')
		if batch is not None:
			batch.processed(msg)
			batch.flush()
		else:
			result = consumer.commit(message=msg, asynchronous=False)
			if result and any(getattr(p, 'error', None) for p in result):
				raise RuntimeError('Kafka rejected offset commit')

	def _stats(self, raw):
		try:
			stats = json.loads(raw)
			lag = {}
			for topic, info in stats.get('topics', {}).items():
				values = [p.get('consumer_lag', -1) for p in info.get('partitions', {}).values()]
				known = [v for v in values if isinstance(v, int) and v >= 0]
				if known:
					lag[topic] = sum(known)
			with self._lock:
				self._lag = lag
			record('A3/Kafka', 'Consumer lag', json.dumps(lag, sort_keys=True), 'DEBUG')
		except (ValueError, TypeError, AttributeError):
			pass

	def consumer_lag(self):
		with self._lock:
			return dict(self._lag)

	def _supervise(self):
		while not self._stop.is_set():
			self._consume_loop()
			if self._stop.is_set() or not getattr(self, '_ever_ready', False):
				return
			if self._stop.wait(2):
				return
			record('A3/Kafka', 'Recuperação do consumidor', 'Reconectando a partir dos offsets confirmados', 'WARNING')

	def _consume_loop(self):
		consumer = None
		try:
			from confluent_kafka import Consumer, TopicPartition
			consumer = Consumer({**kafka_settings_from_env(),
				'bootstrap.servers': self.brokers,
				'group.id': os.getenv('A3_KAFKA_CONSUMER_GROUP', 'a3-ver6-homologacao-live-v1'),
				'auto.offset.reset': kafka_offset_reset(), 'enable.auto.commit': False, 'enable.auto.offset.store': False, 'allow.auto.create.topics': False,
				'statistics.interval.ms': 10000, 'stats_cb': self._stats})
			batch = OffsetBatch(consumer, TopicPartition, size=int(os.getenv('A3_KAFKA_COMMIT_BATCH', '128')), interval=float(os.getenv('A3_KAFKA_COMMIT_INTERVAL_SEC', '0.5')))
			consumer.subscribe([S2_EVENT_TOPIC, S2_ENTITY_TOPIC, ALERT_EVENT], on_revoke=batch.revoke, on_lost=batch.lost)
			assignment_deadline = monotonic() + 10
			while not self._stop.is_set() and not consumer.assignment() and monotonic() < assignment_deadline:
				pending = consumer.poll(0.2)
				if pending is not None and not pending.error():
					self._process_record(consumer, pending, batch)
			if not consumer.assignment():
				raise TimeoutError('Kafka não atribuiu partições dos tópicos S2/S3 ao grupo A3.')
			self._assigned = True
			self._ever_ready = True
			with self._lock:
				self._last_error = None
			self._ready.set()
			while not self._stop.is_set():
				msg = consumer.poll(0.1)
				self._assigned = bool(consumer.assignment())
				if msg is None:
					batch.flush()
					continue
				if msg.error():
					self._record_error(msg.error())
					continue
				self._process_record(consumer, msg, batch)
			batch.flush(force=True)
		except Exception as exc:
			self._record_error(exc)
			self._ready.set()
		finally:
			self._assigned = False
			if consumer is not None:
				try:
					consumer.close()
				except Exception as exc:
					self._record_error(f'Kafka close: {exc}')
