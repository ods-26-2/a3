"""A3-only publisher for immutable ZONES descriptors consumed by S1.

Implements the architecture 6c `ods.artifact.published` message over the
Kafka service specified by TRA-1. Never imports, edits, or starts S1.
"""
from services.logging_config import traced, record
import hashlib
import fcntl
import math
import tempfile
from contextlib import contextmanager
from services.registry_contract import MAX_BYTES, normalize_base_url, is_local_url, verify_http_bytes
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from services.zones import load_zones, to_s1_pixels
from services.run_guard import configuration_write


SCHEMA = 'ods.artifact.published'
DEFAULT_ARTIFACT_ID = 'zones-a3'


def utc_now():
	return datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


@traced('S1', 'Gerar ZONES')
def build_artifact(source_id, image_width, image_height, enter_ms=500, exit_ms=1500, classes=None, max_occupancy=None):
	return to_s1_pixels(load_zones(), source_id, image_width, image_height,
		enter_hysteresis_ms=enter_ms, exit_hysteresis_ms=exit_ms,
		classes=classes, max_occupancy=max_occupancy)


def build_announcement(artifact_id, version, filename, sha256, published_at=None, base_url=None):
	if not isinstance(artifact_id, str) or not re.fullmatch(r'[a-z0-9_-]+', artifact_id):
		raise ValueError('Invalid artifact_id')
	if not isinstance(version, str) or not re.fullmatch(re.escape(artifact_id) + r'-[1-9][0-9]*', version):
		raise ValueError('Invalid artifact_version')
	if filename != f'{version}.json':
		raise ValueError('Invalid artifact filename')
	if not re.fullmatch(r'[0-9a-f]{64}', sha256):
		raise ValueError('Invalid SHA-256 digest')
	if base_url:
		base_url = normalize_base_url(base_url)
	at = published_at or utc_now()
	return {
		'message_type': 'event',
		'message_id': str(uuid4()),
		'schema': SCHEMA,
		'schema_version': '1.0',
		'producer': 'A3',
		'published_at': at,
		'payload': {
			'artifact_id': artifact_id,
			'artifact_version': version,
			'kind': 'ZONES',
			'owner': 'A3',
			'uri': f'{base_url.rstrip(chr(47))}/zones/{filename}' if base_url else f'registry://{filename}',
			'hash_sha256': sha256,
			'valid_from': at,
			'schema_version': '1.0',
		}
	}


def _registry_dir(registry_dir):
	if not registry_dir or not str(registry_dir).strip():
		raise ValueError('Shared registry directory is required (S1_REGISTRY_DIR)')
	return Path(registry_dir).expanduser().resolve()


def _check_artifact(artifact, *, allow_empty=False):
	if not isinstance(artifact, dict) or artifact.get('coordinates') != 'PIXELS':
		raise ValueError('Expected ZONES with PIXELS coordinates')
	ids = artifact.get('source_ids')
	if not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], str) or not ids[0].strip():
		raise ValueError('PIXELS artifact requires exactly one source_id')
	zones = artifact.get('zones')
	if not isinstance(zones, list) or (not zones and not allow_empty):
		raise ValueError('ZONES requires at least one zone')
	seen = set()
	for zone in zones:
		if not isinstance(zone, dict) or not all(k in zone for k in ('zone_id', 'name', 'polygon', 'enter_hysteresis_ms', 'exit_hysteresis_ms')):
			raise ValueError('Invalid ZONES zone')
		zone_id = zone['zone_id']
		if not isinstance(zone_id, str) or not zone_id.strip() or zone_id in seen:
			raise ValueError('Invalid or duplicate zone_id')
		seen.add(zone_id)
		if not isinstance(zone['name'], str) or not zone['name'].strip():
			raise ValueError('Invalid zone name')
		polygon = zone['polygon']
		if not isinstance(polygon, list) or len(polygon) < 3 or any(
				not isinstance(p, (list, tuple)) or len(p) != 2 or any(
					type(n) not in (int, float) or not math.isfinite(n) for n in p) for p in polygon):
			raise ValueError('ZONES polygon requires three finite pixel vertices')
		if len(set(map(tuple, polygon))) < 3:
			raise ValueError('ZONES polygon requires three distinct vertices')
		if any(type(zone[k]) is not int or zone[k] < 0 for k in ('enter_hysteresis_ms', 'exit_hysteresis_ms')):
			raise ValueError('Invalid ZONES hysteresis')
		if 'max_occupancy' in zone and (type(zone['max_occupancy']) is not int or zone['max_occupancy'] < 1):
			raise ValueError('Invalid ZONES max_occupancy')
		if 'classes' in zone and (not isinstance(zone['classes'], list) or any(not isinstance(c, str) or not c.strip() for c in zone['classes'])):
			raise ValueError('Invalid ZONES classes')


def _atomic_write(path, data, *, immutable=False):
	"""Publish complete bytes atomically; never replace an immutable version."""
	fd, name = tempfile.mkstemp(prefix='.a3-', dir=path.parent)
	try:
		with os.fdopen(fd, 'wb') as handle:
			handle.write(data)
			handle.flush()
			os.fsync(handle.fileno())
		# Registry container has the same default UID; read-only mount still works.
		os.chmod(name, 0o644)
		if immutable:
			os.link(name, path)
		else:
			os.replace(name, path)
		dirfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
		try:
			os.fsync(dirfd)
		finally:
			os.close(dirfd)
	finally:
		Path(name).unlink(missing_ok=True)


def _json_bytes(value):
	return (json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8')


@contextmanager
def _registry_lock(root):
	with (root / '.a3-registry.lock').open('a') as lock:
		fcntl.flock(lock, fcntl.LOCK_EX)
		try:
			yield
		finally:
			fcntl.flock(lock, fcntl.LOCK_UN)


def _highest_version(root, artifact_id):
	pattern = re.compile(re.escape(artifact_id) + r'-([1-9][0-9]*)\.(?:json|announcement\.json|delivery\.json)')
	return max((int(m[1]) for path in root.iterdir() if (m := pattern.fullmatch(path.name))), default=0)


@traced('A3 registry', 'Registrar ZONES')
def register_artifact(artifact, registry_dir, artifact_id=DEFAULT_ARTIFACT_ID, *, base_url=None, min_version=1, allow_empty=False):
	"""Persist immutable ZONES and descriptor before any Kafka call."""
	_check_artifact(artifact, allow_empty=allow_empty)
	if not isinstance(artifact_id, str) or not re.fullmatch(r'[a-z0-9_-]+', artifact_id):
		raise ValueError('Invalid artifact_id')
	if type(min_version) is not int or not 1 <= min_version < 1000000:
		raise ValueError('Invalid minimum artifact version')
	if base_url:
		base_url = normalize_base_url(base_url)
	data = _json_bytes(artifact)
	if base_url and len(data) > MAX_BYTES:
		raise ValueError('ZONES excede 1.000.000 bytes, limite do S1.')
	sha256 = hashlib.sha256(data).hexdigest()
	root = _registry_dir(registry_dir)
	root.mkdir(parents=True, exist_ok=True)
	with _registry_lock(root):
		number = max(min_version, _highest_version(root, artifact_id) + 1)
		# Do not reuse a version already exported manually on this A3.
		manual = os.getenv('A3_MANUAL_ZONES_DIR')
		if base_url and manual and Path(manual).is_dir():
			number = max(number, _highest_version(Path(manual), artifact_id) + 1)
		if number >= 1000000:
			raise RuntimeError('Artifact version limit exceeded')
		version = f'{artifact_id}-{number}'
		path = root / f'{version}.json'
		message = build_announcement(artifact_id, version, path.name, sha256, base_url=base_url)
		_atomic_write(path, data, immutable=True)
		# If interrupted between writes the orphan is not served or reused.
		_atomic_write(root / f'{version}.announcement.json', _json_bytes(message), immutable=True)
	record('A3 registry', 'Registrar ZONES', f'{version} SHA-256={sha256}; URI={message["payload"]["uri"]}')
	return {'version': version, 'path': str(path), 'message': message, 'announced': False}


def registered_versions(registry_dir, artifact_id=DEFAULT_ARTIFACT_ID):
	"""Persisted UI history, including versions created before a failed send."""
	root = _registry_dir(registry_dir)
	if not root.is_dir():
		return []
	pattern = re.compile(re.escape(artifact_id) + r'-([1-9][0-9]*)\.announcement\.json')
	rows = []
	for path in root.iterdir():
		match = pattern.fullmatch(path.name)
		if not match:
			continue
		version = f'{artifact_id}-{match[1]}'
		try:
			message = json.loads(path.read_bytes())
			if message['payload']['artifact_version'] != version or not (root / f'{version}.json').is_file():
				continue
			status_file = root / f'{version}.delivery.json'
			status = json.loads(status_file.read_bytes()) if status_file.is_file() else {'status': 'registered'}
			rows.append({'version': version, 'message': message, 'path': str(root / f'{version}.json'), **status})
		except (OSError, ValueError, KeyError, TypeError):
			continue
	return sorted(rows, key=lambda row: int(row['version'].rsplit('-', 1)[1]), reverse=True)


def _delivery_status(root, version, status, message_id):
	_atomic_write(root / f'{version}.delivery.json', _json_bytes({
		'status': status, 'message_id': message_id, 'updated_at': utc_now()}))


def _send(message, bootstrap_servers, *, topic=SCHEMA, kafka_options=None, timeout=15):
	"""Confirm delivery to broker, NOT processing by S1."""
	if not isinstance(bootstrap_servers, str) or not bootstrap_servers.strip():
		raise ValueError('Kafka bootstrap servers must be configured explicitly')
	if topic != SCHEMA and not re.fullmatch(r'ods\.[a-z0-9_]+\.[a-z0-9_]+', topic):
		raise ValueError('Invalid Kafka topic')
	try:
		from confluent_kafka import Producer
	except ImportError as error:
		raise RuntimeError('Install confluent-kafka in the A3 environment') from error
	options = {'bootstrap.servers': bootstrap_servers.strip(), 'acks': 'all', 'enable.idempotence': True,
		'delivery.timeout.ms': int(timeout * 1000)}
	if kafka_options:
		options.update(kafka_options)
	producer = Producer(options)
	deliveries = []
	def ack(error, record):
		deliveries.append(error)
	producer.produce(topic=topic, key=message['payload']['artifact_id'].encode('utf-8'),
		value=json.dumps(message, ensure_ascii=False, allow_nan=False).encode('utf-8'), callback=ack)
	remaining = producer.flush(timeout)
	if remaining or len(deliveries) != 1 or deliveries[0] is not None:
		reason = deliveries[0] if deliveries else 'delivery timeout'
		raise RuntimeError(f'Kafka did not confirm delivery: {reason}')
	return True


@traced('S1', 'ods.artifact.published')
@configuration_write
def send_announcement(registry_dir, version, bootstrap_servers, *, topic=SCHEMA, kafka_options=None, timeout=15):
	"""Republish registered content using a NEW message_id (idempotent artifact version)."""
	if not isinstance(version, str) or not re.fullmatch(r'[a-z0-9_-]+-[1-9][0-9]*', version):
		raise ValueError('Invalid version')
	root = _registry_dir(registry_dir)
	path = root / f'{version}.json'
	sidecar = root / f'{version}.announcement.json'
	original = json.loads(sidecar.read_text(encoding='utf-8'))
	payload = original.get('payload')
	if not isinstance(payload, dict) or payload.get('artifact_version') != version or not (payload.get('uri') == f'registry://{path.name}' or (str(payload.get('uri', '')).startswith(('http://', 'https://')) and str(payload['uri']).endswith('/zones/' + path.name))):
		raise ValueError('Invalid saved descriptor')
	data = path.read_bytes()
	if hashlib.sha256(data).hexdigest() != payload.get('hash_sha256'):
		raise ValueError('Immutable artifact SHA-256 mismatch')
	_check_artifact(json.loads(data), allow_empty=True)
	# Keep original descriptor values and valid_from; change only transport identity.
	message = {**original, 'message_id': str(uuid4()), 'published_at': utc_now()}
	with _registry_lock(root):
		_delivery_status(root, version, 'pending', message['message_id'])
		try:
			uri = payload['uri']
			if uri.startswith(('http://', 'https://')):
				base = uri.rsplit('/zones/', 1)[0]
				if is_local_url(base):
					raise ValueError('Registro local: anúncio Kafka bloqueado; implante na nuvem.')
				configured = os.getenv('A3_REGISTRY_BASE_URL', '').strip()
				if configured and normalize_base_url(configured) != normalize_base_url(base):
					raise ValueError('URI da versão pertence a outro endereço; registre uma nova versão.')
				if len(data) > MAX_BYTES:
					raise ValueError('ZONES excede 1.000.000 bytes, limite do S1.')
				verify_http_bytes(uri, payload['hash_sha256'])
			_send(message, bootstrap_servers, topic=topic, kafka_options=kafka_options, timeout=timeout)
		except Exception:
			_delivery_status(root, version, 'failed', message['message_id'])
			raise
		_delivery_status(root, version, 'broker_ack', message['message_id'])
	record('S1', topic, f'Anúncio {version} entregue ao Kafka; message_id={message["message_id"]}; aplicação não confirmada')
	return message


@traced('S1', 'Publicar ZONES')
@configuration_write
def publish_artifact(artifact, registry_dir, artifact_id=DEFAULT_ARTIFACT_ID,
		bootstrap_servers=None, *, topic=SCHEMA, kafka_options=None, timeout=15, base_url=None, min_version=1, allow_empty=False):
	result = register_artifact(artifact, registry_dir, artifact_id, base_url=base_url, min_version=min_version, allow_empty=allow_empty)
	if bootstrap_servers:
		message = send_announcement(registry_dir, result['version'], bootstrap_servers,
			topic=topic, kafka_options=kafka_options, timeout=timeout)
		result.update(message=message, announced=True)
	return result


def kafka_settings_from_env():
	"""Pass non-secret broker security configuration via environment variables."""
	allowed = {
		'A3_KAFKA_SECURITY_PROTOCOL': 'security.protocol',
		'A3_KAFKA_SASL_MECHANISM': 'sasl.mechanism',
		'A3_KAFKA_SASL_USERNAME': 'sasl.username',
		'A3_KAFKA_SASL_PASSWORD': 'sasl.password',
		'A3_KAFKA_SSL_CA_LOCATION': 'ssl.ca.location',
	}
	return {target: os.environ[source] for source, target in allowed.items() if os.environ.get(source)}
