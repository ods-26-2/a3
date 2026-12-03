"""A3-only preflight and passive VER6 observation over existing interfaces."""
import hashlib
import json
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
from threading import Event, RLock, Thread
from time import monotonic
from urllib.request import urlopen
from uuid import uuid4

from services.logging_config import record, redact
from services.s1_integration import kafka_settings_from_env, registered_versions
from services.registry_contract import is_local_url, normalize_base_url, verify_http_bytes
from services.kafka_rpc import request_reply
from services.s3_alerts import build_alerts_query
from services.operational_readiness import operational_readiness
from services.video_reference import reference_frame
from services.artifact_http import registry_root
from services.zone_delivery import zones_delivery_mode
from services.live_configuration import risk_path, initial_risk_draft, load_live_risk_policy
from services.cloud_diagnostics import group_checks, output_checks, configured_groups

TOPICS = {
    'ods.session.started': 'Sessão', 'ods.p4.frame': 'P4', 'ods.i1.detections': 'I1',
    'ods.i2.tracks': 'I2', 'ods.i3.calibration': 'I3', 'ods.s1.position': 'S1',
    'ods.s1.zone_occupancy': 'S1', 'ods.s1.zone_transition': 'S1', 'ods.s2.event': 'S2',
    'ods.s2.entity': 'S2', 'ods.s3.alert': 'S3', 'ods.s4.clip': 'S4', 'ods.s5.zone_metrics': 'S5',
    'ods.s5.event_metrics': 'S5',
}
REQUEST_TOPICS = ('ods.i1.command', 'ods.artifact.published', 'ods.s3.alerts.query',
                  'ods.s3.alerts.reply', 'ods.s4.clip.query', 'ods.s4.clip.query.reply',
                  'ods.s5.metrics.query', 'ods.s5.metrics.reply', 'ods.s2.rules.command', 'ods.s2.rules.reply')


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def metadata(broker):
    if not broker:
        raise ValueError('Broker não configurado')
    from confluent_kafka.admin import AdminClient
    result = AdminClient({**kafka_settings_from_env(), 'bootstrap.servers': broker,
        'client.id': 'a3-diagnostic', 'socket.timeout.ms': 5000}).list_topics(timeout=5)
    if not result.brokers:
        raise RuntimeError('Sem metadados do cluster')
    return {name for name, value in result.topics.items() if not value.error}


def get_http(url, timeout=4):
    if not url.startswith(('http://', 'https://')):
        raise ValueError('URL HTTP não configurada')
    with urlopen(url, timeout=timeout) as response:
        data = response.read(4_000_001)
        if len(data) > 4_000_000:
            raise ValueError('Resposta excede 4 MB')
        return data


def s5_query():
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    fmt = lambda dt: dt.isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    return {'message_type': 'query', 'message_id': str(uuid4()), 'schema': 'ods.s5.metrics.query',
        'schema_version': '1.0', 'producer': 'A3', 'target': 'S5', 'published_at': timestamp(),
        'payload': {'metric': 'EVENT', 'period_start_at': fmt(now - timedelta(hours=1)),
                    'period_end_at': fmt(now), 'granularity': '1h', 'event_type': 'ZONE_ENTER'}}


def registry_check():
    from services.rules_sync import state
    from services.remote_zones import imported_content, local_mode
    entry = state().get('zones') or {}
    if entry.get('mode') == 'remote' and local_mode():
        imported_content(entry)
        return f"ZONES remota {entry['version']} importada; SHA-256 local válido; aplicação S1 ainda depende de evidência da sessão"
    if zones_delivery_mode() != 'http':
        return 'Modo não HTTP; teste HTTP não aplicável'
    root = registry_root()
    base = os.getenv('A3_REGISTRY_INTERNAL_URL') or os.getenv('A3_REGISTRY_BASE_URL', '')
    status = json.loads(get_http(base.rstrip('/') + '/healthz'))
    if status.get('status') != 'ok':
        raise RuntimeError('Registro não confirmou saúde')
    artifact_id = os.getenv('A3_S1_ARTIFACT_ID', 'zones-a3')
    rows = registered_versions(root, artifact_id)
    advertised = normalize_base_url(os.getenv('A3_REGISTRY_BASE_URL') or 'http://localhost:8502')
    local = is_local_url(advertised)
    if not local:
        status = json.loads(get_http(advertised + '/healthz'))
        if status.get('status') != 'ok':
            raise RuntimeError('URL anunciada não confirmou saúde')
    if not rows:
        return 'HTTP responde; nenhum ZONES registrado ainda; ' + ('modo local' if local else 'URL anunciada acessível pelo A3, não pelo S1 comprovadamente')
    desc = rows[0]['message']['payload']
    data = get_http(base.rstrip('/') + '/zones/' + desc['artifact_version'] + '.json')
    if hashlib.sha256(data).hexdigest() != desc['hash_sha256']:
        raise ValueError('SHA-256 divergente')
    if not local:
        expected = advertised + '/zones/' + desc['artifact_version'] + '.json'
        if desc['uri'] != expected:
            return f"Registro interno válido: {desc['artifact_version']}; versão de outro endereço, publique nova versão na VM atual"
        verify_http_bytes(expected, desc['hash_sha256'])
    return f"HTTP e SHA-256 válidos: {desc['artifact_version']}; acesso do S1 não comprovado"

def local_b6():
    root = Path(__file__).resolve().parents[1] / 'components'
    for folder, js in [('b6_zone_editor_frontend', 'b6_zone_editor.js'),
                       ('b6_video_player_frontend', 'b6_overlay_player.js'),
                       ('b6_alert_console_frontend', 'b6_alert_console.js')]:
        for name in ('index.html', 'bridge.js', js):
            if not (root / folder / name).is_file():
                raise FileNotFoundError(f'{folder}/{name}')
    return 'B6.1/B6.2/B6.3 arquivos presentes; renderização no navegador não testada'


def preflight(broker):
    rows = []
    def run(component, operation, fn):
        try:
            detail = fn()
            state = 'Verificado'
            record(component, operation, detail)
        except Exception as exc:
            detail = redact(f'{type(exc).__name__}: {exc}')
            state = 'Falha na verificação'
            record(component, operation, detail, 'WARNING')
        return {'Componente': component, 'Operação': operation, 'Estado': state, 'Detalhe': detail}
    def video():
        if not reference_frame():
            raise ValueError('VER6.mp4 ausente ou ilegível (consulte logs)')
        return 'Quadro local decodificado; não comprova arquivo na Jetson'
    def query(envelope, reply):
        payload = request_reply(envelope, envelope['schema'], reply, brokers=broker, timeout=8)
        return f"Resposta correlacionada; status={payload.get('status', 'não informado')} (não comprova pipeline)"
    def health():
        base = os.getenv('A3_S4_HTTP_BASE_URL', '').rstrip('/')
        if json.loads(get_http(base + '/healthz')).get('status') != 'ok':
            raise ValueError('Resposta de saúde inesperada')
        return 'HTTP responde; Kafka e buffer não comprovados'
    jobs = [('A3', 'Decodificar VER6.mp4', video),
            ('B6', 'Arquivos locais', local_b6), ('A3', 'Registro HTTP', registry_check),
            ('S3', 'ods.s3.alerts.query', lambda: query(build_alerts_query(limit=1), 'ods.s3.alerts.reply')),
            ('S4', 'GET /healthz', health), ('S4', 'GET /api/v1/buffer/stats', lambda: 'Buffer respondeu: ' + redact(get_http(os.getenv('A3_S4_HTTP_BASE_URL', '').rstrip('/') + '/api/v1/buffer/stats').decode())),
            ('S5', 'ods.s5.metrics.query', lambda: query(s5_query(), 'ods.s5.metrics.reply'))]
    try:
        available = metadata(broker)
        rows.append({'Componente': 'Kafka', 'Operação': 'Metadados', 'Estado': 'Verificado', 'Detalhe': f'{len(available)} tópicos visíveis'})
        record('Kafka', 'Metadados', f'{len(available)} tópicos visíveis')
    except Exception as exc:
        available = set()
        rows.append({'Componente': 'Kafka', 'Operação': 'Metadados', 'Estado': 'Falha na verificação', 'Detalhe': redact(exc)})
        record('Kafka', 'Metadados', exc, 'ERROR')
    # Separate matrix validation from operational activation (no invented policy).
    try:
        exists = risk_path().is_file()
        matrix = load_live_risk_policy() if exists else initial_risk_draft()
        state = 'Verificado' if exists else 'Aguardando confirmação'
        detail = f"{len(matrix['rules'])} regras válidas; " + ('política salva' if exists else 'matriz inicial preenchida, ainda não ativa')
        rows.append({'Componente': 'A3', 'Operação': 'Matriz de decisão', 'Estado': state, 'Detalhe': detail})
        errors = operational_readiness()
        rows.append({'Componente': 'A3', 'Operação': 'Prontidão operacional',
            'Estado': 'Configuração pendente' if errors else 'Verificado',
            'Detalhe': '; '.join(errors) if errors else 'Configuração válida; pipeline não comprovado'})
    except Exception as exc:
        rows.append({'Componente': 'A3', 'Operação': 'Matriz/prontidão', 'Estado': 'Falha na verificação', 'Detalhe': redact(exc)})
    try:
        from services.rules_sync import state as sync_state, check_zones, prepare, same_rules
        entry = check_zones()
        saved = sync_state(); info = saved.get('rules') or {}
        expected = prepare()
        known = saved['confirmed'].get(info.get('version'), {}).get('rules', [])
        confirmed = info.get('status') == 'CONFIRMED' and info.get('zones_revision') == entry['revision'] and same_rules(known, expected)
        rows.append({'Componente':'S2','Operação':'RULES locais / última resposta','Estado':'Confirmação registrada' if confirmed else 'Sincronização pendente', 'Detalhe':f'ZONES={entry["version"]}; RULES={info.get("version")}; status={info.get("status")}; regras propostas={len(expected)}. Estado remoto será revalidado antes do START.'})
    except Exception as exc:
        rows.append({'Componente':'S2','Operação':'RULES locais / última resposta','Estado':'Configuração pendente','Detalhe':redact(exc)})
    # Do not publish queries if their topics are absent/unverified (avoid autocreation).
    required = {'S3': {'ods.s3.alerts.query', 'ods.s3.alerts.reply'}, 'S5': {'ods.s5.metrics.query', 'ods.s5.metrics.reply'}}
    with ThreadPoolExecutor(max_workers=6) as executor:
        futures = []
        cloud = [executor.submit(group_checks, broker), executor.submit(output_checks, broker, available)] if available else []
        for c, op, fn in jobs:
            if c in required and not required[c] <= available:
                rows.append({'Componente': c, 'Operação': op, 'Estado': 'Não confirmado', 'Detalhe': 'Tópicos de consulta/resposta não visíveis'})
            else:
                futures.append(executor.submit(run, c, op, fn))
        rows.extend(f.result() for f in futures)
        for future in cloud:
            rows.extend(future.result())
    if not available:
        for c, group in configured_groups().items():
            rows.append({'Componente': c, 'Operação': 'Grupo consumidor Kafka', 'Estado': 'Não confirmado', 'Detalhe': f'Grupo={group}; metadados Kafka indisponíveis'})
    for c in ('P4', 'I1', 'I2', 'I3'):
        rows.append({'Componente': c, 'Operação': 'Estado remoto', 'Estado': 'Não confirmado', 'Detalhe': 'Sem consulta de saúde confirmada; observar durante simulação'})
    return rows, [{'Tópico': t, 'Metadados': 'Visível' if t in available else 'Não confirmado'} for t in sorted(set(TOPICS) | set(REQUEST_TOPICS))]


class Observation:
    """Observe new records only; do not consume A3's operational group."""
    def __init__(self, source='VER6'):
        self.source = source
        self.lock = RLock()
        self.sessions = set()
        self.events = set()
        self.rows = {}
        self.samples = {}
        self.occupancy = {}
        self.transitions = {}
        self.event_counts = {}

    def ingest(self, topic, message):
        if topic not in TOPICS or not isinstance(message, dict) or message.get('schema') != topic or not isinstance(message.get('payload'), dict):
            return False
        p = message['payload']; sid = message.get('session_id')
        if message.get('producer') != TOPICS[topic] and topic != 'ods.session.started':
            return False
        sources = [message.get('source_id')]
        for key in ('source_ids', 'sources'):
            values = p.get(key)
            if isinstance(values, list):
                sources += [v if isinstance(v, str) else v.get('source_id') if isinstance(v, dict) else None for v in values]
        eid = p.get('event_id')
        with self.lock:
            direct = self.source in sources
            if not direct and any(isinstance(x, str) and x for x in sources):
                return False
            if not direct and not (isinstance(sid, str) and sid in self.sessions) and not (isinstance(eid, str) and eid in self.events):
                return False
            if direct and isinstance(sid, str) and len(self.sessions) < 1000:
                self.sessions.add(sid)
            if isinstance(eid, str) and topic == 'ods.s2.event' and len(self.events) < 10000:
                self.events.add(eid)
            row_key = (topic, sid, message.get('source_id'), message.get('artifact_version'))
            prior = self.rows.get(row_key, {})
            self.rows[row_key] = {'Tópico': topic, 'Componente': TOPICS[topic], 'Última recepção UTC': timestamp(),
                'Mensagens': prior.get('Mensagens', 0) + 1, 'source_id': message.get('source_id'),
                'session_id': sid, 'artifact_version': message.get('artifact_version'), 'last_seen': monotonic()}
            if topic == 'ods.s1.zone_occupancy' and type(p.get('count')) is int:
                key = (sid, message.get('artifact_version'), p.get('zone_id'))
                count = p['count']; stats = self.occupancy.setdefault(key, {'min':count,'max':count,'samples':0})
                stats.update(min=min(stats['min'], count), max=max(stats['max'],count), samples=stats['samples']+1)
            if topic == 'ods.s1.zone_transition':
                key = (sid, message.get('artifact_version'), p.get('zone_id'), p.get('class'), p.get('transition'))
                self.transitions[key] = self.transitions.get(key, 0)+1
            if topic == 'ods.s2.event':
                key = (sid, message.get('artifact_version'), p.get('rule_id'), p.get('event_type'), p.get('phase'))
                self.event_counts[key] = self.event_counts.get(key, 0)+1
            # Only metadata in UI; no raw person IDs, recipients, credentials or media URLs.
            self.samples[topic] = {k: message.get(k) for k in ('schema', 'producer', 'message_id', 'correlation_id', 'source_id', 'session_id', 'artifact_version', 'captured_at', 'published_at')}
            self.samples[topic]['payload_keys'] = sorted(p.keys())
            for key in ('frame_index', 'image_width', 'image_height', 'zone_id', 'count', 'event_type', 'status', 'phase'):
                if key in p and isinstance(p[key], (str, int, float, bool)):
                    self.samples[topic][key] = p[key]
            if not prior:
                record(TOPICS[topic], topic, f'Primeira evidência correlacionada à fonte {self.source}; session_id={sid}')
        return True

    def evidence(self):
        with self.lock:
            return {'occupancy': [{'session_id':k[0],'artifact_version':k[1],'zone_id':k[2],**v} for k,v in self.occupancy.items()],
                'transitions': [{'session_id':k[0],'artifact_version':k[1],'zone_id':k[2],'class':k[3],'transition':k[4],'count':v} for k,v in self.transitions.items()],
                'events': [{'session_id':k[0],'artifact_version':k[1],'rule_id':k[2],'event_type':k[3],'phase':k[4],'count':v} for k,v in self.event_counts.items()]}

    def snapshot(self):
        with self.lock:
            return [{**{k:v for k,v in row.items() if k != 'last_seen'}, 'Idade (s)': round(monotonic()-row['last_seen'],1)} for row in self.rows.values()], dict(self.samples)


class RuntimeObserver:
    def __init__(self, broker, source):
        self.broker = broker; self.source = source
        self.observation = Observation(source)
        self.stop_event = Event(); self.ready = Event(); self.thread = None; self.error = None
        self.drain_thread = None

    def start(self):
        if self.thread and self.thread.is_alive():
            raise RuntimeError('Observador já ativo')
        self.observation = Observation(self.source)
        self.stop_event = Event(); self.ready.clear(); self.error = None
        self.thread = Thread(target=self._run, daemon=True, name='a3-debug-consumer'); self.thread.start()
        if not self.ready.wait(10):
            self.stop(); raise TimeoutError('Observador: sem atribuição Kafka em 10 s')
        if self.error:
            raise RuntimeError(self.error)

    def drain(self, seconds):
        # Runs even when the operator navigates away. Captures THIS stop event;
        # a new observation cannot be stopped by an older drain worker.
        event = self.stop_event
        thread = self.thread
        if self.drain_thread and self.drain_thread.is_alive():
            return
        def finish():
            event.wait(seconds)
            event.set()
            if thread and thread.is_alive():
                thread.join(2)
        self.drain_thread = Thread(target=finish, daemon=True, name='a3-observer-drain')
        self.drain_thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            self.thread.join(2)

    def _run(self):
        consumer = None
        try:
            from confluent_kafka import Consumer
            topics = sorted(set(TOPICS) & metadata(self.broker))
            if not topics:
                raise RuntimeError('Nenhum tópico de observação visível')
            consumer = Consumer({**kafka_settings_from_env(), 'bootstrap.servers': self.broker,
                'group.id': 'a3-debug-' + str(uuid4()), 'auto.offset.reset': 'latest',
                'enable.auto.commit': False, 'allow.auto.create.topics': False})
            consumer.subscribe(topics)
            while not self.stop_event.is_set():
                msg = consumer.poll(0.5)
                if consumer.assignment(): self.ready.set()
                if msg is None: continue
                if msg.error():
                    record('Kafka', 'Observador', msg.error(), 'WARNING'); continue
                try:
                    data = json.loads(msg.value())
                    if not isinstance(data, dict) or data.get('schema') != msg.topic() or not isinstance(data.get('payload'), dict):
                        raise ValueError('Envelope ou schema incompatível com tópico')
                    self.observation.ingest(msg.topic(), data)
                except (ValueError, TypeError, UnicodeDecodeError) as exc:
                    record(TOPICS.get(msg.topic(), 'Kafka'), msg.topic(), exc, 'WARNING')
        except Exception as exc:
            self.error = redact(f'{type(exc).__name__}: {exc}')
            record('Kafka', 'Observador', self.error, 'ERROR')
        finally:
            self.ready.set()
            if consumer: consumer.close()


def query_zone_metrics(broker, zone_id, start, end, granularity='1m'):
    from services.zones import load_zones
    if zone_id not in {z['zone_id'] for z in load_zones()}:
        raise ValueError('Zona não pertence ao A3.')
    if start >= end:
        raise ValueError('Intervalo inválido.')
    cmd = s5_query()
    cmd['payload'] = {'metric':'ZONE', 'zone_id':zone_id, 'period_start_at':start,
                      'period_end_at':end, 'granularity':granularity}
    reply = request_reply(cmd, cmd['schema'], reply_topic='ods.s5.metrics.reply', brokers=broker)
    if reply.get('status') != 'OK' or not isinstance(reply.get('series'), list):
        raise RuntimeError(f'S5 não confirmou a consulta: {reply}')
    return [x for x in reply['series'] if isinstance(x, dict) and x.get('zone_id') == zone_id]
