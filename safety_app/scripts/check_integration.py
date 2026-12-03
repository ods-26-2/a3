"""Read-only, bounded inspection of Kafka and the S4 HTTP health endpoint.

Does not publish, create topics, use the A3 consumer group or commit offsets.
Run BEFORE requesting I1 in a separate terminal. Counts are observations, not E2E proof.
"""
import argparse
from collections import Counter
import json
import sys
from pathlib import Path
import time
from urllib.request import urlopen
from uuid import uuid4

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.local_env import read_settings, broker_from

TOPICS = (
    'ods.i1.command', 'ods.i1.detections', 'ods.i2.tracks',
    'ods.s1.position', 'ods.s1.zone_transition', 'ods.s1.zone_occupancy',
    'ods.s2.rules.command', 'ods.s2.rules.reply', 'ods.s2.entity', 'ods.s2.event',
    'ods.s3.alert', 'ods.s3.alert.command', 'ods.s3.alert.reply',
    'ods.s3.alert_action.command', 'ods.s3.alert_action.reply',
    'ods.s3.alerts.query', 'ods.s3.alerts.reply',
    'ods.s4.clip', 'ods.s4.clip.query', 'ods.s4.clip.query.reply',
    'ods.artifact.published',
)
OBSERVE = ('ods.i1.detections', 'ods.i2.tracks', 'ods.s1.position',
           'ods.s1.zone_transition', 'ods.s1.zone_occupancy', 'ods.s2.entity',
           'ods.s2.event', 'ods.s3.alert', 'ods.s4.clip')


def source_ids(event):
    if not isinstance(event, dict):
        return set()
    payload = event.get('payload')
    payload = payload if isinstance(payload, dict) else {}
    result = set()
    direct = event.get('source_id')
    if isinstance(direct, str) and direct:
        result.add(direct)
    values = payload.get('source_ids')
    if isinstance(values, list):
        result.update(v for v in values if isinstance(v, str) and v)
    return result


def classes(event):
    payload = event.get('payload') or {}
    if not isinstance(payload, dict):
        return set()
    result = {payload['class']} if isinstance(payload.get('class'), str) else set()
    for key in ('detections', 'tracks', 'entities'):
        items = payload.get(key)
        if isinstance(items, list):
            result.update(item['class'] for item in items if isinstance(item, dict) and isinstance(item.get('class'), str))
    return result


def kafka_options():
    names = {'SECURITY_PROTOCOL': 'security.protocol', 'SASL_MECHANISM': 'sasl.mechanism',
             'SASL_USERNAME': 'sasl.username', 'SASL_PASSWORD': 'sasl.password',
             'SSL_CA_LOCATION': 'ssl.ca.location'}
    settings = read_settings()
    return {key: settings['A3_KAFKA_' + name] for name, key in names.items()
            if settings.get('A3_KAFKA_' + name)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    settings = read_settings()
    p.add_argument('--broker', default=broker_from(settings))
    p.add_argument('--source-id', default=settings.get('A3_SOURCE_ID', 'VER6'))
    p.add_argument('--s4-url', default=settings.get('A3_S4_HTTP_BASE_URL', ''))
    p.add_argument('--seconds', type=int, default=30)
    p.add_argument('--zones-version', default=settings.get('A3_ZONES_NEXT_VERSION', ''),
        help='Versão ZONES esperada; não prova que S1 a aplicou.')
    p.add_argument('--output', type=Path, help='Salvar resumo JSON, sem payloads completos.')
    args = p.parse_args()
    if not args.broker or not 1 <= args.seconds <= 300:
        p.error('Informe o broker e --seconds entre 1 e 300.')
    if args.s4_url:
        try:
            with urlopen(args.s4_url.rstrip('/') + '/healthz', timeout=5) as response:
                print(f'S4 /healthz HTTP {response.status} (nao comprova clipe real).', flush=True)
        except Exception as exc:
            print(f'S4 /healthz indisponivel ({type(exc).__name__}).', flush=True)
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
    options = {**kafka_options(), 'bootstrap.servers': args.broker, 'allow.auto.create.topics': False}
    try:
        metadata = AdminClient({**kafka_options(), 'bootstrap.servers': args.broker}).list_topics(timeout=8)
    except Exception as exc:
        print(f'Falha de metadados Kafka: {type(exc).__name__}. Confira rede e broker.')
        return 2
    available = {name for name in TOPICS if name in metadata.topics and not metadata.topics[name].error}
    for name in TOPICS:
        print(f'{"OK" if name in available else "AUSENTE/INACESSIVEL"}: {name}', flush=True)
    partitions = [TopicPartition(name, idx) for name in OBSERVE if name in available
                  for idx in metadata.topics[name].partitions]
    if not partitions:
        return 2
    consumer = Consumer({**options, 'group.id': 'a3-diagnostico-' + uuid4().hex,
                         'enable.auto.commit': False, 'enable.auto.offset.store': False})
    total, matching, unknown, invalid = Counter(), Counter(), Counter(), Counter()
    seen_sources, target_classes, versions = {}, {}, {}
    zone_ids, sessions, event_ids = {}, {}, {}
    expected_zones = Counter()
    observed_event_ids, observed_related = set(), []
    try:
        offsets = []
        for tp in partitions:
            _, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
            offsets.append(TopicPartition(tp.topic, tp.partition, high))
        consumer.assign(offsets)
        print(f'PRONTO: observando novas mensagens por {args.seconds}s. Fonte esperada: {args.source_id}', flush=True)
        deadline = time.monotonic() + args.seconds
        while time.monotonic() < deadline:
            msg = consumer.poll(min(0.5, max(0.0, deadline - time.monotonic())))
            if msg is None:
                continue
            if msg.error():
                print(f'Erro de consumo: {msg.error().code()}')
                continue
            topic = msg.topic()
            total[topic] += 1
            try:
                ev = json.loads(msg.value())
                if not isinstance(ev, dict) or not isinstance(ev.get('payload'), dict):
                    raise ValueError('envelope')
            except (ValueError, TypeError, UnicodeError):
                invalid[topic] += 1
                continue
            sources = source_ids(ev)
            seen_sources.setdefault(topic, set()).update(sources)
            if not sources:
                unknown[topic] += 1
            payload = ev['payload']
            eid = payload.get('event_id')
            if args.source_id in sources:
                matching[topic] += 1
                target_classes.setdefault(topic, set()).update(classes(ev))
                version = ev.get('artifact_version')
                if isinstance(version, str):
                    versions.setdefault(topic, set()).add(version)
                if topic.startswith('ods.s1.') and args.zones_version and version == args.zones_version:
                    expected_zones[topic] += 1
                for field, mapping, value in [('session_id', sessions, ev.get('session_id')),
                        ('zone_id', zone_ids, payload.get('zone_id')), ('event_id', event_ids, eid)]:
                    if isinstance(value, str):
                        bucket = mapping.setdefault(topic, set())
                        if len(bucket) < 100:
                            bucket.add(value)
                if topic == 'ods.s2.event' and isinstance(eid, str):
                    observed_event_ids.add(eid)
            if topic in ('ods.s3.alert', 'ods.s4.clip') and isinstance(eid, str):
                observed_related.append((topic, eid))
    except KeyboardInterrupt:
        print('Coleta interrompida; resumo parcial.')
    except Exception as exc:
        print(f'Diagnóstico não confirmado: {type(exc).__name__}. Confira broker e rede.')
        return 2
    finally:
        consumer.close()
    linked = Counter(topic for topic, eid in observed_related if eid in observed_event_ids)
    rows = []
    for topic in OBSERVE:
        row = {'topic': topic, 'mensagens': total[topic], 'fonte_esperada': matching[topic],
                          'sem_fonte': unknown[topic], 'invalidas': invalid[topic],
                          'fontes': sorted(seen_sources.get(topic, set())),
                          'classes_fonte_esperada': sorted(target_classes.get(topic, set())),
                          'versoes_fonte_esperada': sorted(versions.get(topic, set())),
                          'sessoes_amostra': sorted(sessions.get(topic, set())),
                          'zone_ids_amostra': sorted(zone_ids.get(topic, set())),
                          'event_ids_amostra': sorted(event_ids.get(topic, set())),
                          'versao_zones_esperada_observada': expected_zones[topic],
                          'relacionados_a_eventos_s2_observados': linked[topic]}
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False))
    if args.output:
        report = {'fonte_esperada': args.source_id, 'versao_zones_esperada': args.zones_version,
                  'segundos': args.seconds, 'topicos_disponiveis': sorted(available), 'resultados': rows,
                  'aviso': 'Amostra passiva de Kafka; não comprova aplicação no A3 ou causalidade E2E.'}
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print(f'Relatório salvo em {args.output}')
    print('Zero mensagens nao prova falha: a janela pode nao ter eventos. S3/S4 sem fonte exigem correlacao por event_id. Nenhum dado foi publicado.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
