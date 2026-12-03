"""Observe real I1 and I2 messages; discover source/classes and frame dimensions.

No writes to Kafka, no commits, no topic creation or I1 commands. The I2
contract does not expose image dimensions; only matching I1 metadata can
supply them. A maximum point_px is a coordinate, not the resolution.
"""
import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import time
from uuid import uuid4

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.local_env import read_settings, broker_from
from scripts.check_integration import kafka_options

I1 = 'ods.i1.detections'
I2 = 'ods.i2.tracks'
TOPICS = (I1, I2)
MAX_FRAMES = 50000
MAX_SESSIONS = 200


def valid_point(value):
    return isinstance(value, list) and len(value) == 2 and all(
        type(x) in (int, float) and math.isfinite(x) for x in value)


class Observation:
    def __init__(self):
        self.sessions = {}
        self.invalid = 0
        self.truncated = False
        self.frame_count = 0

    def ingest(self, topic, ev):
        if topic not in TOPICS or not isinstance(ev, dict):
            self.invalid += 1
            return
        p = ev.get('payload')
        source, session = ev.get('source_id'), ev.get('session_id')
        expected = 'I1' if topic == I1 else 'I2'
        if (ev.get('schema') != topic or ev.get('producer') != expected or not isinstance(p, dict)
                or not isinstance(source, str) or not source.strip()
                or not isinstance(session, str) or not session.strip()
                or type(p.get('frame_index')) is not int or p['frame_index'] < 0):
            self.invalid += 1
            return
        if topic == I1:
            width, height = p.get('image_width'), p.get('image_height')
            if type(width) is not int or width <= 0 or type(height) is not int or height <= 0 or not isinstance(p.get('detections'), list):
                self.invalid += 1
                return
        elif not isinstance(p.get('tracks'), list):
            self.invalid += 1
            return
        key = (source, session)
        if key not in self.sessions:
            if len(self.sessions) >= MAX_SESSIONS:
                self.truncated = True
                return
            self.sessions[key] = {'i1': {}, 'i2': set(), 'classes_i1': set(), 'classes_i2': set(),
                                  'versions_i1': set(), 'versions_i2': set(), 'point_max': [None, None],
                                  'i1_messages': 0, 'i2_messages': 0, 'dimension_conflict': False}
        row = self.sessions[key]
        side = 'i1' if topic == I1 else 'i2'
        row[side + '_messages'] += 1
        version = ev.get('artifact_version')
        if isinstance(version, str):
            row['versions_' + side].add(version)
        frame = p['frame_index']
        if frame not in row[side]:
            if self.frame_count >= MAX_FRAMES:
                self.truncated = True
                return
            self.frame_count += 1
        if topic == I1:
            dims = (width, height)
            if frame in row['i1'] and row['i1'][frame] != dims:
                row['dimension_conflict'] = True
            row['i1'][frame] = dims
            items = p['detections']
        else:
            row['i2'].add(frame)
            items = p['tracks']
        for item in items:
            if not isinstance(item, dict):
                continue
            cls = item.get('class')
            if isinstance(cls, str) and cls:
                row['classes_' + side].add(cls)
            if topic == I2 and valid_point(item.get('point_px')):
                for i, x in enumerate(item['point_px']):
                    old = row['point_max'][i]
                    row['point_max'][i] = x if old is None else max(old, x)

    def report(self):
        results = []
        for (source, session), row in sorted(self.sessions.items()):
            common = row['i1'].keys() & row['i2']
            matched_dims = sorted({row['i1'][f] for f in common})
            all_dims = sorted(set(row['i1'].values()))
            # Mixed sizes even outside the correlated sample need operator review.
            exact = (len(matched_dims) == len(all_dims) == 1 and not row['dimension_conflict'])
            results.append({'source_id': source, 'session_id': session,
                'mensagens_i1': row['i1_messages'], 'mensagens_i2': row['i2_messages'],
                'classes_i1': sorted(row['classes_i1']), 'classes_i2': sorted(row['classes_i2']),
                'versoes_i1': sorted(row['versions_i1']), 'versoes_i2': sorted(row['versions_i2']),
                'max_point_px': row['point_max'], 'quadros_correlacionados': len(common),
                'resolucoes_i1': [list(d) for d in all_dims],
                'resolucoes_correlacionadas': [list(d) for d in matched_dims],
                'resolucao_metadados_correlacionados': list(matched_dims[0]) if exact else None,
                'conflito_dimensoes': row['dimension_conflict'] or len(all_dims) > 1})
        return {'sessoes': results, 'mensagens_invalidas': self.invalid, 'amostra_truncada': self.truncated,
                'aviso': 'I2 preserva source_id/session_id/frame_index e classe do I1. A resolução vem dos metadados I1 de quadros correspondentes; max_point_px não é resolução. Confirme vídeo, fonte, classe e dimensões com INV-1/MOD-1. Sem rastros, não há classe I2 observada.'}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    settings = read_settings()
    parser.add_argument('--broker', default=broker_from(settings))
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--source-id', help='Filtro opcional; omita na descoberta inicial de câmeras.')
    parser.add_argument('--output', type=Path, help='Salva relatório JSON sem payloads completos.')
    args = parser.parse_args(argv)
    if not args.broker.strip() or not 1 <= args.seconds <= 300:
        parser.error('Configure broker e --seconds entre 1 e 300.')
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
    opts = {**kafka_options(), 'bootstrap.servers': args.broker.strip(), 'allow.auto.create.topics': False}
    consumer = None
    obs = Observation()
    try:
        metadata = AdminClient({**kafka_options(), 'bootstrap.servers': args.broker.strip()}).list_topics(timeout=8)
        missing = [t for t in TOPICS if t not in metadata.topics or metadata.topics[t].error]
        if missing:
            print('Tópicos ausentes/inacessíveis: ' + ', '.join(missing), file=sys.stderr)
            return 2
        consumer = Consumer({**opts, 'group.id': 'a3-diagnostico-i2-' + uuid4().hex,
                             'enable.auto.commit': False, 'enable.auto.offset.store': False})
        partitions = []
        # Snapshot high offsets before START. Explicit numeric offsets avoid a
        # race where OFFSET_END is resolved after the first new frame arrives.
        for topic in TOPICS:
            for index in metadata.topics[topic].partitions:
                tp = TopicPartition(topic, index)
                _, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
                partitions.append(TopicPartition(topic, index, high))
        if not partitions:
            print('Não há partições disponíveis.', file=sys.stderr)
            return 2
        consumer.assign(partitions)
        print(f'PRONTO: observando {args.seconds}s. Agora solicite START/hold do VER6 no outro terminal, se autorizado.', flush=True)
        deadline = time.monotonic() + args.seconds
        while time.monotonic() < deadline:
            msg = consumer.poll(min(0.5, max(0.0, deadline - time.monotonic())))
            if msg is None:
                continue
            if msg.error():
                print(f'Erro de consumo: {msg.error().code()}', file=sys.stderr)
                continue
            try:
                ev = json.loads(msg.value())
            except (ValueError, TypeError, UnicodeError):
                obs.invalid += 1
                continue
            if args.source_id and isinstance(ev, dict) and ev.get('source_id') != args.source_id:
                continue
            obs.ingest(msg.topic(), ev)
    except KeyboardInterrupt:
        print('Coleta interrompida; relatório parcial.', file=sys.stderr)
    except Exception as exc:
        print(f'Diagnóstico não confirmado: {type(exc).__name__}. Verifique broker, tópicos e rede.', file=sys.stderr)
        return 2
    finally:
        if consumer is not None:
            consumer.close()
    report = obs.report()
    report.update({'gerado_em': datetime.now(timezone.utc).isoformat(), 'fonte_filtrada': args.source_id})
    output = json.dumps(report, ensure_ascii=False, indent=2) + '\n'
    print(output)
    if args.output:
        args.output.write_text(output, encoding='utf-8')
        print(f'Relatório salvo em {args.output}')
    if not any(row['mensagens_i2'] for row in report['sessoes']):
        print('Sem mensagens I2 observadas. Não prova falha do I2; verifique fila e sessão ativa.')
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
