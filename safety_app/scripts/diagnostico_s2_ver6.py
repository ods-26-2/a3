"""Read-only Kafka audit for the VER6 session exported on 2026-12-03.
Run inside A3 with: python -m scripts.diagnostico_s2_ver6 (explicit AUDIT_* env).
No production, consumer group subscription, commits or offset resets.
"""
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition, KafkaError
from services.kafka_config import get_kafka_bootstrap_servers
from services.s1_integration import kafka_settings_from_env

SESSION = os.getenv('AUDIT_SESSION_ID', '')
START = os.getenv('AUDIT_START_UTC', '')
END = os.getenv('AUDIT_END_UTC', '')
TOPICS = ('ods.s2.rules.command', 'ods.s2.rules.reply', 'ods.i2.tracks',
          'ods.s1.position', 'ods.s1.zone_transition', 'ods.s1.zone_occupancy',
          'ods.s2.entity', 'ods.s2.event')
MAX_RECORDS = 100000
TIMEOUT = 45

def timestamp_ms(s):
    return int(datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)

def emit(label, obj):
    print(label + ': ' + json.dumps(obj, ensure_ascii=False, default=str), flush=True)

def read_topic(consumer, topic, partitions, start, end, handle):
    keys = [TopicPartition(topic, p) for p in partitions]
    lo = consumer.offsets_for_times([TopicPartition(topic, p, start) for p in partitions], timeout=10)
    hi = consumer.offsets_for_times([TopicPartition(topic, p, end) for p in partitions], timeout=10)
    starts = {p.partition: p for p in lo}
    ends = {p.partition: p for p in hi}
    active = {}
    assignments = []
    for key in keys:
        p = key.partition
        low, high = consumer.get_watermark_offsets(key, timeout=10, cached=False)
        if starts[p].error or ends[p].error:
            raise RuntimeError(f'Offset lookup failed: {starts[p].error or ends[p].error}')
        first = high if starts[p].offset < 0 else max(low, starts[p].offset)
        last = high if ends[p].offset < 0 else min(high, ends[p].offset)
        if first < last:
            assignments.append(TopicPartition(topic, p, first))
            active[p] = last
    if not active:
        return {'scanned': 0, 'invalid_json': 0, 'completed': True, 'remaining_partitions': []}
    consumer.assign(assignments)
    count = invalid = 0
    deadline = monotonic() + TIMEOUT
    try:
        while active and count < MAX_RECORDS and monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            p = msg.partition()
            if p not in active:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF and msg.offset() >= active[p]:
                    del active[p]
                    consumer.pause([TopicPartition(topic, p)])
                    continue
                raise RuntimeError(str(msg.error()))
            if msg.offset() < active[p]:
                count += 1
                try:
                    data = json.loads(msg.value())
                    if not isinstance(data, dict):
                        raise ValueError('Not an object')
                except (TypeError, ValueError, UnicodeError):
                    invalid += 1
                else:
                    handle(topic, data, msg.timestamp()[1])
            if msg.offset() + 1 >= active[p]:
                del active[p]
                consumer.pause([TopicPartition(topic, p)])
    finally:
        consumer.unassign()
    return {'scanned': count, 'invalid_json': invalid, 'completed': not active,
            'remaining_partitions': sorted(active)}


def audit():
    if not SESSION or not START or not END:
        raise ValueError('Defina AUDIT_SESSION_ID, AUDIT_START_UTC e AUDIT_END_UTC.')
    broker = get_kafka_bootstrap_servers()
    if not broker:
        raise RuntimeError('A3 Kafka configuration missing')
    start, end = timestamp_ms(START), timestamp_ms(END)
    if end <= start:
        raise ValueError('AUDIT_END_UTC must be after AUDIT_START_UTC')
    consumer = Consumer({**kafka_settings_from_env(), 'bootstrap.servers': broker,
        'group.id': 'a3-readonly-audit-' + str(uuid4()), 'enable.auto.commit': False,
        'enable.auto.offset.store': False, 'allow.auto.create.topics': False,
        'enable.partition.eof': True, 'auto.offset.reset': 'error'})
    counts, classes, transitions, events, versions = (Counter() for _ in range(5))
    i2_tracks, s2_tracks, enter_tracks = set(), set(), set()
    positions = Counter()
    occupancy = defaultdict(list)
    rules_commands, rules_replies = [], []
    envelope_mismatch = Counter()
    def handle(topic, data, broker_ts):
        p = data.get('payload')
        if not isinstance(p, dict):
            envelope_mismatch[(topic, 'missing payload')] += 1
            return
        if topic == 'ods.s2.rules.command':
            rows = p.get('rules', [])
            rules_commands.append({'at': data.get('published_at'), 'broker_timestamp_ms': broker_ts,
                'producer': data.get('producer'), 'message_id': data.get('message_id'),
                'version': p.get('artifact_version'), 'rules': [
                    {k:r.get(k) for k in ('rule_id','event_type','zone_id','class','threshold','min_confidence','uncertain_below','min_duration_ms','debounce_ms')}
                    for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []})
            return
        if topic == 'ods.s2.rules.reply':
            rules_replies.append({'at': data.get('published_at'), 'broker_timestamp_ms': broker_ts,
                'producer': data.get('producer'), 'correlation_id': data.get('correlation_id'),
                'status': p.get('status'), 'applied_rule_ids': p.get('applied_rule_ids'),
                'error_code': p.get('error', {}).get('code') if isinstance(p.get('error'), dict) else None})
            return
        if data.get('session_id') != SESSION:
            return
        counts[topic] += 1
        versions[(topic, str(data.get('artifact_version')))] += 1
        expected = topic.split('.')[1].upper()
        if data.get('schema') != topic or data.get('producer') != expected:
            envelope_mismatch[(topic, 'schema/producer mismatch')] += 1
        source = data.get('source_id')
        if topic == 'ods.i2.tracks':
            for t in p.get('tracks') or []:
                if isinstance(t, dict):
                    classes[str(t.get('class'))] += 1
                    if t.get('track_id') is not None:
                        i2_tracks.add((str(source), str(t['track_id'])))
        elif topic == 'ods.s1.position':
            positions[(str(source), str(p.get('frame_index')))] += 1
        elif topic == 'ods.s1.zone_transition':
            transitions[(str(p.get('zone_id')), str(p.get('class')), str(p.get('transition')))] += 1
            if p.get('transition') == 'ENTER' and p.get('track_id') is not None:
                enter_tracks.add((str(source), str(p['track_id'])))
        elif topic == 'ods.s1.zone_occupancy':
            if isinstance(p.get('count'), int):
                occupancy[str(p.get('zone_id'))].append(p['count'])
        elif topic == 'ods.s2.entity':
            for e in p.get('entities') or []:
                if isinstance(e, dict):
                    for t in e.get('track_refs') or []:
                        if isinstance(t, dict) and t.get('track_id') is not None:
                            s2_tracks.add((str(t.get('source_id') or source), str(t['track_id'])))
        elif topic == 'ods.s2.event':
            events[(str(p.get('rule_id')),str(p.get('zone_id')),str(p.get('event_type')),str(p.get('status')),str(p.get('phase')))] += 1
    emit('WINDOW', {'session': SESSION, 'start_utc': START, 'end_utc': END,
                    'mode': 'read-only', 'note': 'Kafka record timestamp; rules before window not included'})
    complete = True
    try:
        meta = consumer.list_topics(timeout=10)
        for topic in TOPICS:
            try:
                t = meta.topics.get(topic)
                if t is None or t.error:
                    raise RuntimeError('Topic not visible or metadata error')
                result = read_topic(consumer, topic, sorted(t.partitions), start, end, handle)
                emit('READ ' + topic, result)
                complete &= result['completed'] and not result['invalid_json']
            except Exception as exc:
                complete = False
                emit('READ ERROR ' + topic, {'type': type(exc).__name__, 'detail': str(exc)})
    finally:
        consumer.close()
    emit('SESSION_COUNTS', {t: counts[t] for t in TOPICS[2:]})
    emit('ARTIFACT_VERSIONS', [[*key, n] for key, n in versions.items()])
    emit('I2_CLASSES', dict(classes))
    emit('S1_TRANSITIONS', [[*key, n] for key, n in transitions.items()])
    emit('S1_OCCUPANCY', {z: {'samples': len(v), 'min': min(v), 'max': max(v), 'first': v[0], 'last': v[-1]} for z,v in occupancy.items()})
    emit('IDENTITY_MATCH', {'distinct_i2_tracks': len(i2_tracks), 'distinct_s2_tracks': len(s2_tracks),
        'distinct_enter_tracks': len(enter_tracks), 'enter_tracks_seen_in_i2': len(enter_tracks & i2_tracks),
        'enter_tracks_seen_in_s2_entities': len(enter_tracks & s2_tracks),
        'note': 'Whole-window intersection, not evidence of recognition at ENTER time'})
    emit('S1_MULTIPLE_POSITION_MESSAGES_PER_FRAME', sum(n > 1 for n in positions.values()))
    emit('S2_EVENTS', [[*key, n] for key,n in events.items()])
    emit('RULE_COMMANDS', sorted(rules_commands, key=lambda r:r['broker_timestamp_ms']))
    emit('RULE_REPLIES', sorted(rules_replies, key=lambda r:r['broker_timestamp_ms']))
    emit('ENVELOPE_MISMATCH', [[*key,n] for key,n in envelope_mismatch.items()])
    emit('AUDIT_COMPLETE', bool(complete))
    if not complete:
        print('Incomplete read: zeros are not proof of absence.', flush=True)
    print('No Kafka messages published and no offsets committed.', flush=True)

if __name__ == '__main__':
    audit()
