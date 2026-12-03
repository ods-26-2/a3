"""Read-only Kafka diagnostics for the documented S1/S2 cloud consumers.

A group member is evidence of Kafka connectivity, not proof of a healthy
process or of VER6 processing. Topic offset movement is cluster-wide and
cannot identify the producing instance. No consumer joins, commits or writes.
"""
import os
from time import monotonic, sleep

from services.logging_config import record, redact
from services.s1_integration import kafka_settings_from_env

GROUP_DEFAULTS = {'S1': ('A3_S1_KAFKA_GROUP_ID', 'S1-zonas-a3'),
                  'S2': ('A3_S2_KAFKA_GROUP_ID', 'ods-s2-consumer')}
INPUTS = {'S1': {'ods.i2.tracks', 'ods.i3.calibration', 'ods.session.started', 'ods.artifact.published'},
          'S2': {'ods.i2.tracks', 'ods.i9.ppe_compliance', 'ods.s1.position',
                 'ods.s1.zone_transition', 'ods.s1.zone_occupancy', 'ods.session.started', 'ods.s2.rules.command', 'ods.artifact.published', 'ods.p6.replay.state'}}
OUTPUTS = {'S1': {'ods.s1.position', 'ods.s1.zone_transition', 'ods.s1.zone_occupancy'},
           'S2': {'ods.s2.entity', 'ods.s2.event', 'ods.s2.rules.reply'}}
TIMEOUT = 5


def configured_groups():
    return {component: os.getenv(env, '').strip() or default
            for component, (env, default) in GROUP_DEFAULTS.items()}


def admin_client(broker):
    from confluent_kafka.admin import AdminClient
    return AdminClient({**kafka_settings_from_env(), 'bootstrap.servers': broker,
                        'client.id': 'a3-cloud-diagnostic', 'socket.timeout.ms': TIMEOUT * 1000})


def row(component, operation, state, detail):
    detail = redact(detail)
    record(component, operation, f'{state}: {detail}')
    return {'Componente': component, 'Operação': operation, 'Estado': state, 'Detalhe': detail}


def group_row(component, group_id, description):
    state = getattr(description.state, 'name', str(description.state)).upper()
    members = description.members or []
    partitions = [p for member in members for p in
                  (getattr(member.assignment, 'topic_partitions', None) or [])]
    topics = {p.topic for p in partitions}
    detail = (f'Grupo={group_id}; estado Kafka={state}; membros={len(members)}; '
              f'partições atribuídas={len(partitions)}; tópicos={", ".join(sorted(topics)) or "nenhum"}. ')
    if members and state == 'STABLE' and topics & INPUTS[component]:
        status = 'Online (Kafka)'
        detail += 'Consumidor conectado com entrada esperada; processamento VER6 não comprovado.'
    elif members and state not in ('EMPTY', 'DEAD', 'UNKNOWN') and state != 'STABLE':
        status = 'Conectado (transição)'
        detail += 'Há membros no grupo; atribuição estável ainda não comprovada.'
    elif not members and state in ('EMPTY', 'DEAD'):
        status = 'Sem consumidor ativo'
        detail += 'Nenhum membro neste grupo; não comprova que a VM esteja desligada.'
    else:
        status = 'Não confirmado'
        detail += 'Sem evidência suficiente de atribuição esperada ou estado estável.'
    return row(component, 'Grupo consumidor Kafka', status, detail)


def group_checks(broker, *, factory=admin_client):
    groups = configured_groups()
    operation = 'Grupo consumidor Kafka'
    if len(set(groups.values())) != len(groups):
        return [row(c, operation, 'Não confirmado', 'IDs de grupo S1/S2 iguais; não é possível distinguir os componentes.') for c in groups]
    try:
        futures = factory(broker).describe_consumer_groups(list(groups.values()), request_timeout=TIMEOUT)
    except Exception as exc:
        return [row(c, operation, 'Não confirmado', f'Grupo={g}; consulta administrativa indisponível: {exc}') for c, g in groups.items()]
    deadline = monotonic() + TIMEOUT + 1
    rows = []
    for component, group_id in groups.items():
        try:
            description = futures[group_id].result(timeout=max(0, deadline - monotonic()))
            rows.append(group_row(component, group_id, description))
        except Exception as exc:
            rows.append(row(component, operation, 'Não confirmado',
                f'Grupo={group_id}; consulta sem confirmação: {type(exc).__name__}: {exc!s}. '
                'Verifique permissões, conectividade ou ID efetivamente implantado; não implica serviço offline.'))
    return rows


def _end_offsets(admin, partitions):
    from confluent_kafka.admin import OffsetSpec
    futures = admin.list_offsets({p: OffsetSpec.latest() for p in partitions}, request_timeout=TIMEOUT)
    deadline = monotonic() + TIMEOUT + 1
    offsets = {}
    for partition, future in futures.items():
        result = future.result(timeout=max(0, deadline - monotonic()))
        if result.offset < 0:
            raise ValueError(f'Offset indisponível para {partition.topic}/{partition.partition}')
        offsets[(partition.topic, partition.partition)] = result.offset
    return offsets


def output_checks(broker, visible, *, factory=admin_client, interval=2):
    """Two bounded, non-mutating offset snapshots; no reading of payloads."""
    operation = 'Atividade dos tópicos de saída'
    rows = []
    selected = {c: topics & visible for c, topics in OUTPUTS.items()}
    if not any(selected.values()):
        return [row(c, operation, 'Não confirmado', 'Tópicos de saída não visíveis.') for c in OUTPUTS]
    try:
        from confluent_kafka import TopicPartition
        admin = factory(broker)
        metadata = admin.list_topics(timeout=TIMEOUT)
        partitions = [TopicPartition(t, p) for t in sorted(set().union(*selected.values()))
                      if t in metadata.topics and not metadata.topics[t].error
                      for p, info in metadata.topics[t].partitions.items() if not info.error]
        if not partitions:
            raise ValueError('Nenhuma partição de saída acessível')
        before = _end_offsets(admin, partitions)
        sleep(interval)
        after = _end_offsets(admin, partitions)
    except Exception as exc:
        return [row(c, operation, 'Não confirmado', f'Consulta de offsets indisponível: {exc}') for c in OUTPUTS]
    for component, topics in selected.items():
        keys = {key for key in before if key[0] in topics}
        if not keys or keys - after.keys() or any(after[k] < before[k] for k in keys):
            rows.append(row(component, operation, 'Não confirmado', 'Amostras de offsets incompletas ou inconsistentes.'))
            continue
        deltas = {topic: sum(after[k] - before[k] for k in keys if k[0] == topic) for topic in sorted({k[0] for k in keys})}
        detail = '; '.join(f'{t}: +{n}' for t, n in deltas.items())
        missing = OUTPUTS[component] - deltas.keys()
        if missing:
            detail += '; não amostrados: ' + ', '.join(sorted(missing))
        status = 'Atividade observada' if any(deltas.values()) else 'Sem atividade observada'
        rows.append(row(component, operation, status, detail +
            f'. Intervalo nominal de {interval}s entre amostras; avanço de offsets não identifica produtor, aplicação ou VER6. Ausência de avanço não implica offline.'))
    return rows
