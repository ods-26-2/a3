"""Reuse an existing S1 configuration without announcing a local registry.
Only bounded, explicitly requested reads; raw bytes and identity are preserved.
"""
import hashlib
import json
import os
import re
from pathlib import Path
from time import monotonic
from uuid import uuid4

from services.registry_contract import MAX_BYTES, normalize_base_url, is_local_url, verify_http_bytes
from services.s1_integration import _check_artifact, _atomic_write, kafka_settings_from_env, utc_now
from services.zones import validate_zones, load_zones, _write_zones
from services.run_guard import configuration_write
from services.zone_monitoring import validate_monitoring


def local_mode():
    return is_local_url(os.getenv('A3_REGISTRY_BASE_URL', 'http://localhost:8502'))


def validate_descriptor(message):
    p = message.get('payload', {})
    aid = os.getenv('A3_S1_ARTIFACT_ID', 'zones-a3')
    if (message.get('schema') != 'ods.artifact.published' or message.get('producer') != 'A3'
            or message.get('message_type') != 'event' or p.get('owner') != 'A3'
            or p.get('kind') != 'ZONES' or p.get('artifact_id') != aid
            or not re.fullmatch(re.escape(aid) + r'-[1-9][0-9]*', str(p.get('artifact_version', '')))
            or not re.fullmatch('[a-fA-F0-9]{64}', str(p.get('hash_sha256', '')))):
        raise ValueError('Anúncio ZONES A3 inválido.')
    return p


def read_tail(broker, topic, *, limit=5000, seconds=12):
    """Read fixed per-partition tails; no subscribe, commits, writes or topic creation."""
    from confluent_kafka import Consumer, TopicPartition
    if not broker:
        raise ValueError('Configure Kafka.')
    c = Consumer({**kafka_settings_from_env(), 'bootstrap.servers': broker,
                  'group.id': 'a3-import-readonly-' + str(uuid4()), 'enable.auto.commit': False,
                  'enable.auto.offset.store': False, 'allow.auto.create.topics': False,
                  'enable.partition.eof': True})
    rows = []; partial = False
    deadline = monotonic() + seconds
    try:
        md = c.list_topics(topic, timeout=min(5, seconds)).topics.get(topic)
        if md is None or md.error:
            raise RuntimeError(f'Tópico indisponível: {topic}')
        starts = []; ends = {}
        for partition in md.partitions:
            if monotonic() >= deadline:
                raise TimeoutError('Tempo limite ao consultar partições.')
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, partition), timeout=max(.1, min(3, deadline-monotonic())))
            start = max(lo, hi-limit)
            partial |= start > lo or lo > 0
            if start < hi:
                starts.append(TopicPartition(topic, partition, start)); ends[partition] = hi
        if starts:
            c.assign(starts)
            while ends and monotonic() < deadline:
                msg = c.poll(.2)
                if msg is None:
                    continue
                part = msg.partition()
                if part not in ends:
                    continue
                if msg.error():
                    from confluent_kafka import KafkaError
                    if msg.error().code() == KafkaError._PARTITION_EOF and msg.offset() >= ends[part]:
                        ends.pop(part)
                    elif msg.error().code() != KafkaError._PARTITION_EOF:
                        raise RuntimeError(str(msg.error()))
                    continue
                if msg.offset() < ends[part]:
                    try:
                        item = json.loads(msg.value())
                        if isinstance(item, dict): rows.append(item)
                    except (TypeError, ValueError, UnicodeDecodeError):
                        pass
                if msg.offset()+1 >= ends[part]: ends.pop(part)
        return rows, partial or bool(ends)
    finally:
        c.close()


def discover(broker, *, require_rules_history=False):
    """Retained evidence, not proof of current S1 or S2 state."""
    rows, partial = read_tail(broker, 'ods.artifact.published')
    descriptors = {}
    for row in rows:
        try: p = validate_descriptor(row)
        except (ValueError, TypeError, AttributeError): continue
        version = p['artifact_version']
        if version in descriptors and descriptors[version]['payload']['hash_sha256'].lower() != p['hash_sha256'].lower():
            raise ValueError(f'Anúncios conflitantes para {version}.')
        descriptors[version] = row
    floor = 1; notes = []
    try:
        commands, incomplete = read_tail(broker, 'ods.s2.rules.command')
        for m in commands:
            if m.get('producer') == 'A3' and isinstance(m.get('payload'), dict):
                v = re.fullmatch(r'rules-a3-([1-9][0-9]*)', str(m['payload'].get('artifact_version','')))
                if v: floor = max(floor, int(v[1])+1)
        if incomplete: notes.append('Histórico RULES parcial; confirme numeração com operador S2.')
    except Exception as exc:
        if require_rules_history:
            raise RuntimeError(f'Não foi possível consultar histórico RULES: {exc}') from exc
        notes.append(f'Histórico RULES indisponível: {type(exc).__name__}.')
    try:
        positions, incomplete = read_tail(broker, 'ods.s1.position', limit=300)
        observed = sorted({m.get('artifact_version') for m in positions if m.get('producer') == 'S1'
            and m.get('source_id') == os.getenv('A3_SOURCE_ID','VER6') and isinstance(m.get('artifact_version'),str)})
    except Exception as exc:
        observed = []; notes.append(f'Evidência S1 indisponível: {type(exc).__name__}.')
    if partial: notes.append('Histórico de anúncios parcial; versões antigas podem não aparecer.')
    return {'descriptors': descriptors, 'rules_floor': floor, 'observed': observed, 'notes': notes}


def download_descriptor(message, approved_origin):
    p = validate_descriptor(message)
    base = normalize_base_url(approved_origin)
    if is_local_url(base): raise ValueError('Informe o endereço remoto autorizado, não localhost.')
    # Only the exact A3 registry path, no redirects, credentials, query or arbitrary URI.
    expected = base + '/zones/' + p['artifact_version'] + '.json'
    if p.get('uri') != expected:
        raise ValueError('URI anunciada não coincide com o registro autorizado. Use a cópia JSON e SHA-256 do S1.')
    return verify_http_bytes(expected, p['hash_sha256'].lower())


def decode_zones(raw, version, sha, width, height):
    aid = os.getenv('A3_S1_ARTIFACT_ID','zones-a3')
    if not re.fullmatch(re.escape(aid)+r'-[1-9][0-9]*', version): raise ValueError('Versão ZONES inválida.')
    if len(raw) > MAX_BYTES or hashlib.sha256(raw).hexdigest() != sha.lower():
        raise ValueError('SHA-256 divergente ou JSON maior que 1 MB.')
    if any(type(n) is not int or n <= 0 for n in (width,height)):
        raise ValueError('Informe resolução real positiva.')
    content = json.loads(raw); _check_artifact(content)
    if content['source_ids'] != [os.getenv('A3_SOURCE_ID','VER6')]: raise ValueError('Fonte do artefato diferente da fonte A3.')
    zones = []
    for z in content['zones']:
        if not re.fullmatch(r'[a-zA-Z0-9_-]+', z['zone_id']): raise ValueError('zone_id não suportado pelo A3.')
        if any(not (0<=x<=width and 0<=y<=height) for x,y in z['polygon']): raise ValueError('Polígono fora da resolução informada.')
        # No invented risk, dwell or zero occupancy. These are not in ZONES.
        zones.append({'zone_id': z['zone_id'], 'name':z['name'], 'type':'',
                      'points':[{'x':x/width,'y':y/height} for x,y in z['polygon']]})
    validate_zones(zones)
    return content,zones


def cache_dir():
    from services.rules_sync import registry_path
    return registry_path() / 'imported_zones'


@configuration_write
def import_zones(raw, version, sha, width, height, *, expected_zones, rules_floor=1, descriptor=None):
    from services import rules_sync as rs
    if not local_mode(): raise ValueError('Importação de configuração remota disponível somente em modo local.')
    if load_zones() != expected_zones: raise ValueError('Zonas alteradas durante a importação; recarregue.')
    if descriptor is not None:
        p = validate_descriptor(descriptor)
        if p['artifact_version'] != version or p['hash_sha256'].lower() != sha.lower(): raise ValueError('Descritor divergente.')
    if type(rules_floor) is not int or not 1<=rules_floor<100000: raise ValueError('Versão mínima RULES inválida.')
    content,zones = decode_zones(raw,version,sha,width,height)
    root = cache_dir(); root.mkdir(parents=True,exist_ok=True)
    path = root / (version + '.json')
    if path.exists() and path.read_bytes()!=raw: raise ValueError('Versão importada já existe com bytes diferentes.')
    if not path.exists(): _atomic_write(path,raw,immutable=True)
    # Preserve local monitoring when reimporting identical IDs and geometry.
    old = {z['zone_id']:z for z in expected_zones}
    for z in zones:
        prev=old.get(z['zone_id'])
        if prev and prev['points']==z['points'] and 'monitoring' in prev:
            z.update(type=prev['type'],monitoring=prev['monitoring'])
    s=rs.state(); s['zones']={'version':version,'mode':'remote','status':'OPERATOR_CONFIRMED_REMOTE',
        'sha256':sha.lower(),'width':width,'height':height,'at':utc_now(),'descriptor':descriptor}
    s['remote_rules_floor']=max(rules_floor,s.get('remote_rules_floor',1)); s['rules']=None
    # Fail closed if interrupted: check_remote always checks the persisted geometry.
    _write_zones(zones); rs.write_state(s)
    return zones


def imported_content(entry):
    aid=os.getenv('A3_S1_ARTIFACT_ID','zones-a3')
    if not re.fullmatch(re.escape(aid)+r'-[1-9][0-9]*', str(entry['version'])): raise ValueError('Versão importada inválida.')
    raw=(cache_dir()/(entry['version']+'.json')).read_bytes()
    return decode_zones(raw,entry['version'],entry['sha256'],entry['width'],entry['height'])[0]


def check_remote(entry,zones):
    if not local_mode(): raise ValueError('Configuração importada não autoriza publicação na nuvem.')
    content=imported_content(entry)
    by_id={z['zone_id']:z for z in zones}
    if len(by_id)!=len(zones) or set(by_id)!={z['zone_id'] for z in content['zones']}:
        raise ValueError('Conjunto de zonas mudou: S1 remoto continua com a configuração importada.')
    for remote in content['zones']:
        z=by_id[remote['zone_id']]
        pixels=[[p['x']*entry['width'],p['y']*entry['height']] for p in z['points']]
        if z['name']!=remote['name'] or len(pixels)!=len(remote['polygon']) or any(abs(a-b)>1e-7 for p,q in zip(pixels,remote['polygon']) for a,b in zip(p,q)):
            raise ValueError('Geometria/nome mudou: importe novamente ou publique uma versão acessível ao S1.')
        if 'monitoring' not in z: raise ValueError('Confirme risco, classe e permanência de cada zona importada.')
        m=validate_monitoring(z['monitoring']); classes=remote.get('classes') or []
        if classes and m['person_class'] not in classes: raise ValueError('Classe de monitoramento não incluída nas classes do S1.')
        # Positive capacity is stored in S1; zero is S2-only and omitted in ZONES.
        if (m['max_people'] if m['max_people'] not in (None,0) else None)!=remote.get('max_occupancy'):
            raise ValueError('Capacidade diferente do artefato S1. Configure o limite importado; zero só quando não há capacidade publicada.')
    return entry


@configuration_write
def detach_remote():
    from services import rules_sync as rs
    s=rs.state()
    if (s.get('zones') or {}).get('mode')!='remote': raise ValueError('Nenhuma configuração remota ativa.')
    s['zones']=None; s['rules']=None; rs.write_state(s)


@configuration_write
def update_rules_floor(floor):
    from services import rules_sync as rs
    s=rs.state()
    if type(floor) is not int or not s.get('remote_rules_floor',1)<=floor<100000:
        raise ValueError('Versão mínima deve ser crescente, de 1 a 99999.')
    s['remote_rules_floor']=floor; rs.write_state(s)


@configuration_write
def cloud_publication_floor(broker, artifact_id, minimum):
    """Read version evidence only; never import geometry, fetch a URI or publish."""
    from services import rules_sync as rs
    if local_mode():
        raise ValueError('Consulta de numeração de publicação exclusiva do registro remoto.')
    result = discover(broker, require_rules_history=True)
    # zones-a3-4 was already observed in VER6 homologation. Even a retained
    # legacy .env suggesting -3 must not cause reuse of an older version.
    if artifact_id == 'zones-a3':
        minimum = max(minimum, 5)
    pattern = re.compile(re.escape(artifact_id) + r'-([1-9][0-9]*)')
    for version in list(result['descriptors']) + result['observed']:
        match = pattern.fullmatch(version)
        if match:
            minimum = max(minimum, int(match[1]) + 1)
    rules_floor = max(result['rules_floor'], rs.state().get('remote_rules_floor', 1),
                      int(os.getenv('A3_RULES_MIN_VERSION', '1')))
    update_rules_floor(rules_floor)
    return minimum, rules_floor, result['notes']
