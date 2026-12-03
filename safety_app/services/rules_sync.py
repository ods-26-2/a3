"""A3 configuration synchronization. Never publishes on import or page load.

The local registry is not a remote RULES service: the official correlated command
carries the full rules array. All writes are persistent and atomic.
"""
import hashlib
import json
import os
from pathlib import Path
from services.run_guard import LOCK, configuration_write, bind_control
from services import qualification_rules as qr
from services.s1_integration import _atomic_write, _json_bytes, registered_versions, _registry_lock, utc_now
from services.shared_artifacts import register_artifact, load_registered_rules
from services.zones import load_zones
from services.live_configuration import load_live_risk_policy
from services.zone_delivery import zones_delivery_mode, manual_export_dir
from services.artifact_http import registry_root
from services.logging_config import record, redact

ROOT = Path(__file__).resolve().parents[1] / 'data'


def registry_path():
    return Path(os.getenv('A3_RULES_REGISTRY_DIR', str(ROOT / 'rules_registry'))).expanduser().resolve()


def state_path():
    return registry_path() / 'a3_sync_state.json'


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def state():
    path = state_path()
    if not path.exists():
        return {'confirmed': {}, 'zones': None, 'rules': None}
    result = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(result, dict) or not isinstance(result.get('confirmed'), dict):
        raise ValueError('Estado de sincronização A3 inválido; preserve o histórico e revise o arquivo.')
    return result


def write_state(value):
    path = state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write(path, _json_bytes(value))


def same_rules(a, b):
    return {r['rule_id']: r for r in a} == {r['rule_id']: r for r in b}


def prepare(zones=None):
    zones = load_zones() if zones is None else zones
    if not zones or any('monitoring' not in z for z in zones):
        raise ValueError('Confirme zonas e condições no Editor antes de sincronizar RULES.')
    proposal, warnings = qr.reconcile_zone_rules(qr.load_draft(), zones)
    proposal = qr.validate_current_zone_rules(proposal, zones)
    for warning in warnings:
        record('A3/S2', 'Revisão RULES', warning, 'WARNING')
    return proposal['rules']


@configuration_write
def mark_zones(version, content, zones, *, manual=False):
    """Called only after an explicit publication or operator-confirmed manual installation."""
    with LOCK:
        if load_zones() != zones:
            raise ValueError('Zonas mudaram durante a publicação; revise novamente.')
        s = state()
        s['zones'] = {'version': version, 'revision': digest(zones), 'content_hash': digest(content),
                      'mode': zones_delivery_mode(), 'status': 'OPERATOR_CONFIRMED' if manual else 'BROKER_ACK', 'at': utc_now()}
        write_state(s)


def check_zones(zones=None):
    zones = load_zones() if zones is None else zones
    entry = state().get('zones')
    if entry and entry.get('mode') == 'remote':
        from services.remote_zones import check_remote
        return check_remote(entry, zones)
    if not entry or entry.get('revision') != digest(zones) or entry.get('mode') != zones_delivery_mode():
        raise ValueError('ZONES atuais sem publicação confirmada localmente. No Editor, confirme versão já publicada ou publique ZONES.')
    mode = entry['mode']; version = entry['version']
    aid = os.getenv('A3_S1_ARTIFACT_ID', 'zones-a3')
    import re
    if not re.fullmatch(re.escape(aid) + r'-[1-9][0-9]*', version):
        raise ValueError('Versão ZONES incompatível com o artifact_id configurado.')
    root = manual_export_dir() if mode == 'manual' else registry_root() if mode == 'http' else Path(os.environ['A3_S1_REGISTRY_DIR'])
    content = json.loads((root / (version + '.json')).read_text(encoding='utf-8'))
    if digest(content) != entry['content_hash'] or content.get('source_ids') != [os.getenv('A3_SOURCE_ID','VER6')]:
        raise ValueError('Conteúdo ZONES ou fonte divergente.')
    if mode != 'manual':
        rows = registered_versions(root, aid)
        if not rows or rows[0]['version'] != version or rows[0].get('status') != 'broker_ack':
            raise ValueError('A versão ZONES mais recente não corresponde ao estado publicado. Revise o histórico no Editor.')
        raw = (root / (version + '.json')).read_bytes()
        if mode == 'http':
            from services.registry_contract import normalize_base_url, is_local_url
            base = normalize_base_url(os.getenv('A3_REGISTRY_BASE_URL', 'http://localhost:8502'))
            if is_local_url(base) or rows[0]['message']['payload']['uri'] != base + '/zones/' + version + '.json':
                raise ValueError('Registro HTTP atual não corresponde à versão anunciada; revise antes de START.')
        if hashlib.sha256(raw).hexdigest() != rows[0]['message']['payload']['hash_sha256']:
            raise ValueError('SHA-256 ZONES divergente.')
    return entry


@configuration_write
def synchronize(broker, *, version=None, rules=None, require_zones=True, sender=None):
    """Re-send complete A3 RULES on every explicit start. A fresh RPC ID is used.
    No fallback to demo, no implicit version rollback, no auto-retry with a new version.
    """
    sender = sender or qr.send_s2_rules
    if not broker:
        raise ValueError('Configure Kafka.')
    with LOCK:
        zones = load_zones()
        zone_entry = check_zones(zones) if require_zones or (state().get('zones') or {}).get('mode') == 'remote' else state().get('zones')
        rules = prepare(zones) if rules is None else qr.validate_current_zone_rules({'rules': rules}, zones)['rules']
        root = registry_path(); root.mkdir(parents=True, exist_ok=True)
        with _registry_lock(root):
            versions = sorted((p.stem for p in root.glob('rules-a3-*.json') if p.stem.rsplit('-',1)[-1].isdigit()), key=lambda v:int(v.rsplit('-',1)[-1]))
            minimum = max(int(os.getenv('A3_RULES_MIN_VERSION', '1')), state().get('remote_rules_floor', 1))
            if version is None:
                latest = versions[-1] if versions else None
                if latest and int(latest.rsplit('-',1)[-1]) >= minimum and same_rules(load_registered_rules(str(root), latest), rules):
                    version = latest
                else:
                    version = register_artifact('RULES', {'rules': rules}, str(root), min_version=max(minimum, int(versions[-1].rsplit('-',1)[-1])+1 if versions else 1))['version']
            elif int(version.rsplit('-',1)[-1]) < minimum:
                raise ValueError('Versão RULES inferior ao mínimo configurado; registre nova versão.')
            elif not same_rules(load_registered_rules(str(root), version), rules):
                raise ValueError('RULES registrada não corresponde à configuração solicitada.')
            elif versions and version != versions[-1]:
                raise ValueError('Selecione a última versão RULES; não restaure versões anteriores implicitamente.')
            # Preserve exact immutable order and content; S2 compares arrays.
            rules = load_registered_rules(str(root), version)
            s = state()
            info = {'version': version, 'rule_ids': [r['rule_id'] for r in rules], 'rules_hash': digest(rules),
                    'zones_revision': digest(zones), 'zones_version': zone_entry['version'] if zone_entry else None,
                    'status': 'PENDING', 'at': utc_now()}
            try:
                policy = load_live_risk_policy()
                info.update(matrix_version=policy['version'], matrix_hash=digest(policy))
            except (ValueError, OSError):
                info.update(matrix_version=None, matrix_hash=None)
            s['rules'] = info; write_state(s)
            record('A3/S2','Sincronizar RULES', f'versão={version}; ids={info["rule_ids"]}')
            try:
                response = sender(rules, version, broker)
                qr.check_rules_reply(response['reply'], rules)
                info.update(status='CONFIRMED', at=utc_now(), command_id=response['command']['message_id'])
                record('A3/S2','RULES confirmadas', f'versão={version}; correlation_id={info["command_id"]}; ids={info["rule_ids"]}')
                s['confirmed'][version] = {'rules': rules, 'source': os.getenv('A3_SOURCE_ID','VER6')}
                s['rules'] = info; write_state(s)
                if load_zones() != zones:
                    raise ValueError('Zonas mudaram durante a sincronização; START bloqueado.')
                return info
            except Exception as exc:
                info.update(status='UNCONFIRMED', at=utc_now(), error=redact(exc)[:500]); s['rules'] = info; write_state(s)
                record('A3/S2','Sincronizar RULES', exc, 'ERROR')
                raise


def owns_event(envelope):
    """Use confirmed immutable rules, including older versions for ENDED events."""
    p = envelope.get('payload', {})
    # Wait for the synchronized response to be persisted before filtering events.
    with LOCK:
        entry = state()['confirmed'].get(envelope.get('artifact_version'))
    if not entry:
        return False
    sources = p.get('source_ids', [])
    if not isinstance(sources, list) or entry['source'] not in [envelope.get('source_id'), *sources]:
        return False
    for rule in entry['rules']:
        if rule['rule_id'] == p.get('rule_id') and rule['event_type'] == p.get('event_type'):
            return all(not rule.get(k) or rule[k] == p.get(k) for k in ('zone_id','class','equipment_item'))
    return False


def start_ready(broker, engine, control, observer, ttl, duration):
    """One explicit operator action: no START until all prerequisites hold."""
    from services.operational_readiness import operational_readiness
    with LOCK:
        if control.snapshot().get('busy'):
            raise RuntimeError('Já existe solicitação ou drenagem ativa.')
        errors = operational_readiness()
        if errors:
            raise ValueError('; '.join(errors))
        if engine is None or not engine.is_ready():
            raise RuntimeError('Consumidor operacional A3 indisponível.')
        zones = load_zones(); policy = load_live_risk_policy()
        observer.start()
        try:
            info = synchronize(broker)
            if load_zones() != zones or load_live_risk_policy() != policy or not engine.is_ready() or not same_rules(prepare(zones), state()['confirmed'][info['version']]['rules']):
                raise RuntimeError('Configuração ou consumidor mudou durante o preflight.')
            if not observer.thread or not observer.thread.is_alive():
                raise RuntimeError('Observador Kafka indisponível.')
            check_zones(zones)
            bind_control(control)
            control.start(ttl, duration)
            return info
        except Exception:
            if not control.snapshot().get('uncertain', False):
                observer.stop()
            raise


@configuration_write
def adopt_published(version, content, zones, registry, artifact_id):
    rows = registered_versions(registry, artifact_id)
    if not rows or rows[0]['version'] != version or rows[0].get('status') != 'broker_ack':
        raise ValueError('Confirme somente a última versão com ACK do broker.')
    row = rows[0]; raw = Path(row['path']).read_bytes()
    if hashlib.sha256(raw).hexdigest() != row['message']['payload']['hash_sha256'] or json.loads(raw) != content:
        raise ValueError('A geometria/dimensões/condições atuais não reproduzem o artefato publicado.')
    mark_zones(version, content, zones)
