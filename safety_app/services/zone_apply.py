"""Single explicit A3 configuration action; public S1/S2 contracts only."""
from copy import deepcopy
from datetime import datetime, timezone
import os
from pathlib import Path

from services import qualification_rules as qr, rules_sync as rs, remote_zones as remote
from services.artifact_http import registry_root
from services.kafka_config import get_kafka_bootstrap_servers
from services.live_configuration import initial_risk_draft, load_live_risk_policy, risk_path, reject_demo_version
from services.registry_contract import normalize_base_url, is_local_url
from services.risk_policy import save_policy, validate_policy
from services.run_guard import configuration_write
from services.s1_integration import SCHEMA, kafka_settings_from_env, publish_artifact, registered_versions, send_announcement
from services.zone_delivery import zones_delivery_mode
from services.zone_monitoring import apply_monitoring_to_policy
from services.zones import load_zones, to_s1_pixels
from services.logging_config import record
import json
import hashlib


def plan_changes(zones):
    if any('monitoring' not in z for z in zones):
        raise ValueError('Defina as condições de todas as zonas antes de aplicar.')
    policy = load_live_risk_policy() if risk_path().is_file() else initial_risk_draft()
    candidate = deepcopy(policy)
    candidate['zones'] = {z['zone_id']: {**apply_monitoring_to_policy(
        policy['zones'].get(z['zone_id'], {}), z['monitoring']), 'name': z['name']} for z in zones}
    if candidate != policy or not risk_path().is_file():
        candidate['version'] = 'a3-risk-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    candidate = reject_demo_version(validate_policy(candidate))
    draft = qr.load_draft()
    ids = {z['zone_id'] for z in zones}
    removed = [r['rule_id'] for r in draft['rules'] if not zones or (r.get('zone_id') and r['zone_id'] not in ids)]
    kept = {'rules': [r for r in draft['rules'] if r['rule_id'] not in removed]}
    proposal, warnings = qr.reconcile_zone_rules(kept, zones)
    proposal = qr.validate_current_zone_rules(proposal, zones)
    return candidate, proposal, removed, warnings


@configuration_write
def apply_changes(expected_zones, width, height, enter_ms, exit_ms, *, approved_digest):
    """Validate before writes, serialize with START; never claim distributed atomicity.

    Retry uses the latest identical immutable ZONES rather than minting a new
    version after a partial failure. S2 confirmation is the actual reply.
    """
    zones = load_zones()
    if zones != expected_zones:
        raise ValueError('As zonas mudaram. Reabra a confirmação.')
    policy, proposal, removed, warnings = plan_changes(zones)
    # Version timestamp is not part of approval; all other content is.
    if approval_digest(zones, policy, proposal, width, height, enter_ms, exit_ms) != approved_digest:
        raise ValueError('A configuração mudou. Revise novamente antes de aplicar.')
    broker = get_kafka_bootstrap_servers()
    if not broker:
        raise ValueError('Serviço de monitoramento não configurado. Consulte Configurações avançadas.')
    mode = zones_delivery_mode()
    if mode not in ('http', 'shared') or (rs.state().get('zones') or {}).get('mode') == 'remote':
        raise ValueError('Publicação automática exige registro HTTP ou compartilhado. Configure a entrega em Configurações avançadas.')
    source = os.getenv('A3_SOURCE_ID', 'VER6')
    aid = os.getenv('A3_S1_ARTIFACT_ID', 'zones-a3')
    base = None
    if mode == 'http':
        base = normalize_base_url(os.getenv('A3_REGISTRY_BASE_URL', ''))
        if is_local_url(base):
            raise ValueError('O registro precisa ser acessível ao S1, não localhost.')
        root = registry_root()
    else:
        raw = os.getenv('A3_S1_REGISTRY_DIR', '')
        if not raw or not Path(raw).expanduser().is_dir():
            raise ValueError('Registro compartilhado indisponível.')
        root = Path(raw).expanduser()
    content = to_s1_pixels(zones, source, width, height, enter_ms, exit_ms, allow_empty=True)
    minimum = int(os.getenv('A3_ZONES_NEXT_VERSION', 'zones-a3-5').rsplit('-', 1)[-1])
    topic = os.getenv('A3_ARTIFACT_TOPIC', SCHEMA)
    history = registered_versions(root, aid)
    latest = history[0] if history else None
    # Reuse only identical latest artifact at current configured URI. If a
    # prior publication was pending, safely reannounce the same immutable bytes.
    reusable = bool(latest and int(latest['version'].rsplit('-',1)[-1]) >= minimum
        and hashlib.sha256(Path(latest['path']).read_bytes()).hexdigest() == latest['message']['payload']['hash_sha256']
        and json.loads(Path(latest['path']).read_text()) == content
        and latest['message']['payload']['uri'] == (base + '/zones/' + latest['version'] + '.json' if base else 'registry://' + latest['version'] + '.json'))
    if mode == 'http':
        # Always check remote version floor, even for a retry; don't adopt a
        # stale version if a newer deployment was seen on the shared broker.
        floor, _, notes = remote.cloud_publication_floor(broker, aid, minimum)
        for note in notes:
            record('A3/S1', 'Versões remotas', note, 'WARNING')
        if latest and floor > int(latest['version'].rsplit('-',1)[-1]) + 1:
            reusable = False
        minimum = floor
    # Persist the approved matrix and draft before the new RULES can arrive.
    save_policy(policy)
    qr.save_draft(proposal)
    for warning in warnings:
        record('A3/S2', 'Revisão RULES', warning, 'WARNING')
    if reusable:
        version = latest['version']
        if latest.get('status') != 'broker_ack':
            send_announcement(root, version, broker, topic=topic, kafka_options=kafka_settings_from_env())
    else:
        result = publish_artifact(content, root, aid, bootstrap_servers=broker, topic=topic,
            kafka_options=kafka_settings_from_env(), base_url=base, min_version=minimum, allow_empty=True)
        version = result['version']
        if not result['announced']:
            raise RuntimeError('Anúncio ZONES não confirmado.')
    rs.mark_zones(version, content, zones)
    info = rs.synchronize(broker, rules=proposal['rules'])
    return {'zones_version': version, 'rules_version': info['version'], 'rules_count': len(info['rule_ids']),
            'matrix_version': policy['version'], 'removed_rules': removed}


def approval_digest(zones, policy, proposal, width, height, enter_ms, exit_ms):
    return rs.digest([zones, {k:v for k,v in policy.items() if k != 'version'}, proposal,
                      width, height, enter_ms, exit_ms, qr.load_draft(),
                      os.getenv('A3_SOURCE_ID','VER6'), zones_delivery_mode()])


def current_configuration(zones):
    """Local readiness, no network; do not equate S1 broker ACK with application."""
    try:
        entry = rs.check_zones(zones)
        policy, proposal, _, _ = plan_changes(zones)
        s = rs.state()
        rules = s.get('rules') or {}
        if (rules.get('status') != 'CONFIRMED' or rules.get('zones_revision') != rs.digest(zones)
                or rules.get('zones_version') != entry['version']
                or not rs.same_rules(proposal['rules'], s['confirmed'].get(rules.get('version'), {}).get('rules', []))
                or _policy_semantics(policy) != _policy_semantics(load_live_risk_policy())):
            return False
        return True
    except (ValueError, OSError, KeyError, TypeError, RuntimeError):
        return False


def _policy_semantics(policy):
    # Legacy active policies have no display name; don't force republication just
    # to add metadata. Names remain in the immutable ZONES artifacts.
    result = deepcopy(policy)
    result.pop('version', None)
    for config in result['zones'].values(): config.pop('name', None)
    return result


def publication_hysteresis():
    """Reuse the last announced configuration when it has a common hysteresis.

    Old editor allowed a global value; require explicit advanced handling of
    heterogeneous imported configurations instead of silently flattening them.
    """
    mode = zones_delivery_mode()
    if mode == 'http': root = registry_root()
    elif mode == 'shared' and os.getenv('A3_S1_REGISTRY_DIR'): root = Path(os.environ['A3_S1_REGISTRY_DIR'])
    else: return (500, 1500)
    rows = registered_versions(root, os.getenv('A3_S1_ARTIFACT_ID','zones-a3'))
    # Most recent non-empty artifact, including an intentionally deleted set.
    for row in rows:
        if row.get('status') != 'broker_ack': continue
        zones = json.loads(Path(row['path']).read_text()).get('zones', [])
        if not zones: continue
        settings = {(z['enter_hysteresis_ms'], z['exit_hysteresis_ms']) for z in zones}
        if len(settings) != 1:
            raise ValueError('Histerese individual divergente: revise em Configurações avançadas.')
        return next(iter(settings))
    return (500, 1500)
