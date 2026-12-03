"""Production-only configuration readers. Never supply test/demo defaults."""
import json
import os
from pathlib import Path

from services.risk_policy import DEFAULT_PATH, POLICY_FORMAT, validate_policy, default_policy
from services.alert_delivery import delivery_path, validate_delivery_policy

RULE_COLUMNS = ('rule_id', 'risk_level', 'event_type', 'object_class', 'movement', 'grade', 'action')


def empty_risk_draft():
    # General configuration parameters, not events, zones or rules.
    return {'format': POLICY_FORMAT, 'version': '', 'timezone': 'America/Sao_Paulo',
            'recurrence_window_hours': 24, 'recurrence_escalation_after': 2,
            'min_decision_confidence': 0.0, 'zones': {}, 'rules': []}


def initial_risk_draft():
    """Reference rules prefilled, never written or activated without approval."""
    policy = default_policy()
    # Distinct version so operator edits/classifications can be saved normally.
    policy['version'] = 'a3-risk-initial-1'
    return validate_policy(policy)


def risk_path():
    return Path(os.getenv('A3_RISK_POLICY_PATH', str(DEFAULT_PATH))).expanduser().resolve()


def reject_demo_version(policy):
    version = policy.get('version', '')
    if isinstance(version, str) and 'demo' in version.lower().split('-'):
        raise ValueError('Versão demonstrativa não permitida na homologação. Configure uma política real.')
    return policy


def load_live_risk_policy():
    path = risk_path()
    if not path.is_file():
        raise ValueError('Não existe política de risco operacional salva.')
    return reject_demo_version(validate_policy(json.loads(path.read_text(encoding='utf-8'))))


def load_live_delivery_policy():
    path = delivery_path()
    if not path.is_file():
        raise ValueError('Não existe política real de destinatários e canais salva.')
    return reject_demo_version(validate_delivery_policy(json.loads(path.read_text(encoding='utf-8'))))


def empty_delivery_draft():
    return {'version': '', 'routes': [
        {'grade': grade, 'recipients': [], 'channels': []} for grade in (1, 2, 3)
    ]}


def kafka_offset_reset():
    mode = os.getenv('A3_KAFKA_AUTO_OFFSET_RESET', 'latest').strip().lower()
    if mode not in ('latest', 'earliest'):
        raise ValueError('A3_KAFKA_AUTO_OFFSET_RESET deve ser latest ou earliest.')
    return mode
