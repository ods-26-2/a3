"""Operator-approved per-zone configuration; no Kafka or external writes here."""
from copy import deepcopy

LEVELS = ('SAFE', 'ATTENTION', 'PROHIBITED')
PERSON_CLASSES = ('pessoa', 'person')


def validate_monitoring(config):
    if not isinstance(config, dict):
        raise ValueError('Configuração operacional da zona deve ser um objeto.')
    risk = config.get('risk_level')
    maximum = config.get('max_people')
    dwell = config.get('dwell_seconds', 0)
    person_class = config.get('person_class', 'pessoa')
    if risk not in LEVELS:
        raise ValueError('Selecione SAFE, ATTENTION ou PROHIBITED.')
    if maximum is not None and (type(maximum) is not int or maximum < 0):
        raise ValueError('Ocupação máxima deve ser inteiro >= 0, ou sem limite.')
    if type(dwell) is not int or dwell < 0:
        raise ValueError('Permanência deve ser inteiro >= 0 em segundos.')
    if person_class not in PERSON_CLASSES:
        raise ValueError('Classe de pessoa deve ser pessoa ou person.')
    # A prohibited zone always permits zero people. Zero always means prohibited.
    if maximum == 0 or risk == 'PROHIBITED':
        if risk == 'PROHIBITED' and maximum not in (None, 0):
            raise ValueError('Zona proibida não pode permitir ocupação positiva.')
        risk, maximum, dwell = 'PROHIBITED', 0, 0
    return {'risk_level': risk, 'max_people': maximum,
            'dwell_seconds': dwell, 'person_class': person_class}


def suggest_monitoring(zone, saved_policy=None):
    """Suggestions are shown in the editor, never applied without operator confirmation."""
    if 'monitoring' in zone:
        return validate_monitoring(zone['monitoring'])
    existing = (saved_policy or {}).get('zones', {}).get(zone['zone_id'], {})
    risk = existing.get('risk_level')
    if risk not in LEVELS:
        label = str(zone.get('type', '')).strip().upper()
        risk = {'SAFE': 'SAFE', 'ATTENTION': 'ATTENTION', 'CAUTION': 'ATTENTION',
                'DANGER': 'PROHIBITED', 'PROHIBITED': 'PROHIBITED'}.get(label, 'ATTENTION')
    return validate_monitoring({'risk_level': risk, 'max_people': 0 if risk == 'PROHIBITED' else None,
                                'dwell_seconds': 0, 'person_class': 'pessoa'})


def apply_monitoring_to_policy(config, monitoring):
    """Synchronize approved editor constraints into a versioned A3 policy."""
    monitoring = validate_monitoring(monitoring)
    result = {**deepcopy(config), 'risk_level': monitoring['risk_level'], 'monitoring': monitoring}
    if monitoring['max_people'] == 0:
        # The previous ambiguous feature enforced the opposite condition.
        result.pop('alert_on_empty', None)
    return result


def configuration_matches(config, monitoring):
    return (isinstance(config, dict) and config.get('monitoring') == validate_monitoring(monitoring)
            and config.get('risk_level') == monitoring['risk_level']
            and not (monitoring['max_people'] == 0 and config.get('alert_on_empty')))
