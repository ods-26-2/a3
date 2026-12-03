"""A3-owned S2 RULES: explicit qualification contract, separate from A3 risk matrix.

S2 decides WHICH qualified event exists. A3 decides severity and action AFTER
receiving S2's canonical event_id. Never invent an S2 event here.
"""
import json
import re
from math import isfinite
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from services.kafka_rpc import request_reply
from services.risk_policy import EVENT_TYPES
from services.zone_monitoring import validate_monitoring
from services.run_guard import configuration_write

DRAFT_PATH = Path(__file__).resolve().parents[1] / 'data' / 's2_qualification_rules.json'
SCHEMA = 'ods.s2.rules.command'
REPLY_SCHEMA = 'ods.s2.rules.reply'


def validate_s2_rules(data):
	"""Validate fields exposed in 6c; do not assume unpublished S2 extensions."""
	if not isinstance(data, dict) or not isinstance(data.get('rules'), list):
		raise ValueError('S2 requires a rules array')
	rules = data['rules']
	seen = set()
	for rule in rules:
		if not isinstance(rule, dict):
			raise ValueError('S2 rule must be an object')
		rid = rule.get('rule_id')
		if not isinstance(rid, str) or not re.fullmatch(r'[a-zA-Z0-9_-]+', rid) or rid in seen:
			raise ValueError('Invalid or duplicated S2 rule_id')
		seen.add(rid)
		if rule.get('event_type') not in EVENT_TYPES:
			raise ValueError(f'Unknown S2 event_type for {rid}')
		# Both confidence thresholds are required in the public S2 RULES contract.
		for key in ('min_confidence', 'uncertain_below'):
			value = rule.get(key)
			if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or not 0 <= value <= 1:
				raise ValueError(f'Invalid or missing {key} for {rid}')
		if rule['uncertain_below'] < rule['min_confidence']:
			raise ValueError(f'uncertain_below < min_confidence for {rid}')
		for key in ('min_duration_ms', 'debounce_ms'):
			if type(rule.get(key)) is not int or rule[key] < 0:
				raise ValueError(f'Invalid {key} for {rid}')
		if rule.get('event_type') in ('DWELL_EXCEEDED', 'OCCUPANCY_ABOVE', 'OCCUPANCY_BELOW', 'OBJECT_STATIONARY'):
			if (isinstance(rule.get('threshold'), bool) or not isinstance(rule.get('threshold'), (int, float))
				or not isfinite(rule['threshold']) or rule['threshold'] < 0
				or (rule['threshold'] == 0 and rule['event_type'] != 'OCCUPANCY_ABOVE')):
				raise ValueError(f'S2 {rid} requires a valid threshold (zero only for OCCUPANCY_ABOVE)')
		for key in ('class', 'zone_id', 'equipment_item'):
			if key in rule and rule[key] is not None and (not isinstance(rule[key], str) or not rule[key].strip()):
				raise ValueError(f'Invalid {key} for {rid}')
	return deepcopy({'rules': rules})


ZONE_RULE_TYPES = ('ZONE_ENTER', 'ZONE_EXIT', 'DWELL_EXCEEDED',
	'OCCUPANCY_ABOVE', 'OCCUPANCY_BELOW')


def append_zone_rule(data, zone_id, event_type, threshold=None, *, person_class="pessoa"):
	"""Append a person rule using the durable A3 zone ID; keep other rules intact.

	OCCUPANCY_BELOW with threshold 1 means a confirmed count below 1.
	S2 currently evaluates total occupancy, so S1 must filter to the selected person class.
	This creates a draft only: no Kafka call or S2 event is generated.
	"""
	if not isinstance(data, dict) or not isinstance(data.get('rules'), list):
		raise ValueError('RULES deve conter um array rules')
	if not isinstance(zone_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', zone_id):
		raise ValueError('Identificador da zona inválido')
	if event_type not in ZONE_RULE_TYPES:
		raise ValueError('Tipo de regra não disponível no editor guiado')
	if person_class not in ('pessoa', 'person'):
		raise ValueError('Confirme a classe de pessoa publicada por I2: pessoa ou person')
	rule = {'rule_id': f'a3-{event_type.lower()}-{zone_id}',
		'event_type': event_type, 'zone_id': zone_id, 'class': person_class,
		'min_confidence': 0.7, 'uncertain_below': 0.85,
		'min_duration_ms': 0, 'debounce_ms': 0}
	if event_type == 'OCCUPANCY_BELOW':
		if threshold is not None and (type(threshold) is not int or threshold != 1):
			raise ValueError('Exigir pelo menos uma pessoa usa threshold=1')
		rule['threshold'] = 1
	elif event_type in ('DWELL_EXCEEDED', 'OCCUPANCY_ABOVE'):
		if type(threshold) is not int or threshold < (0 if event_type == 'OCCUPANCY_ABOVE' else 1):
			raise ValueError('Informe um limite inteiro válido')
		rule['threshold'] = threshold
	if any(isinstance(existing, dict) and existing.get('rule_id') == rule['rule_id']
			for existing in data['rules']):
		raise ValueError('Esta regra já existe para a zona. Edite o JSON existente.')
	return validate_s2_rules({'rules': [*data['rules'], rule]})



AUTO_PREFIX = 'a3-auto-zone-'


def generated_zone_rules(zones):
    """One entry rule for prohibited zones; do not duplicate the same entry with occupancy.

    S1 rejects max_occupancy=0 and S2 skips its initial occupancy sample.
    Use ZONE_ENTER for zero; positive caps use OCCUPANCY_ABOVE.
    """
    rules = []
    for zone in zones:
        if 'monitoring' not in zone:
            continue
        zid = zone['zone_id']
        config = validate_monitoring(zone['monitoring'])
        maximum = config['max_people']
        kinds = []
        if maximum == 0 or config['risk_level'] == 'ATTENTION':
            kinds.append(('ZONE_ENTER', None))
        if maximum is not None and maximum > 0:
            kinds.append(('OCCUPANCY_ABOVE', maximum))
        if config['dwell_seconds'] > 0:
            kinds.append(('DWELL_EXCEEDED', config['dwell_seconds']))
        for kind, threshold in kinds:
            row = append_zone_rule({'rules': []}, zid, kind, threshold,
                                   person_class=config['person_class'])['rules'][0]
            row['rule_id'] = f'{AUTO_PREFIX}{kind.lower()}-{zid}'
            rules.append(row)
    return rules


def reconcile_zone_rules(data, zones):
    """Replace only generated rules, preserve manual rules and warn about overlaps.

    The specific legacy builder rule for requiring presence was created under the
    ambiguous earlier UI. Remove it from a zero-capacity zone (not from other zones).
    Old immutable versions are never edited. An exact manual equivalent is retained.
    """
    if not isinstance(data, dict) or not isinstance(data.get('rules'), list):
        raise ValueError('RULES deve conter um array rules.')
    generated = generated_zone_rules(zones)
    zero_ids = {z['zone_id'] for z in zones if 'monitoring' in z
                and validate_monitoring(z['monitoring'])['max_people'] == 0}
    warnings = []
    manual = []
    zone_ids = {z['zone_id'] for z in zones}
    def equivalent(a, b):
        # Preserve manual tuning (confidence/debounce) when the condition is
        # exactly the same, rather than emitting two S2 incidents.
        return all(a.get(k) == b.get(k) for k in ('zone_id', 'class', 'event_type', 'threshold'))
    for row in data['rules']:
        if not isinstance(row, dict):
            raise ValueError('Cada regra deve ser um objeto.')
        rid = row.get('rule_id', '')
        if isinstance(rid, str) and rid.startswith(AUTO_PREFIX):
            continue
        zid = row.get('zone_id')
        if (zid in zero_ids and rid == f'a3-occupancy_below-{zid}'
                and row.get('event_type') == 'OCCUPANCY_BELOW' and row.get('threshold') == 1):
            warnings.append(f'{rid}: regra legada de presença mínima removida da proposta (zona de capacidade zero).')
            continue
        if zid in zero_ids and row.get('event_type') == 'OCCUPANCY_BELOW':
            warnings.append(f'{rid}: regra manual de ocupação mínima contradiz a zona de capacidade zero. Revise.')
        if zid in zero_ids and row.get('event_type') == 'OCCUPANCY_ABOVE':
            warnings.append(f'{rid}: ZONE_ENTER já cobre capacidade zero; uma regra adicional de ocupação pode duplicar ocorrências. Revise.')
        if zid and zid not in zone_ids:
            warnings.append(f'{rid}: regra manual referencia zona ausente do Editor ({zid}). Revise antes de publicar.')
        manual.append(deepcopy(row))
    for row in generated:
        overlaps = [r for r in manual if r.get('zone_id') in (None, '', row['zone_id'])
                    and r.get('class') in (None, '', row['class']) and r.get('event_type') == row['event_type']]
        if any(equivalent(r, row) for r in overlaps):
            continue  # exact condition, preserve user's ID and tuning
        if overlaps:
            warnings.append(f"{row['rule_id']}: há regra(s) manual(is) sobreposta(s): " +
                            ', '.join(str(r.get('rule_id')) for r in overlaps) + '. Revise antes de publicar.')
        manual.append(row)
    result = {'rules': manual}
    if manual:
        result = validate_s2_rules(result)
    return result, warnings


def validate_current_zone_rules(data, zones):
    expected, _ = reconcile_zone_rules(data, zones)
    validated = validate_s2_rules(data)
    if {r['rule_id']: r for r in validated['rules']} != {r['rule_id']: r for r in expected['rules']}:
        raise ValueError('RULES não corresponde às zonas atuais. Atualize o rascunho e registre uma nova versão antes de enviar.')
    known = {z['zone_id'] for z in zones}
    missing = [r['rule_id'] for r in validated['rules'] if r.get('zone_id') and r['zone_id'] not in known]
    if missing:
        raise ValueError('RULES referencia zonas ausentes: ' + ', '.join(missing))
    if any('monitoring' not in z for z in zones):
        raise ValueError('Salve as condições das zonas no Editor antes de registrar/enviar RULES.')
    return expected


def load_draft():
	if not DRAFT_PATH.exists():
		return {'rules': []}
	return json.loads(DRAFT_PATH.read_text(encoding='utf-8'))


@configuration_write
def save_draft(data):
	validated = validate_s2_rules(data)
	DRAFT_PATH.parent.mkdir(parents=True, exist_ok=True)
	from services.s1_integration import _atomic_write, _json_bytes
	_atomic_write(DRAFT_PATH, _json_bytes(validated))
	return validated


def build_s2_rules_command(rules, artifact_version):
	validated = validate_s2_rules({'rules': rules})
	if not isinstance(artifact_version, str) or not re.fullmatch(r'rules-a3-[1-9][0-9]*', artifact_version):
		raise ValueError('Expected artifact_version rules-a3-N')
	return {'message_type': 'command', 'message_id': str(uuid4()),
		'schema': SCHEMA, 'schema_version': '1.0',
		'producer': 'A3', 'target': 'S2',
		'published_at': datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z'),
		'payload': {'artifact_version': artifact_version, **validated}}


def check_rules_reply(reply, rules):
	if not isinstance(reply, dict) or reply.get('status') != 'OK':
		raise RuntimeError(f'S2 rejected RULES: {reply}')
	ids = reply.get('applied_rule_ids')
	expected = [r['rule_id'] for r in rules]
	if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids) or len(ids) != len(expected) or set(ids) != set(expected):
		raise RuntimeError(f'S2 applied_rule_ids mismatch: expected={expected}; received={ids}')


def send_s2_rules(rules, artifact_version, brokers):
	cmd = build_s2_rules_command(rules, artifact_version)
	# S2 publishes ods.s2.rules.reply, not ods.s2.rules.command.reply.
	reply = request_reply(cmd, SCHEMA, reply_topic=REPLY_SCHEMA, brokers=brokers, timeout=10)
	check_rules_reply(reply, rules)
	return {'command': cmd, 'reply': reply}
