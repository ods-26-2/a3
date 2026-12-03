"""Explicit operator-driven A3 publication of S2 RULES and S3 ROUTING.

No Kafka activity on page load; no changes to S2/S3 or any external source.
"""
import json
import hashlib
import os
from pathlib import Path

from services.logging_config import record
import streamlit as st

from services.qualification_rules import (
	load_draft, save_draft, send_s2_rules, validate_s2_rules, append_zone_rule, ZONE_RULE_TYPES,
	generated_zone_rules, reconcile_zone_rules, validate_current_zone_rules,
)
from services.routing_policy import validate_routing
from services.routing_delivery import export_routing
from services.shared_artifacts import register_artifact, publish_registered, load_registered_rules
from services.kafka_config import get_kafka_bootstrap_servers
from services.zones import load_zones
from services.rules_sync import synchronize, registry_path, state


DEFAULT_LOCAL_RULES_DIR = Path(__file__).resolve().parents[1] / 'data' / 'rules_registry'


_RULES_TEXT_KEY = 'a3_rules_json'
_RULE_LABELS = {
	'ZONE_ENTER': 'Entrada na zona',
	'ZONE_EXIT': 'Saída da zona',
	'DWELL_EXCEEDED': 'Permanência acima do limite',
	'OCCUPANCY_ABOVE': 'Ocupação acima do limite',
	'OCCUPANCY_BELOW': 'Exigir presença mínima (regra opcional; inversa de proibir entrada)',
}


def _render_zone_rule_builder():
	"""Use stored B6 names as labels, but send only the durable zone ID."""
	try:
		zones = load_zones()
	except (ValueError, OSError) as exc:
		st.error(f'Não foi possível consultar as zonas: {exc}')
		return
	if not zones:
		st.warning('Confirme pelo menos uma zona no Editor de zonas para criar regras guiadas.')
		return
	by_id = {zone['zone_id']: zone for zone in zones}
	st.markdown('**Adicionar regra complementar (opcional)**')
	zone_id = st.selectbox('Zona cadastrada', list(by_id),
		format_func=lambda zid: f"{by_id[zid]['name']} ({zid})",
		key='a3_rules_selected_zone')
	event_type = st.selectbox('Tipo de regra', ZONE_RULE_TYPES,
		format_func=lambda kind: _RULE_LABELS[kind], key='a3_rules_selected_type')
	st.caption(f'zone_id: {zone_id} | Nome da zona: {by_id[zone_id]["name"]}')
	person_class = st.selectbox('Classe publicada por I2', ['pessoa', 'person'],
		key='a3_rules_person_class', help='VER6 usa pessoa por padrão. Confirme a classe efetivamente publicada por I2 e usada em ZONES.')
	threshold = None
	if event_type == 'OCCUPANCY_BELOW':
		st.info('Ocupação mínima: 1 pessoa. Esta regra OPCIONAL exige presença, não proíbe entrada. Para alertar, '
			'habilite também a opção correspondente da zona na Matriz de decisão.')
		st.warning('S2 2.1.0 utiliza count_by_class quando há filtro de classe e detecta cruzamento do limite. '
			'Publique ZONES no S1 filtrando apenas a classe selecionada. Uma zona que começa vazia '
			'não é detectada por esta versão do S2; ausência de dados não significa zero.')
	elif event_type in ('OCCUPANCY_ABOVE', 'DWELL_EXCEEDED'):
		threshold = st.number_input('Limite (segundos)' if event_type == 'DWELL_EXCEEDED'
			else 'Ocupação máxima (pessoas; 0 = nenhuma permitida)', min_value=1 if event_type == 'DWELL_EXCEEDED' else 0, value=1, step=1,
			key=f'a3_rules_threshold_{event_type}')
	if st.button('Adicionar regra da zona ao JSON', key='a3_append_zone_rule'):
		try:
			data = json.loads(st.session_state[_RULES_TEXT_KEY])
			if by_id[zone_id].get('monitoring', {}).get('max_people') == 0 and event_type in ('OCCUPANCY_BELOW', 'OCCUPANCY_ABOVE'):
				raise ValueError('Zona de capacidade zero já possui ZONE_ENTER automático; não adicione regras de ocupação conflitantes ou duplicadas.')
			if any(r.get('zone_id') == zone_id and r.get('event_type') == event_type and r.get('class') == person_class for r in data['rules']):
				raise ValueError('Já existe uma regra deste tipo para a zona e classe. Revise a configuração no editor ou o JSON.')
			updated = append_zone_rule(data, zone_id, event_type, threshold, person_class=person_class)
			st.session_state[_RULES_TEXT_KEY] = json.dumps(updated, ensure_ascii=False, indent=2)
			st.success('Regra adicionada ao rascunho. Revise e salve ou registre a versão.')
		except (ValueError, TypeError, KeyError) as exc:
			st.error(f'Não foi possível adicionar a regra: {exc}')


def render_contracts_page():
	st.title('Regras de qualificação e roteamento · A3')
	st.info('S2 é dono da qualificação e do event_id. A3 configura RULES e classifica os eventos recebidos. A3 define destinatários/canais nos comandos contextuais; S3 encaminha e mantém alertas. ROUTING automático é um caminho alternativo. Publicação real somente por comando explícito.')
	registry = st.text_input('Registro compartilhado para anúncios RULES/ROUTING (S2/S3)',
		value=os.getenv('A3_SHARED_REGISTRY_DIR', ''),
		help='Mesmo conteúdo acessível a S2/S3; registrar localmente não implica carregamento remoto.')
	broker = st.text_input('Broker Kafka para S2/S3', value=get_kafka_bootstrap_servers(),
		help='Utilize o mesmo broker compartilhado pelos componentes. A publicação permanece manual.')
	with st.expander('RULES: definir quais condições o S2 qualifica', expanded=True):
		st.json(state().get('rules') or {'status': 'Pendente'})
		st.caption('A3 mantém sua MATRIZ DE RISCO separada dessas regras de qualificação. Não envie graus de risco ao S2.')
		# Direct S2 rules commands already carry the complete version and rules array.
		# A local immutable copy is sufficient for this path. Do not announce it
		# as a remote registry artifact unless the remote consumer can read it.
		rules_registry = st.text_input('Diretório local das versões RULES para comando direto',
			value=str(registry_path()), disabled=True,
			help='Use um caminho persistente do A3. Não é necessário registro compartilhado para o comando direto do S2. Se quiser usar um registro real, informe o mesmo caminho aqui e acima.')
		st.caption('Confirme a versão vigente no S2 e mantenha o histórico local para não reutilizar uma versão com conteúdo diferente. Um comando de regras pode substituir as regras vigentes; envie apenas para a instância de homologação acordada.')
		try:
			zones = load_zones()
		except (ValueError, OSError) as exc:
			st.error(f'Não foi possível carregar zonas: {exc}')
			return
		fingerprint = hashlib.sha256(json.dumps(zones, sort_keys=True).encode()).hexdigest()
		sync_requested = st.button('Sincronizar novamente com o Editor de zonas', key='a3_sync_auto_rules')
		need_sync = (_RULES_TEXT_KEY not in st.session_state or st.session_state.get('a3_rules_zones_revision') != fingerprint or sync_requested)
		warnings = []
		try:
			draft = (json.loads(st.session_state[_RULES_TEXT_KEY]) if _RULES_TEXT_KEY in st.session_state else load_draft())
			proposal, warnings = reconcile_zone_rules(draft, zones)
			if need_sync:
				st.session_state[_RULES_TEXT_KEY] = json.dumps(proposal, ensure_ascii=False, indent=2)
				st.session_state['a3_rules_zones_revision'] = fingerprint
				st.session_state.pop('a3_confirm_rules_replacement', None)
				st.session_state.pop('a3_rules_version', None)
				st.session_state.pop('a3_last_rules_artifact', None)
				st.session_state['a3_rules_auto_warnings'] = warnings
		except (ValueError, OSError, TypeError, KeyError) as exc:
			st.error(f'Não foi possível sincronizar RULES: {exc}. Corrija o JSON abaixo e sincronize novamente.')
			if _RULES_TEXT_KEY not in st.session_state:
				return  # saved draft unreadable: do not replace it with a blank draft
			if st.button('Recarregar o rascunho salvo (descarta edição não salva)'):
				st.session_state.pop(_RULES_TEXT_KEY, None)
				st.rerun()
		st.markdown('**Regras automáticas a partir do Editor de zonas**')
		by_id = {z['zone_id']: z['name'] for z in zones}
		generated = generated_zone_rules(zones)
		if generated:
			st.dataframe([{'Zona': by_id[r['zone_id']], 'ID': r['zone_id'], 'Evento': r['event_type'],
				'Limite': '0 pessoas permitidas' if r['event_type'] == 'ZONE_ENTER' and next(z for z in zones if z['zone_id'] == r['zone_id'])['monitoring']['max_people'] == 0 else str(r.get('threshold', '—')),
				'Classe': r['class']} for r in generated], hide_index=True)
		else:
			st.info('Nenhuma regra automática necessária ou condições ainda não salvas no Editor de zonas.')
		for warning in dict.fromkeys([*st.session_state.get('a3_rules_auto_warnings', []), *warnings]):
			st.warning(warning)
		if any('monitoring' not in z for z in zones):
			st.warning('Há zonas sem condições aprovadas. Salve as condições no Editor de zonas.')
		st.caption('O JSON abaixo já inclui as regras automáticas. Edite condições automáticas no Editor de zonas. Regras manuais são mantidas; revise referências antigas e sobreposições antes de publicar.')
		if st.checkbox('Mostrar criação de regras complementares (opcional)', key='a3_show_manual_rules'):
			_render_zone_rule_builder()
		rules_text = st.text_area('Conteúdo JSON de RULES (revise zonas e limites)',
			key=_RULES_TEXT_KEY, height=260)
		c1, c2 = st.columns(2)
		with c1:
			if st.button('Validar e salvar rascunho RULES', key='a3_save_s2_rules'):
				try:
					save_draft(validate_current_zone_rules(json.loads(rules_text), load_zones()))
					st.success('Rascunho de qualificação A3 validado e salvo localmente.')
				except (ValueError, TypeError, OSError, json.JSONDecodeError) as exc:
					record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
					st.error(str(exc))
		with c2:
			if st.button('Salvar e registrar versão RULES', key='a3_register_s2_rules'):
				try:
					data = validate_current_zone_rules(json.loads(rules_text), load_zones())
					result = register_artifact('RULES', data, rules_registry, min_version=max(int(os.getenv('A3_RULES_MIN_VERSION','1')), state().get('remote_rules_floor',1)))
					save_draft(data)
					st.session_state['a3_last_rules_artifact'] = result['version']
					st.session_state['a3_rules_version'] = result['version']
					st.success(f"RULES {result['version']} registrado em {result['path']}")
				except (ValueError, TypeError, OSError, KeyError, json.JSONDecodeError) as exc:
					record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
					st.error(str(exc))
		version = st.text_input('Versão RULES registrada',
			value=st.session_state.get('a3_last_rules_artifact', ''), key='a3_rules_version')
		st.caption('A versão registrada é preenchida automaticamente. Antes de START o A3 reenvia automaticamente as regras vigentes. O envio é bloqueado se o rascunho ou as condições das zonas mudaram. Resposta esperada: ods.s2.rules.reply.')
		confirmed = st.checkbox('Confirmei com o responsável do S2 que este envio contém o conjunto completo de regras autorizado para a instância.', key='a3_confirm_rules_replacement')
		if st.button('Enviar comando ods.s2.rules.command (após registro)', key='a3_send_rules', disabled=not confirmed):
			try:
				if not broker.strip():
					raise ValueError('Configure Kafka para envio real')
				registered = {'rules': load_registered_rules(rules_registry, version.strip())}
				current = validate_current_zone_rules(json.loads(rules_text), load_zones())
				if {r['rule_id']: r for r in registered['rules']} != {r['rule_id']: r for r in current['rules']}:
					raise ValueError('A versão registrada não corresponde ao rascunho atual. Registre uma nova versão antes de enviar.')
				save_draft(current)
				result = synchronize(broker.strip(), version=version.strip(), rules=registered['rules'], require_zones=False)
				st.success('S2 confirmou todos os IDs do comando RULES.')
				st.json(result)
			except (ValueError, TypeError, OSError, RuntimeError, TimeoutError, json.JSONDecodeError) as exc:
				record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
				st.error(f'Não foi possível confirmar aceitação de RULES no S2: {exc}')
	with st.expander('ROUTING: definir como o S3 transforma eventos em alertas', expanded=False):
		st.caption('ROUTING permite alertas automáticos S2→S3 e NÃO deve ser ativado para os mesmos eventos tratados por comandos A3→S3. Para a matriz contextual, prefira configurar destinatários/canais na página Alertas S3.')
		routing_text = st.text_area('Conteúdo JSON ROUTING',
			value=json.dumps({'routes': []}, ensure_ascii=False, indent=2), height=260)
		st.warning('O S3 atual carrega ROUTING de arquivo na partida. Combine o conjunto completo de rotas com VER-3; preencha somente rotas aprovadas para a implantação. Uma rota por tipo/status pode abranger outras aplicações.')
		routing_version = st.text_input('Versão ROUTING acordada para entrega manual', key='a3_manual_routing_version', placeholder='routing-a3-N')
		if st.button('Gerar JSON ROUTING para entrega manual', key='a3_export_routing'):
			try:
				st.session_state['a3_manual_routing'] = export_routing(json.loads(routing_text), routing_version.strip())
				st.success('Arquivo local gerado. Nenhuma publicação Kafka foi feita.')
			except (ValueError, TypeError, OSError) as exc:
				record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
				st.error(str(exc))
		result = st.session_state.get('a3_manual_routing')
		if result:
			st.caption(f'Versão exportada: {result["version"]} | SHA-256: {result["sha256"]}')
			st.download_button('Baixar versão ROUTING exportada', data=result['content'], file_name=result['version'] + '.json', mime='application/json', key='a3_download_routing')
			st.caption('Entregue o arquivo e o hash ao responsável S3. Somente a confirmação da configuração e o teste real comprovam aplicação.')
		if st.button('Validar e registrar versão imutável ROUTING', key='a3_register_routing'):
			try:
				result = register_artifact('ROUTING', validate_routing(json.loads(routing_text)), registry)
				st.session_state['a3_last_routing_artifact'] = result['version']
				st.success(f"ROUTING {result['version']} registrado em {result['path']}")
			except (ValueError, TypeError, OSError, KeyError, json.JSONDecodeError) as exc:
				record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
				st.error(str(exc))
	st.divider()
	st.subheader('Anunciar um artefato já registrado (ods.artifact.published)')
	version = st.text_input('Versão imutável (rules-a3-N ou routing-a3-N)', key='a3_artifact_version_announce')
	st.caption('Broker confirma publicação; isso não comprova que S2/S3 carregaram a versão. Registro/identificador e política de carregamento devem estar alinhados à instância. Não anuncie versões somente locais.')
	if st.button('Publicar anúncio explicitamente', key='a3_publish_general_artifact'):
		try:
			if version.strip().startswith('rules-a3-'):
				validate_current_zone_rules({'rules': load_registered_rules(registry, version.strip())}, load_zones())
			message = publish_registered(registry, version.strip(), broker.strip())
			st.success(f'Kafka confirmou anúncio {message["payload"]["artifact_version"]}.')
		except (ValueError, TypeError, OSError, RuntimeError, TimeoutError, KeyError, json.JSONDecodeError) as exc:
			record('S2/S3', 'contracts', f"{type(exc).__name__}: {exc}", "ERROR")
			st.error(f'Falha ao publicar: {exc}')
