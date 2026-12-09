"""A3 evidence browser: fresh lookup, bounded wait, explicit historical access."""
import os
from datetime import datetime, timezone
import streamlit as st
from components.b6_video_player import render_b6_video_player
from services.clip_catalog import validate_clip
from services.kafka_config import get_kafka_bootstrap_servers
from services.logging_config import record, redact
from services.s4_evidence import (archive_for_event, capture, expected_source, lookup,
	require_event, replay_status, submit, verify_playback, current_choices, evidence_labels, mark_wrong, iso, uuid_text)


def render_clips_page():
	st.title('Clipes de eventos')
	st.caption('S4: evidências por evento. Consultas anteriores são preservadas separadamente.')
	st.caption(f'Fonte: {expected_source()} | Kafka: {get_kafka_bootstrap_servers()} | HTTP: {os.getenv("A3_S4_HTTP_BASE_URL", "não configurado")}')
	s = st.session_state
	key = 'a3_evidence_v2'
	if key not in s:
		s[key] = {'event': '', 'job': None, 'fresh': None, 'selected': None, 'error': None, 'archive': False, 'generation': 0, 'replay': None}
	state = s[key]
	job = state['job']
	if job is not None and job[2].done():
		kind, eid, future = job
		state['job'] = None
		try:
			result = future.result()
			if state['event'] == eid:
				if kind == 'lookup':
					state['fresh'] = result
				elif kind == 'replay':
					state['replay'] = result
				elif kind == 'capture':
					state['fresh'] = [result['clip']]
					state['selected'] = ('nova captura', result)
				else:
					state['selected'] = (kind, result)
		except Exception as exc:
			record('A3/S4', 'Operação de evidência falhou', f'event_id={eid}; {type(exc).__name__}: {exc}', 'ERROR')
			if state['event'] == eid:
				state['error'] = redact(exc)

	incoming = s.get('a3_clip_event_id', '')
	auto = bool(s.pop('a3_clip_auto_lookup', False))
	if auto or incoming != s.get('a3_v2_last_incoming'):
		s['a3_v2_last_incoming'] = incoming
		if incoming:
			s['a3_v2_event_input'] = incoming
			s['a3_v2_pending_auto'] = incoming
	event_id = st.text_input('ID do evento S2', key='a3_v2_event_input', disabled=state['job'] is not None).strip().lower()
	if state['event'] != event_id:
		state.update(event=event_id, fresh=None, selected=None, error=None, archive=False, generation=state['generation']+1, replay=None)

	def start(kind, function, *args):
		state.update(selected=None, error=None)
		if kind == 'replay':
			state['replay'] = None
		if kind in ('lookup', 'capture'):
			state.update(fresh=None, archive=False, generation=state['generation']+1, replay=None)
		try:
			state['job'] = (kind, event_id, submit(function, event_id, *args))
		except Exception as exc:
			state['error'] = redact(exc)

	if state['job'] is None and s.get('a3_v2_pending_auto'):
		pending = s.pop('a3_v2_pending_auto')
		if pending.lower() == event_id:
			start('lookup', lookup)
	if st.button('Consultar / atualizar clipes no S4', type='primary', disabled=state['job'] is not None or not event_id):
		start('lookup', lookup)
	if state['job'] is not None:
		# The fragment exists only during an actual job; no video or previous result
		# is rendered here. A single full rerun consumes the completed future.
		@st.fragment(run_every=0.8)
		def pending_panel():
			active = state['job']
			if active is not None and active[2].done():
				st.rerun()
			st.info('Operação S4 em andamento. Aguardando resposta confirmada; nenhuma evidência antiga será exibida como resultado atual.')
		pending_panel()
		return
	if state['error']:
		st.error(str(state['error']))
	if not event_id:
		st.info('Selecione uma ocorrência no Dashboard ou informe o UUID de um teste anterior.')
		return
	try:
		event = require_event(event_id)
	except Exception as exc:
		st.warning(str(exc))
		# Keep older test metadata consultable without treating an unverified
		# source as an eligible live event or initiating a capture.
		try:
			archived = archive_for_event(uuid_text(event_id))
			if archived:
				st.caption('Metadados históricos locais — fonte não confirmada; consulta ao S4 e reprodução bloqueadas.')
				st.json(archived, expanded=False)
		except Exception as history_exc:
			st.caption(redact(history_exc))
		return
	st.caption(f'Evento: {event["event_id"]} | Fonte: {event["source_id"]} ({event["source_origin"]}) | Início original: {event["started_at"]}')
	st.caption(f'Sessão original S2: {event["session_id"] or "não informada"}')
	st.caption('O event_id original é preservado. Uma nova captura recebe outro clip_id; consultar o mesmo evento não regenera o vídeo.')
	wrong, captures = evidence_labels(event_id)
	if state['fresh'] is not None:
		st.success(f'Consulta/captura confirmada pelo S4: {len(state["fresh"])} descritor(es).')
		if not state['fresh']:
			st.info('Não há evidência disponível para este evento. O histórico local não foi apagado.')
	else:
		st.info('Nenhuma consulta atual confirmada para este evento.')

	def render_choices(clips, origin):
		if not clips:
			return
		choices = {c['clip_id']: c for c in clips}
		cid = st.selectbox('Clipes encontrados' if origin == 'atual' else 'Clipes históricos', list(choices),
			key=f'a3_v2_choice_{origin}_{event_id}_{state["generation"]}',
			format_func=lambda value: f'{value} · {choices[value].get("media_type", "CLIP")}' +
				(' · INCORRETO (histórico)' if value in wrong else ' · nova captura solicitada pelo A3' if value in captures else ''))
		clip = choices[cid]
		if cid in wrong:
			st.warning(wrong[cid] + ' Registro mantido somente como evidência histórica; não representa a câmera VER6.')
		if cid in captures:
			st.caption('Rastreabilidade da nova solicitação:')
			st.json(captures[cid], expanded=False)
		st.caption(f'Janela: {clip["start_at"]} → {clip["end_at"]} | Expira: {clip["expires_at"]}')
		st.caption('Metadados do descritor:')
		st.json(clip, expanded=False)
		expired = validate_clip(clip, event_id) <= datetime.now(timezone.utc)
		if expired:
			st.warning('Descritor expirado: metadados preservados, mídia sujeita à retenção do S4.')
		if st.button('Abrir clipe selecionado' if origin == 'atual' else 'Verificar e abrir clipe histórico',
				key=f'a3_v2_open_{origin}_{event_id}', disabled=expired):
			start(origin, verify_playback, clip)
			st.rerun()

	if state['fresh']:
		current = current_choices(event_id, state['fresh'])
		if len(current) != len(state['fresh']):
			st.warning('O S4 devolveu clipe(s) já identificado(s) como incorreto(s). Foram separados da lista atual, mas permanecem disponíveis no histórico.')
		if not current:
			st.warning('Nenhuma evidência atual elegível. Solicite nova captura com o replay correto.')
		render_choices(current, 'atual')
	with st.expander('Histórico local — testes anteriores', expanded=False):
		st.caption('Descritores arquivados, não resultados de uma nova consulta. A mídia depende da retenção e do conteúdo existente no S4.')
		if st.button('Mostrar descritores históricos', key='a3_v2_show_archive'):
			state['archive'] = True
		if state['archive']:
			try:
				archived = archive_for_event(event_id)
				if not archived:
					st.info('Não há descritor histórico local para este evento.')
				render_choices(archived, 'histórico')
			except Exception as exc:
				st.error(redact(exc))

	with st.expander('Solicitar nova evidência ao S4', expanded=False):
		st.warning('A operação cria um novo clipe, sem apagar o anterior. Só funciona se o replay VER6 cobrir o instante solicitado. Não inicia nem interrompe o P6.')
		if st.button('Verificar replay ativo no P6', key='a3_v2_verify_p6'):
			start('replay', replay_status)
			st.rerun()
		if state.get('replay'):
			st.caption('Última verificação; a captura fará uma nova verificação.')
			st.json(state['replay'])
		with st.form('a3_v2_capture_' + event_id):
			use_now = st.checkbox('Usar o instante atual (somente se a ocorrência correspondente estiver acontecendo agora no replay).')
			mapped = st.text_input('Instante correspondente no replay atual (opcional, ISO 8601 com fuso)',
				placeholder='2026-12-08T22:19:00-03:00')
			confirm = st.checkbox('Confirmei que o replay VER6 está sincronizado com o instante informado (ou com o horário original, se ainda disponível).')
			if st.form_submit_button('Solicitar nova captura'):
				if confirm:
					if use_now and mapped.strip():
						st.warning('Escolha apenas o instante atual ou um horário explícito.')
					else:
						start('capture', capture, iso(datetime.now(timezone.utc)) if use_now else mapped.strip() or None)
						st.rerun()
				else:
					st.warning('Confirme a sincronização antes de solicitar a captura.')

	selected = state['selected']
	if selected:
		origin, info = selected
		clip, url = info['clip'], info['url']
		if validate_clip(clip, event_id) > datetime.now(timezone.utc):
			st.subheader('Evidência selecionada')
			st.caption(f'Origem: {origin} | clip_id: {clip["clip_id"]} | associação evento/hash do descritor HTTP confirmada')
			st.warning('O S4 não informa recording_id/câmera no descritor consultado. A conferência HTTP não prova que o conteúdo visual pertence ao VER6.')
			if clip['clip_id'] in wrong:
				st.error(wrong[clip['clip_id']] + ' Reprodução apenas para auditoria histórica.')
			elif st.button('Marcar conteúdo incorreto (preservar histórico)', key='a3_v2_mark_' + clip['clip_id']):
				try:
					mark_wrong(event_id, clip['clip_id'])
					state['selected'] = None
					state['generation'] += 1
					st.rerun()
				except Exception as exc:
					st.error(redact(exc))
			st.markdown(f'[Abrir mídia HTTP do S4]({url})')
			if clip.get('media_type') == 'SNAPSHOT':
				st.image(url)
			else:
				render_b6_video_player(url)
