"""Live S4 evidence, using durable descriptors and asynchronous lookup."""
import streamlit as st
from services.logging_config import record
from services.clips import s4_media_url, probe_media
from services.clip_catalog import ClipCatalog, validate_clip
from services.s4_lookup import submit_lookup
from components.b6_video_player import render_b6_video_player
from datetime import datetime, timezone


def render_clips_page():
    st.title('Clipes de eventos')
    st.caption('Descritores reais do S4 por Kafka; reprodução pela API HTTP do S4. A consulta não bloqueia o consumidor de violações.')
    incoming_id = st.session_state.get('a3_clip_event_id', '')
    if st.session_state.get('a3_last_incoming_clip_id') != incoming_id:
        st.session_state['a3_event_lookup'] = incoming_id
        st.session_state['a3_last_incoming_clip_id'] = incoming_id
    if 'a3_event_lookup' not in st.session_state:
        st.session_state['a3_event_lookup'] = incoming_id
    event_id = st.text_input('ID do evento S2', key='a3_event_lookup').strip()
    catalog = ClipCatalog()
    if st.session_state.get('a3_clips_for') != event_id:
        st.session_state['a3_clips_for'] = event_id
        st.session_state.pop('a3_s4_query_error', None)
        st.session_state.pop('a3_s4_query_empty', None)
    job = st.session_state.get('a3_s4_job')
    busy = job is not None and not job[1].done()
    auto = bool(st.session_state.pop('a3_clip_auto_lookup', False))
    if st.button('Consultar / atualizar clipes no S4', type='primary', disabled=busy) or auto:
        if not event_id:
            st.warning('Informe um event_id.')
        elif not busy:
            try:
                # Prefer a real published descriptor on navigation; explicit button
                # always refreshes against the authoritative S4 repository.
                if not auto or not catalog.for_event(event_id):
                    st.session_state['a3_s4_job'] = (event_id, submit_lookup(event_id))
                    st.session_state.pop('a3_s4_query_error', None)
                    st.session_state.pop('a3_s4_query_empty', None)
            except Exception as exc:
                st.session_state['a3_s4_query_error'] = str(exc)
    if not event_id:
        st.info('Selecione uma ocorrência no Dashboard ou informe seu ID.')
        return

    @st.fragment(run_every=1.0)
    def result_panel():
        job = st.session_state.get('a3_s4_job')
        if job is not None and job[1].done():
            try:
                clips = catalog.replace_event(job[0], job[1].result())
                if job[0] == event_id:
                    st.session_state['a3_s4_query_empty'] = not clips
                    st.session_state.pop('a3_s4_query_error', None)
            except Exception as exc:
                record('S4', 'clips', f'{type(exc).__name__}: {exc}', 'ERROR')
                if job[0] == event_id:
                    st.session_state['a3_s4_query_error'] = str(exc)
            finally:
                st.session_state.pop('a3_s4_job', None)
            # Rerun once to re-enable the button outside this fragment.
            st.rerun()
        if job is not None:
            st.info('Consulta S4 em andamento; aguardando resposta correlacionada.')
        error = st.session_state.get('a3_s4_query_error')
        if error:
            st.error(f'Consulta S4 não confirmada: {error}')
        clips = catalog.for_event(event_id)
        if not clips:
            if st.session_state.get('a3_s4_query_empty'):
                st.warning('S4 respondeu: nenhum clipe disponível para este evento.')
            elif not error and job is None:
                st.info('Nenhum descritor local disponível. Consulte S4 ou aguarde a publicação do clipe.')
            return
        labels = [f"{c['clip_id']} · {c.get('media_type', 'CLIP')}" for c in clips]
        index = st.selectbox('Clipes encontrados', range(len(clips)), format_func=lambda i: labels[i], key=f'a3_clip_choice_{event_id}')
        clip = clips[index]
        st.json(clip, expanded=False)
        st.caption(f"Janela: {clip['start_at']} → {clip['end_at']} · Expira: {clip['expires_at']}")
        st.caption('Descritor do S4; a disponibilidade HTTP e o conteúdo da evidência dependem do S4.')
        # Explicit selection avoids reloading the B6 video on each fragment tick.
        if st.button('Abrir clipe selecionado', key=f'a3_play_{event_id}'):
            st.session_state['a3_selected_clip'] = (event_id, clip)
            st.rerun()
    result_panel()
    selected = st.session_state.get('a3_selected_clip')
    if selected and selected[0] == event_id:
        clip = selected[1]
        try:
            if validate_clip(clip, event_id) <= datetime.now(timezone.utc) or clip not in catalog.for_event(event_id):
                return
            url = s4_media_url(clip)
            st.markdown(f'[Abrir mídia HTTP do S4]({url})')
            if st.button('Verificar acesso HTTP à mídia', key=f'a3_s4_probe_{clip["clip_id"]}'):
                try:
                    code, kind = probe_media(clip)
                    st.success(f'S4 respondeu HTTP {code} ({kind}) ao servidor A3. Não comprova a reprodução no navegador.')
                except Exception as exc:
                    record('S4', 'Verificação HTTP mídia', exc, 'WARNING')
                    st.error(f'Acesso HTTP não confirmado: {exc}')
            if clip.get('media_type') == 'SNAPSHOT':
                st.image(url)
            else:
                render_b6_video_player(url)
        except (ValueError, RuntimeError) as exc:
            st.error(f'Não foi possível obter a mídia do S4: {exc}')
