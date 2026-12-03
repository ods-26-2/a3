"""Live S4 clip lookup. No fixtures or local demo media are exposed."""
from services.logging_config import record
import streamlit as st
from services.clips import query_s4, playable_url, s4_media_url
from components.b6_video_player import render_b6_video_player

def render_clips_page():
    st.title('Clipes de eventos')
    st.caption('Consulta de descritores via Kafka (ods.s4.clip.query); recuperação da mídia pela API HTTP do S4.')
    incoming_id = st.session_state.get('a3_clip_event_id', '')
    if st.session_state.get('a3_last_incoming_clip_id') != incoming_id:
        st.session_state['a3_event_lookup'] = incoming_id
        st.session_state['a3_last_incoming_clip_id'] = incoming_id
        st.session_state.pop('a3_s4_clips', None)
        st.session_state.pop('a3_clips_for', None)
    if 'a3_event_lookup' not in st.session_state:
        st.session_state['a3_event_lookup'] = incoming_id
    event_id = st.text_input('ID do evento S2', key='a3_event_lookup').strip()
    auto_lookup = bool(st.session_state.pop('a3_clip_auto_lookup', False))
    if st.button('Consultar clipes no S4', type='primary') or auto_lookup:
        st.session_state.pop('a3_s4_clips', None)
        st.session_state['a3_clips_for'] = event_id
        if not event_id:
            st.warning('Informe um event_id.')
        else:
            try:
                with st.spinner('Consultando S4 pelo Kafka...'):
                    st.session_state['a3_s4_clips'] = query_s4(event_id=event_id)
            except Exception as exc:
                record('S4', 'clips', f"{type(exc).__name__}: {exc}", "ERROR")
                st.error(f'Consulta S4 não confirmada: {exc}')
    if st.session_state.get('a3_clips_for') != event_id:
        st.info('Informe um event_id e consulte os clipes.')
        return
    clips = st.session_state.get('a3_s4_clips')
    if clips is None:
        st.info('Aguardando consulta explícita ao S4.')
        return
    if not clips:
        st.warning('S4 não retornou clipes disponíveis para este evento. O clipe pode não ter sido extraído ou ter expirado.')
        return
    labels = [f"{item.get('clip_id', 'sem ID')} · {item.get('media_type', 'CLIP')}" for item in clips]
    index = st.selectbox('Clipes encontrados', range(len(clips)),
        format_func=lambda i: labels[i], key=f'a3_clip_choice_{event_id}')
    clip = clips[index]
    st.json(clip, expanded=False)
    st.caption(f"Janela: {clip.get('start_time', '—')} → {clip.get('end_time', '—')} · "
        f"Expira: {clip.get('expires_at') or 'não informado'}")
    try:
        url = playable_url(clip.get('media_uri') or clip.get('media_url'))
        if not url:
            url = s4_media_url(clip)
        render_b6_video_player(url)
    except (ValueError, RuntimeError) as exc:
        record('S4', 'clips', f"{type(exc).__name__}: {exc}", "ERROR")
        st.error(f'Não foi possível obter a mídia do S4: {exc}')
