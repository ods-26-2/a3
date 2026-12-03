import json
import streamlit as st
from services.logging_config import read_logs


def render_debug_logs():
    st.title('Logs de execução — A3')
    st.caption('Logs locais do A3 e registro HTTP; não são os logs internos dos serviços remotos. Horários UTC.')
    if st.button('Limpar visualização (preserva arquivos)'):
        rows = read_logs()
        st.session_state['a3_log_cutoff'] = rows[-1]['time'] if rows else ''
    @st.fragment(run_every=3)
    def panel():
        rows = read_logs()
        rows = [r for r in rows if r['time'] > st.session_state.get('a3_log_cutoff', '')]
        levels = st.multiselect('Nível', ['DEBUG','INFO','WARNING','ERROR','CRITICAL'], default=['INFO','WARNING','ERROR','CRITICAL'])
        comp = st.selectbox('Componente', ['Todos'] + sorted({r['component'] for r in read_logs(limit=100000)}))
        search = st.text_input('Pesquisar operação ou mensagem').casefold()
        health = st.checkbox('Incluir healthchecks HTTP antigos bem-sucedidos', value=False)
        filtered = read_logs(predicate=lambda r: r['time'] > st.session_state.get('a3_log_cutoff', '') and r['level'] in levels and (comp == 'Todos' or comp == r['component']) and search in json.dumps(r, ensure_ascii=False).casefold() and (health or not (r['component']=='A3 registry' and 'GET /healthz ' in r['detail'] and '" 200 ' in r['detail'])))
        st.dataframe(filtered[::-1], hide_index=True, use_container_width=True)
        if filtered:
            index = st.number_input('Detalhar linha (1 = mais recente)', min_value=1, max_value=len(filtered), value=1)
            st.json(filtered[-int(index)])
        st.download_button('Baixar logs filtrados', '\n'.join(json.dumps(r, ensure_ascii=False) for r in filtered), 'a3.log', 'text/plain')
    panel()
