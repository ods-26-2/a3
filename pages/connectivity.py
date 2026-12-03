"""Operator-controlled preflight; no fabricated health checks."""
import os
import streamlit as st
from services.diagnostics import TOPICS, preflight, RuntimeObserver
from services.simulation_control import SimulationControl
from services.kafka_config import get_kafka_bootstrap_servers
from services.logging_config import record, redact


@st.cache_resource(show_spinner=False)
def control_resources(broker, source):
    observer = RuntimeObserver(broker, source)
    return SimulationControl(broker, on_end=observer.stop), observer


def render_connectivity_page():
    st.title('Diagnóstico operacional — VER6')
    broker = get_kafka_bootstrap_servers()
    source = os.getenv('A3_SOURCE_ID', 'VER6')
    control, observer = control_resources(broker, source)
    st.caption('Consulta contratos existentes e grupos Kafka de S1/S2 sem iniciar VER6. Online (Kafka) indica consumidor conectado, não prova processamento. Avanço de offsets é atividade global dos tópicos, sem atribuição ao VER6.')
    if st.button('Executar diagnóstico', type='primary'):
        with st.spinner('Consultando configurações e interfaces existentes…'):
            st.session_state['a3_preflight'] = preflight(broker)
    if 'a3_preflight' in st.session_state:
        rows, topics = st.session_state['a3_preflight']
        st.dataframe(rows, hide_index=True, use_container_width=True)
        with st.expander('Tópicos Kafka (somente metadados)'):
            st.dataframe(topics, hide_index=True)
    st.subheader('Controle da simulação')
    st.info('START solicita VER6 ao I1; sem force. HEARTBEAT renova a sessão ativa, não confirma fila ou GPU. STOP cancela a solicitação; o ACK é apenas do broker.')
    authorized = st.checkbox('Confirmo que posso solicitar a execução VER6 na Jetson')
    ttl = st.number_input('TTL (s)', min_value=15, max_value=600, value=60)
    duration = st.number_input('Duração máxima da solicitação (min)', min_value=1, max_value=120, value=30)
    snapshot = control.snapshot()
    left, right = st.columns(2)
    if left.button('Iniciar simulação', type='primary', disabled=not authorized or snapshot['renewing'] or not broker):
        # Observation failure is informational and does not block I1 start.
        try:
            observer.start()
        except Exception as exc:
            st.warning('Observação indisponível: ' + redact(exc))
        try:
            control.start(int(ttl), int(duration)*60)
            st.success('START entregue ao broker; processamento ainda não confirmado.')
        except Exception as exc:
            observer.stop()
            st.error('START não confirmado: ' + redact(exc))
    if right.button('Parar simulação', disabled=not authorized or not broker):
        try:
            control.stop()
            st.success('STOP entregue ao broker; encerramento ainda não confirmado.')
        except Exception as exc:
            st.error('STOP não confirmado: ' + redact(exc))
        finally:
            observer.stop()
    @st.fragment(run_every=3)
    def runtime():
        current = control.snapshot()
        st.write('**Solicitação:** ' + current['state'])
        if not current['renewing'] and observer.thread and observer.thread.is_alive():
            observer.stop()
        if observer.error:
            st.warning('Observador: ' + observer.error)
        rows, samples = observer.observation.snapshot()
        st.caption('Evidências recebidas desde o início da observação; correlação por fonte/sessão/evento, sem confirmação de execução exclusiva. Ausência de evento não é falha.')
        if rows:
            st.dataframe(rows, hide_index=True, use_container_width=True)
            topic = st.selectbox('Inspecionar metadados JSON', sorted(samples), key='a3_debug_topic')
            st.json(samples[topic])
        else:
            st.info('Ainda sem mensagens correlacionadas à fonte configurada.')
        missing = sorted(set(TOPICS) - {r['Tópico'] for r in rows})
        with st.expander('Tópicos sem evidência observada'):
            st.write(missing)
    runtime()
