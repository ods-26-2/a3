"""A3 operational application: only real service inputs and saved configuration."""
import os
import pandas as pd
import streamlit as st

from theme import CUSTOM_CSS
from components.layout import render_header
from pages.zone_editor import render_zone_editor_page
from pages.debug_logs import render_debug_logs
from services.logging_config import record, redact
from pages.dashboard import render_dashboard_page
from pages.clips import render_clips_page
from pages.risk_matrix import render_risk_matrix_page
from pages.contracts import render_contracts_page
from pages.alerts import render_alerts_page
from pages.connectivity import render_connectivity_page
from services.kafka_engine import A3KafkaEngine, DISPLAY_COLUMNS
from services.kafka_config import get_kafka_bootstrap_servers
from services.operational_readiness import operational_readiness
from services.rules_sync import owns_event
from services.live_configuration import load_live_risk_policy, load_live_delivery_policy


@st.cache_resource(show_spinner=False)
def get_kafka_engine(brokers, publish_alerts):
    """One consumer per server process; no demo configuration fallback."""
    engine = A3KafkaEngine(brokers=brokers, publish_alerts=publish_alerts,
        policy_provider=load_live_risk_policy,
        delivery_policy_provider=load_live_delivery_policy, event_filter=owns_event)
    record("A3", "Consumidor operacional", "Inicializando")
    engine.start()
    record("A3", "Consumidor operacional", "Consumidor iniciado")
    return engine


def main():
    st.set_page_config(page_title='Sistema de Monitoramento de Zonas de Risco', layout='wide')
    st.markdown(CUSTOM_CSS, unsafe_allow_html=True)
    brokers = get_kafka_bootstrap_servers()
    readiness_errors = operational_readiness()
    wants_alerts = os.getenv('A3_PUBLISH_S3_ALERTS', '0').strip() == '1'
    exclusive = os.getenv('A3_S3_COMMANDS_EXCLUSIVE', '0').strip() == '1'
    publish_alerts = wants_alerts and exclusive
    if wants_alerts and not exclusive:
        st.warning('Envio de comandos A3→S3 bloqueado: confirme a exclusividade do encaminhamento antes de habilitá-lo.')
    engine = None
    if readiness_errors:
        st.sidebar.warning('Configuração operacional pendente')
        with st.expander('Requisitos para iniciar o monitoramento', expanded=True):
            for error in readiness_errors:
                st.error(error)
    else:
        try:
            candidate = get_kafka_engine(brokers, publish_alerts)
            if not candidate.is_ready():
                candidate.start()
            if not candidate.is_ready():
                raise RuntimeError(candidate.last_error or "Sem atribuição de partições Kafka")
            engine = candidate
            st.sidebar.success('Kafka conectado; consumidor A3 iniciado.')
            st.sidebar.caption(f'Broker: {brokers}')
            st.sidebar.caption('Aguardando dados dos componentes quando não houver ocorrências.')
            lag = engine.consumer_lag()
            if lag:
                with st.sidebar.expander('Atraso do consumidor A3 (mensagens)'):
                    st.json(lag)
            st.sidebar.caption('Publicação A3→S3 habilitada' if publish_alerts else 'Publicação A3→S3 desabilitada')
            st.sidebar.button('Atualizar eventos Kafka', key='a3_refresh_kafka')
        except Exception as exc:
            engine = None
            st.sidebar.error('Consumidor Kafka indisponível')
            record("Kafka", "Consumidor operacional", exc, "ERROR")
            st.error(f'Não foi possível utilizar o consumidor Kafka: {redact(exc)}')

    def show_clips():
        render_header()
        render_clips_page()

    def show_alerts():
        render_header()
        render_alerts_page(engine=engine, clips_page=clips_page)

    clips_page = st.Page(show_clips, title='Clipes', icon='🎬', url_path='clips')
    alerts_page = st.Page(show_alerts, title='Alertas S3', icon='🚨', url_path='alerts')

    def show_dashboard():
        render_header()
        if engine is None:
            st.info('Monitoramento indisponível. Configure as zonas e a matriz de risco, e verifique a conexão Kafka.')
            render_dashboard_page(pd.DataFrame(columns=DISPLAY_COLUMNS))
            return
        @st.fragment(run_every=1.0)
        def live_dashboard():
            render_dashboard_page(engine.snapshot_violations(for_dashboard=True), clips_page=clips_page,
                matrix_audit=engine.snapshot_decisions(), alerts_page=alerts_page)
        live_dashboard()

    def show_zone_editor():
        render_header()
        render_zone_editor_page()

    def show_risk_matrix():
        render_header()
        render_risk_matrix_page()

    def show_contracts():
        render_header()
        render_contracts_page()

    navigation = st.navigation([
        st.Page(show_dashboard, title='Dashboard', icon='📊', default=True),
        st.Page(show_zone_editor, title='Editor de zonas', icon='🗺️'),
        st.Page(show_risk_matrix, title='Matriz de decisão', icon='🛡️'),
        st.Page(show_contracts, title='RULES / ROUTING', icon='📋'),
        st.Page(lambda: render_connectivity_page(engine), title='Diagnóstico operacional', icon='🌐'),
        st.Page(render_debug_logs, title="Logs de execução", icon="🧾"),
        alerts_page,
        clips_page,
    ])
    try:
        navigation.run()
    except Exception as exc:
        record("A3", "Interface", f"{type(exc).__name__}: {exc}", "ERROR")
        st.error("Erro na interface: " + redact(exc))


if __name__ == '__main__':
    main()
