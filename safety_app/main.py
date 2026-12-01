"""A3 live application. Kafka and real upstream/downstream services are mandatory."""
import os
import streamlit as st

from theme import CUSTOM_CSS
from components.layout import render_header
from pages.zone_editor import render_zone_editor_page
from pages.dashboard import render_dashboard_page
from pages.clips import render_clips_page
from pages.risk_matrix import render_risk_matrix_page
from pages.contracts import render_contracts_page
from pages.alerts import render_alerts_page
from pages.connectivity import render_connectivity_page
from services.kafka_engine import A3KafkaEngine
from services.kafka_config import get_kafka_bootstrap_servers
from services.operational_readiness import operational_readiness

@st.cache_resource(show_spinner=False)
def get_kafka_engine(brokers, publish_alerts):
    """One Kafka consumer per Streamlit server process, shared across sessions."""
    engine = A3KafkaEngine(brokers=brokers, publish_alerts=publish_alerts)
    engine.start()
    return engine

def main():
    st.set_page_config(page_title='Sistema de Monitoramento Zonas de Risco', layout='wide')
    st.markdown(CUSTOM_CSS, unsafe_allow_html=True)
    brokers = get_kafka_bootstrap_servers()
    readiness_errors = operational_readiness()
    wants_alerts = os.getenv('A3_PUBLISH_S3_ALERTS', '0').strip() == '1'
    exclusive = os.getenv('A3_S3_COMMANDS_EXCLUSIVE', '0').strip() == '1'
    publish_alerts = wants_alerts and exclusive
    if wants_alerts and not exclusive:
        st.warning('Envio de comandos A3→S3 bloqueado: defina A3_S3_COMMANDS_EXCLUSIVE=1 somente após desabilitar o ROUTING automático equivalente no S3.')
    engine = None
    if readiness_errors:
        st.warning('A3 está em modo de configuração. Nenhum evento será consumido nem classificado até que os requisitos operacionais abaixo sejam atendidos.')
        for error in readiness_errors:
            st.error(error)
    else:
        try:
            engine = get_kafka_engine(brokers, publish_alerts)
            if engine.last_error:
                raise RuntimeError(engine.last_error)
            st.sidebar.success('Kafka conectado; consumidor A3 ativo.')
            st.sidebar.caption(f'Broker: {brokers}')
            st.sidebar.caption('Publicação A3→S3 habilitada' if publish_alerts else 'Publicação A3→S3 desabilitada')
            st.sidebar.button('Atualizar eventos Kafka', key='a3_refresh_kafka')
        except Exception as exc:
            st.error(f'Não foi possível iniciar o A3 conectado ao Kafka: {exc}')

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
            st.info('Dashboard indisponível até a conclusão da configuração operacional.')
            return
        render_dashboard_page(engine.snapshot_violations(), clips_page=clips_page,
            matrix_audit=engine.snapshot_decisions(), alerts_page=alerts_page)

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
        st.Page(render_connectivity_page, title='Diagnóstico Kafka', icon='🌐'),
        alerts_page,
        clips_page,
    ])
    navigation.run()

if __name__ == '__main__':
    main()
