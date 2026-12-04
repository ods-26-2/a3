"""A3 operational application: only real service inputs and saved configuration."""
import os
import pandas as pd
import streamlit as st

from theme import CUSTOM_CSS
from pages.zone_editor import render_zone_editor_page, render_legacy_zone_delivery
from pages.debug_logs import render_debug_logs
from services.logging_config import record, redact
from pages.dashboard import render_dashboard_page
from pages.clips import render_clips_page
from pages.risk_matrix import render_risk_matrix_page
from pages.contracts import render_contracts_page
from pages.alerts import render_alerts_page, _render_route_editor
from pages.connectivity import render_connectivity_page
from pages.monitoring import render_monitoring
from components.violations_chart import render_registration_latency_component
from services.kafka_engine import A3KafkaEngine, DISPLAY_COLUMNS
from services.kafka_config import get_kafka_bootstrap_servers
from services.operational_readiness import operational_readiness
from services.rules_sync import owns_event
from services.live_configuration import load_live_risk_policy, load_live_delivery_policy


@st.cache_resource(show_spinner=False)
def get_kafka_engine(brokers, publish_alerts):
    engine = A3KafkaEngine(brokers=brokers, publish_alerts=publish_alerts,
        policy_provider=load_live_risk_policy,
        delivery_policy_provider=load_live_delivery_policy, event_filter=owns_event)
    record('A3','Consumidor operacional','Inicializando')
    engine.start()
    record('A3','Consumidor operacional','Consumidor iniciado')
    return engine


@st.cache_resource(show_spinner=False)
def get_history_view():
    # Local read projection only. Never start a second consumer or send commands.
    return A3KafkaEngine(brokers='',publish_alerts=False)


def main():
    st.set_page_config(page_title='A3 | Monitoramento de segurança',layout='wide')
    st.markdown(CUSTOM_CSS,unsafe_allow_html=True)
    brokers = get_kafka_bootstrap_servers()
    readiness_errors = operational_readiness()
    wants_alerts = os.getenv('A3_PUBLISH_S3_ALERTS','0').strip()=='1'
    exclusive = os.getenv('A3_S3_COMMANDS_EXCLUSIVE','0').strip()=='1'
    publish_alerts = wants_alerts and exclusive
    engine = None
    engine_error = None
    if not readiness_errors:
        try:
            candidate = get_kafka_engine(brokers,publish_alerts)
            if not candidate.is_ready(): candidate.start()
            if not candidate.is_ready(): raise RuntimeError(candidate.last_error or 'Sem atribuição de partições Kafka')
            engine = candidate
        except Exception as exc:
            engine_error = redact(exc)
            record('Kafka','Consumidor operacional',exc,'ERROR')
    history_view = engine if engine is not None else get_history_view()

    def show_dashboard():
        st.title('Dashboard')
        st.caption('Acompanhe as ocorrências e controle o monitoramento das áreas de segurança.')
        @st.fragment(run_every=1.0)
        def live_dashboard():
            render_monitoring(engine)
            render_dashboard_page(history_view.snapshot_violations(for_dashboard=True),
                clips_page=clips_page,alerts_page=alerts_page,events=history_view.snapshot_all_events())
        live_dashboard()

    def show_zones():
        render_zone_editor_page()

    def show_alerts():
        render_alerts_page(engine=engine,clips_page=clips_page)

    def show_clips():
        st.page_link(dashboard_page,label='Voltar ao Dashboard',icon=':material/arrow_back:')
        render_clips_page()

    def show_advanced():
        st.title('Configurações avançadas')
        st.caption('Administração, integrações e diagnóstico técnico.')
        section=st.selectbox('Seção',['Desempenho','Diagnóstico operacional','Logs de execução','Matriz de decisão','Rules e roteamento','Entrega de zonas','Destinatários de alertas'],key='a3_advanced_section')
        if section=='Desempenho':
            @st.fragment(run_every=3.0)
            def performance():
                df=history_view.snapshot_violations()
                render_registration_latency_component(df)
                if engine:
                    st.write('Atraso do consumidor (mensagens)'); st.json(engine.consumer_lag())
                if not df.empty:
                    st.subheader('Medições detalhadas')
                    seconds=df.copy()
                    for field in ('Latência (ms)','Latência Dashboard (ms)'):
                        seconds[field.replace('(ms)','(s)')]=(seconds[field]/1000).round(3)
                    st.dataframe(seconds,hide_index=True)
                    st.download_button('Exportar medições completas',seconds.to_csv(index=False),'a3_desempenho.csv','text/csv')
                st.subheader('Auditoria de decisões')
                decisions=history_view.snapshot_decisions()
                if decisions:
                    st.dataframe(pd.DataFrame([{'event_id':eid,**d,'reasons':'; '.join(d.get('reasons',[]))} for eid,d in decisions.items()]),hide_index=True)
            performance()
        elif section=='Diagnóstico operacional':
            for error in readiness_errors: st.error(error)
            if engine_error: st.error(engine_error)
            if wants_alerts and not exclusive: st.warning('Comandos S3 bloqueados: exclusividade não configurada.')
            render_connectivity_page(engine)
        elif section=='Logs de execução': render_debug_logs()
        elif section=='Matriz de decisão': render_risk_matrix_page()
        elif section=='Rules e roteamento': render_contracts_page()
        elif section=='Entrega de zonas': render_legacy_zone_delivery()
        else: _render_route_editor()

    dashboard_page=st.Page(show_dashboard,title='Dashboard',icon=':material/dashboard:',default=True)
    zones_page=st.Page(show_zones,title='Editor de Zonas',icon=':material/map:',url_path='zones')
    alerts_page=st.Page(show_alerts,title='Alertas',icon=':material/notifications:',url_path='alerts')
    advanced_page=st.Page(show_advanced,title='Configurações avançadas',icon=':material/settings:',url_path='advanced')
    clips_page=st.Page(show_clips,title='Gravações',url_path='clips')
    navigation=st.navigation([dashboard_page,zones_page,alerts_page,advanced_page,clips_page],position='hidden')
    with st.sidebar:
        st.markdown('### A3 | Segurança')
        st.caption('Monitoramento de áreas de risco')
        st.divider()
        for page in (dashboard_page,zones_page,alerts_page): st.page_link(page)
        st.divider()
        st.page_link(advanced_page)
    try:
        navigation.run()
    except Exception as exc:
        record('A3','Interface',f'{type(exc).__name__}: {exc}','ERROR')
        st.error('Erro na interface: '+redact(exc))


if __name__=='__main__':
    main()
