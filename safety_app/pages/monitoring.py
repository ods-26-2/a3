"""Simple controls for an operator; reuse the existing START/STOP guard."""
import os
import streamlit as st
from pages.connectivity import control_resources
from services.kafka_config import get_kafka_bootstrap_servers
from services.rules_sync import start_ready
from services.logging_config import redact, record
from services.zone_apply import current_configuration
from services.zones import load_zones


def render_monitoring(engine):
    broker = get_kafka_bootstrap_servers()
    control, observer = control_resources(broker, os.getenv('A3_SOURCE_ID','VER6'))
    with st.container(border=True):
        st.subheader('Monitoramento')
        current = control.snapshot()
        if current['uncertain']:
            st.warning('Solicitação não confirmada. Utilize Parar monitoramento para cancelar a solicitação.')
        elif current['renewing']:
            st.success('Monitoramento solicitado · aguardando ou recebendo eventos')
        elif current['draining']:
            st.info('Finalizando o processamento das ocorrências')
        else:
            st.caption('Monitoramento não solicitado neste servidor.')
        if current['deadline_at'] and current['renewing']:
            st.caption('A solicitação será encerrada automaticamente no limite configurado.')
        try:
            zones = load_zones()
            configured = bool(zones) and current_configuration(zones)
        except Exception:
            configured = False
        available = bool(broker and engine and engine.is_ready() and configured)
        if not configured and not current['busy']:
            st.warning('Aplique a configuração no Editor de Zonas antes de iniciar.')
        elif not available and not current['busy']:
            st.warning('Serviço de monitoramento indisponível. Consulte Configurações avançadas.')
        duration = st.number_input('Duração máxima (minutos)', min_value=1,max_value=120,
            value=max(1,min(120,int(os.getenv('A3_UI_DURATION_MIN','30')))),step=1,disabled=current['busy'],key='a3_ui_duration')
        left,right = st.columns(2)
        if left.button('Iniciar monitoramento',type='primary',use_container_width=True,
                       disabled=not available or current['busy'],key='a3_start_monitoring'):
            try:
                with st.spinner('Preparando o monitoramento…'):
                    start_ready(broker,engine,control,observer,int(os.getenv('A3_UI_TTL_SEC','60')),int(duration)*60)
                st.rerun()
            except Exception as exc:
                record('A3','Iniciar monitoramento',exc,'ERROR'); st.error('Não foi possível iniciar: '+redact(exc))
        if right.button('Parar monitoramento',use_container_width=True,
                        disabled=not broker or not(current['renewing'] or current['uncertain']),key='a3_stop_monitoring'):
            try:
                control.stop(); st.rerun()
            except Exception as exc:
                st.error('Parada não confirmada: '+redact(exc))
