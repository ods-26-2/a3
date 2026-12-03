"""Operational dashboard; only the S2 Kafka projection feeds the charts."""
import pandas as pd
import streamlit as st

from components.violations_table import render_violations_table_component
from components.violations_chart import render_violations_chart_component, render_registration_latency_component


def render_dashboard_page(df_violations: pd.DataFrame, clips_page=None,
        matrix_audit=None, alerts_page=None):
    st.title('Monitoramento de zonas de risco')
    st.caption('Ocorrências recebidas do S2 via Kafka e classificadas pela matriz A3.')
    if df_violations.empty:
        st.info('Nenhuma violação qualificada disponível no histórico local. Aguardando eventos do S2.')
    else:
        render_violations_table_component(df_violations, clips_page=clips_page,
            alerts_page=alerts_page)
    render_registration_latency_component(df_violations)
    if not df_violations.empty:
        render_violations_chart_component(df_violations)
    if matrix_audit:
        with st.expander('Auditoria de decisões S2 → A3', expanded=False):
            rows = [{'event_id': event_id,
                'grau': decision.get('grade'), 'severidade': decision.get('severity'),
                'ação': decision.get('action'), 'regra': decision.get('matched_rule'),
                'risco': decision.get('risk_level'), 'política': decision.get('policy_version'),
                'motivos': '; '.join(decision.get('reasons', []))}
                for event_id, decision in matrix_audit.items()]
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
