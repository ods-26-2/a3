"""A3 live dashboard: its only source is the S2/S3 Kafka projection."""
import pandas as pd
import streamlit as st

from components.violations_table import render_violations_table_component
from components.violations_chart import render_violations_chart_component

def render_dashboard_page(df_violations: pd.DataFrame, clips_page=None,
        matrix_audit=None, alerts_page=None):
    st.info('Eventos reais recebidos de S2 pelo Kafka e classificados pela matriz A3. '
            'O A3 não consome diretamente as saídas S1: o S2 consome essas mensagens e publica ods.s2.event/ods.s2.entity.')
    if df_violations.empty:
        st.warning('Nenhuma violação qualificada foi recebida do S2.')
    else:
        render_violations_table_component(df_violations, clips_page=clips_page,
            alerts_page=alerts_page)
    if matrix_audit:
        with st.expander('Auditoria de decisões S2 → A3', expanded=False):
            rows = [{'event_id': event_id,
                'grau': decision.get('grade'), 'severidade': decision.get('severity'),
                'ação': decision.get('action'), 'regra': decision.get('matched_rule'),
                'risco': decision.get('risk_level'), 'política': decision.get('policy_version'),
                'motivos': '; '.join(decision.get('reasons', []))}
                for event_id, decision in matrix_audit.items()]
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
    st.divider()
    render_violations_chart_component(df_violations)
