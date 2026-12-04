"""Operational dashboard, without performance or diagnostics panels."""
import pandas as pd
import streamlit as st
from components.violations_table import render_violations_table_component
from services.dashboard_view import GRADE


def render_dashboard_page(df_violations: pd.DataFrame, clips_page=None, matrix_audit=None, alerts_page=None, events=()):
    st.subheader('Visão geral')
    st.caption('Histórico recente de violações qualificadas, incluindo execuções anteriores.')
    grades = df_violations.get('Grau de violação',pd.Series(dtype=int))
    cols=st.columns(4)
    cols[0].metric('Ocorrências',len(df_violations))
    for col, grade in zip(cols[1:], (1,2,3)):
        col.metric(GRADE[grade],int((grades==grade).sum()))
    if df_violations.empty:
        st.info('Nenhuma ocorrência registrada no histórico exibido.')
        return
    render_violations_table_component(df_violations,clips_page=clips_page,alerts_page=alerts_page,events=events)
