"""Operator-focused event table; original diagnostic fields remain in export."""
import hashlib
import pandas as pd
import streamlit as st
from services.dashboard_view import dashboard_rows


def render_violations_table_component(df: pd.DataFrame, clips_page=None, alerts_page=None, events=()):
    st.subheader('Ocorrências registradas')
    st.caption('Horário de Brasília · latência: início S2 até primeira publicação no Dashboard')
    display = dashboard_rows(df, events)
    ids = df['ID do evento'].astype(str)
    revision = hashlib.sha256('|'.join(ids).encode()).hexdigest()[:16]
    selection = st.dataframe(display, use_container_width=True, hide_index=True,
        on_select='rerun', selection_mode='single-row', key='a3_selected_violation_'+revision,
        column_config={'Confiança (%)':st.column_config.NumberColumn('Confiança (%)',format='%.1f%%'),
            'Latência (s)':st.column_config.NumberColumn('Latência (s)',format='%.2f s')})
    if selection.selection.rows:
        i = selection.selection.rows[0]
        row = df.iloc[i]; event_id = row['ID do evento']
        event = next((e for e in events if e['event_id']==event_id),{})
        decision = event.get('decision',{}); payload = event.get('payload',{})
        with st.container(border=True):
            st.markdown('**Detalhes da ocorrência**')
            st.write(str(display.iloc[i]['Zona'])+' · '+str(display.iloc[i]['Ocorrência']))
            reasons = decision.get('reasons',[])
            if reasons:
                for reason in reasons: st.write(reason)
            else: st.caption('Justificativa não disponível no registro.')
            c1,c2=st.columns(2)
            if clips_page is not None and c1.button('Ver gravação',key='open_event_clip'):
                st.session_state['a3_clip_event_id']=event_id
                st.session_state.pop('a3_s4_clips',None)
                st.session_state['a3_clip_auto_lookup']=True
                st.switch_page(clips_page)
            if alerts_page is not None and c2.button('Ver alertas',key='open_event_alerts'):
                st.session_state['a3_alert_event_id']=event_id
                st.switch_page(alerts_page)
            with st.expander('Identificadores e detalhes técnicos'):
                st.write({'event_id':event_id,'zone_id':row['Zona (ID)'],'entity_id':payload.get('entity_id'),
                    'regra':decision.get('matched_rule'),'política':decision.get('policy_version'),
                    'reincidências':decision.get('recurrence_count')})
    export = df.copy()
    for name in ('Zona','Confiança (%)','Latência (s)'): export[name]=display[name].to_numpy()
    lookup={e['event_id']:e for e in events}
    export['Motivos']=['; '.join(lookup.get(e,{}).get('decision',{}).get('reasons',[])) for e in ids]
    st.download_button('Exportar ocorrências (CSV)',export.to_csv(index=False).encode('utf-8-sig'),'ocorrencias_a3.csv','text/csv')
