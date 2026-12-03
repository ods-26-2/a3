"""Operator-owned risk policy. New installations show an editable, unapproved reference matrix."""
from copy import deepcopy
from datetime import datetime, timezone

import pandas as pd
from services.logging_config import record
import streamlit as st

from services.risk_policy import LEVELS, EVENT_TYPES, ACTIONS, save_policy, validate_policy, policy_for_saved_zones
from services.live_configuration import RULE_COLUMNS, initial_risk_draft, risk_path, load_live_risk_policy, reject_demo_version
from services.zones import load_zones
from services.zone_monitoring import apply_monitoring_to_policy


def render_risk_matrix_page():
    st.title('Matriz de decisão e classificação de risco')
    st.caption('A3 classifica os eventos do S2 a partir da política operacional versionada.')
    try:
        zones = load_zones()
        exists = risk_path().is_file()
        policy = load_live_risk_policy() if exists else initial_risk_draft()
    except (ValueError, OSError) as exc:
        record('A3', 'risk_matrix', f"{type(exc).__name__}: {exc}", "ERROR")
        st.error(f'Falha ao carregar a configuração: {exc}')
        st.info('Corrija ou arquive o arquivo inválido antes de cadastrar a política. Nenhum dado padrão será substituído automaticamente.')
        return
    if not exists:
        st.info('Matriz inicial preenchida com 25 regras de referência do A3. Revise e confirme antes de salvar; ainda não está ativa. Nenhuma zona ou classificação foi inventada.')
    st.markdown('**Zonas registradas no editor B6**')
    st.caption('As condições salvas no Editor preenchem a classificação e os limites automaticamente. Revise e salve uma nova versão da política.')
    zone_rows = policy_for_saved_zones(policy, zones)
    if zone_rows:
        st.dataframe(pd.DataFrame(zone_rows), hide_index=True, use_container_width=True)
    else:
        st.info('Nenhuma zona confirmada. Cadastre a geometria no Editor de zonas.')
    with st.form('a3_policy_editor'):
        st.subheader('Parâmetros gerais')
        c1, c2, c3 = st.columns(3)
        with c1:
            version = st.text_input('Nova versão da política (opcional)', value='', placeholder='Gerada automaticamente ao salvar')
            st.caption(f"Versão atual: {policy['version']}")
        with c2:
            window = st.number_input('Janela de reincidência (h)', min_value=1, max_value=720,
                value=policy['recurrence_window_hours'], step=1)
        with c3:
            escalation_after = st.number_input('Escalonar após N ocorrências anteriores',
                min_value=1, max_value=100, value=policy['recurrence_escalation_after'], step=1)
        minimum = st.slider('Confiança mínima adicional do A3 para decisão automática',
            min_value=0.0, max_value=1.0, value=float(policy.get('min_decision_confidence', 0.0)), step=0.05)
        st.caption('Os parâmetros gerais são editáveis; confirme os valores operacionais antes de salvar.')
        st.subheader('Semântica de risco das zonas')
        choices = {}
        empty_alerts = {}
        for zone in zones:
            config = policy['zones'].get(zone['zone_id'], {})
            monitoring = zone.get('monitoring')
            if monitoring is not None:
                choices[zone['zone_id']] = monitoring['risk_level']
                maximum = monitoring['max_people']
                st.markdown(f"**{zone['name']} ({zone['zone_id']})** — {monitoring['risk_level']}")
                st.caption('Capacidade: ' + ('sem limite' if maximum is None else f'{maximum} pessoa(s)') + ' · classificação proveniente do Editor de zonas.')
                if maximum == 0:
                    st.caption('Zona proibida: qualquer entrada confirmada da classe configurada é violação de grau 3.')
                    empty_alerts[zone['zone_id']] = False
                else:
                    empty_alerts[zone['zone_id']] = st.checkbox(f"Exigir pelo menos 1 pessoa (opcional, oposto de proibir entrada) — {zone['name']}",
                        value=config.get('alert_on_empty', False), key=f"a3_policy_empty_{zone['zone_id']}",
                        help='Regra avançada de ocupação mínima, independente da capacidade máxima. Requer OCCUPANCY_BELOW manual no S2.')
            else:
                current = config.get('risk_level')
                options = ['UNCONFIGURED', *LEVELS]
                choices[zone['zone_id']] = st.selectbox(f"{zone['name']} ({zone['zone_id']})",
                    options, index=options.index(current) if current in options else 0,
                    key=f"a3_policy_zone_{zone['zone_id']}")
                empty_alerts[zone['zone_id']] = st.checkbox(f"Exigir pelo menos 1 pessoa (ocupação mínima) — {zone['name']}",
                    value=config.get('alert_on_empty', False), key=f"a3_policy_empty_{zone['zone_id']}")
        st.subheader('Regras explícitas da matriz')
        st.caption('Revise as regras de referência ou as regras já salvas. Adicione ou altere conforme a política aprovada. Use * somente quando a política permitir qualquer classe ou movimento.')
        # Empty, typed columns still allow adding rows in Streamlit's data_editor.
        if policy['rules']:
            rows = pd.DataFrame(deepcopy(policy['rules']))
        else:
            rows = pd.DataFrame({name: pd.Series(dtype='int64' if name == 'grade' else 'string') for name in RULE_COLUMNS})
        edited = st.data_editor(rows, num_rows='dynamic', hide_index=True,
            use_container_width=True, key='a3_edit_matrix_rules',
            column_config={
                'rule_id': st.column_config.TextColumn('rule_id', required=True),
                'risk_level': st.column_config.SelectboxColumn('risk_level', options=list(LEVELS), required=True),
                'event_type': st.column_config.SelectboxColumn('event_type', options=list(EVENT_TYPES), required=True),
                'object_class': st.column_config.TextColumn('object_class', required=True),
                'grade': st.column_config.NumberColumn('grade', min_value=0, max_value=3, step=1, required=True),
                'action': st.column_config.SelectboxColumn('action', options=list(ACTIONS), required=True),
                'movement': st.column_config.SelectboxColumn('movement',
                    options=['*', 'ENTER', 'EXIT', 'MOVING', 'STATIONARY', 'UNKNOWN'], required=True),
            })
        confirmed = st.checkbox('Confirmei as regras, os limites e a versão da política operacional.')
        submit = st.form_submit_button('Validar e salvar política A3', type='primary')
    if submit:
        try:
            if not confirmed:
                raise ValueError('Confirme os parâmetros e as regras antes de salvar.')
            if any(value == 'UNCONFIGURED' for value in choices.values()):
                raise ValueError('Defina o nível de risco de todas as zonas cadastradas.')
            candidate = deepcopy(policy)
            candidate['version'] = version.strip() or ('a3-risk-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'))
            candidate['recurrence_window_hours'] = int(window)
            candidate['recurrence_escalation_after'] = int(escalation_after)
            candidate['min_decision_confidence'] = float(minimum)
            candidate['zones'] = {zone_id: {**policy['zones'].get(zone_id, {}), 'risk_level': value}
                                  for zone_id, value in choices.items()}
            for zone_id, enabled in empty_alerts.items():
                if enabled:
                    candidate['zones'][zone_id]['alert_on_empty'] = True
                else:
                    candidate['zones'][zone_id].pop('alert_on_empty', None)
            if load_zones() != zones:
                raise ValueError('As zonas mudaram. Recarregue a página antes de salvar.')
            for zone in zones:
                zid = zone['zone_id']
                if 'monitoring' in zone:
                    candidate['zones'][zid] = apply_monitoring_to_policy(candidate['zones'][zid], zone['monitoring'])
                else:
                    candidate['zones'][zid].pop('monitoring', None)
            candidate['rules'] = edited.to_dict(orient='records')
            for row in candidate['rules']:
                grade = row.get('grade')
                if pd.isna(grade) or isinstance(grade, bool) or int(grade) != grade:
                    raise ValueError('Grau deve ser um inteiro de 0 a 3.')
                row['grade'] = int(grade)
            reject_demo_version(validate_policy(candidate))
            path = save_policy(candidate)
            st.success(f'Política salva em {path}.')
            st.rerun()
        except (ValueError, TypeError, OSError, KeyError) as exc:
            record('A3', 'risk_matrix', f"{type(exc).__name__}: {exc}", "ERROR")
            st.error(f'Política inválida: {exc}')
    if exists:
        with st.expander('Política salva e agenda de risco'):
            st.json(policy)
    st.caption(f"Zonas registradas: {len(zones)} · Regras na {'política salva' if exists else 'matriz inicial (não ativa)'}: {len(policy['rules'])}")
