"""Live A3/S3 alert operations. No example recipients or synthetic alert state."""
import os
from datetime import datetime, timezone, timedelta
import pandas as pd
from services.logging_config import record
from services.s4_evidence import owned_events
import streamlit as st

from components.b6_alert_console import render_b6_alert_console
from services.alert_delivery import CHANNELS, delivery_path, save_delivery_policy, validate_delivery_policy
from services.live_configuration import load_live_delivery_policy, empty_delivery_draft, reject_demo_version
from services.s3_alerts import ALERT_STATES, SEVERITIES, S3Client, build_alert_action_command, valid_uuid


def _render_route_editor():
    with st.expander('Destinatários e canais por grau da matriz', expanded=False):
        st.caption('Configuração A3 dos comandos contextuais enviados ao S3. Esses comandos permanecem desabilitados na entrega de homologação.')
        try:
            exists = delivery_path().is_file()
            policy = load_live_delivery_policy() if exists else empty_delivery_draft()
        except (ValueError, OSError) as exc:
            record('S3', 'alerts', f"{type(exc).__name__}: {exc}", "ERROR")
            st.error(f'Configuração de destinatários inválida: {exc}')
            st.info('Corrija ou arquive o arquivo antes de editar. Nenhum destinatário será assumido.')
            return
        if not exists:
            st.info('Nenhum destinatário configurado. Informe somente usuários, grupos ou papéis autorizados pelo S3.')
        with st.form('a3_delivery_editor'):
            version = st.text_input('Versão da configuração', value=policy['version'])
            routes = []
            for grade in (1, 2, 3):
                current = next(r for r in policy['routes'] if r['grade'] == grade)
                st.markdown(f'**Grau {grade} — {("LOW", "MEDIUM", "HIGH")[grade-1]}**')
                recipients = st.text_input(f'Destinatários do grau {grade} (separados por vírgula)',
                    value=', '.join(current['recipients']), key=f'a3_recipients_{grade}')
                channels = st.multiselect(f'Canais do grau {grade}', options=list(CHANNELS),
                    default=current['channels'], key=f'a3_channels_{grade}')
                routes.append({'grade': grade,
                    'recipients': [v.strip() for v in recipients.split(',') if v.strip()],
                    'channels': channels})
            submit = st.form_submit_button('Validar e salvar destinatários/canais', type='primary')
        if submit:
            try:
                candidate = {'version': version.strip(), 'routes': routes}
                reject_demo_version(validate_delivery_policy(candidate))
                location = save_delivery_policy(candidate)
                st.success(f'Política salva em {location}.')
                st.rerun()
            except (ValueError, OSError) as exc:
                record('S3', 'alerts', f"{type(exc).__name__}: {exc}", "ERROR")
                st.error(str(exc))


def _display_rows(alerts):
    return pd.DataFrame([{
        'alert_id': a.get('alert_id'), 'event_id': a.get('event_id'),
        'Gravidade': a.get('severity'), 'Estado S3': a.get('state'),
        'Título': a.get('title'), 'Criado em': a.get('created_at'),
        'Destinatários': ', '.join(a.get('recipients') or []),
        'Canais': ', '.join(a.get('channels') or []),
    } for a in alerts])


def _handle_b6_action(result, alerts, client, clips_page, operator):
    if not isinstance(result, dict) or not result.get('request_id'):
        return
    if st.session_state.get('a3_last_b6_alert_action') == result['request_id']:
        return
    st.session_state['a3_last_b6_alert_action'] = result['request_id']
    kind, alert_id = result.get('kind'), result.get('alert_id')
    by_id = {a['alert_id']: a for a in alerts}
    if kind == 'FOCUS':
        alert = by_id.get(alert_id)
        if alert is None or not alert.get('event_id'):
            st.warning('Este alerta não está associado a um event_id do S2.')
            return
        st.session_state['a3_clip_auto_lookup'] = True
        st.session_state['a3_clip_event_id'] = alert['event_id']
        st.session_state.pop('a3_s4_clips', None)
        if clips_page is not None:
            st.switch_page(clips_page)
        return
    if kind not in ('ACKNOWLEDGE', 'MUTE', 'CLOSE', 'ACKNOWLEDGE_ALL'):
        st.error('Ação desconhecida no console B6.3.')
        return
    selected = ([a for a in alerts if a['state'] == 'CREATED'][:20]
        if kind == 'ACKNOWLEDGE_ALL' else [by_id[alert_id]] if alert_id in by_id else [])
    if not selected:
        st.warning('Nenhum alerta disponível para esta ação.')
        return
    if not operator.startswith('user:') or not operator[5:].strip():
        st.error('Configure A3_OPERATOR_ID no formato user:<id> antes de executar ações.')
        return
    sent, failures = 0, []
    for alert in selected:
        action = 'ACKNOWLEDGE' if kind == 'ACKNOWLEDGE_ALL' else kind
        mute_until = ((datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()
            if action == 'MUTE' else None)
        try:
            command = build_alert_action_command(alert['alert_id'], action, operator, mute_until=mute_until)
            client.action(command)
            sent += 1
        except Exception as exc:
            record('S3', 'alerts', f"{type(exc).__name__}: {exc}", "ERROR")
            failures.append(f"{alert['alert_id']}: {exc}")
    if sent:
        st.success(f'{sent} ação(ões) confirmada(s) pelo S3.')
    if failures:
        st.error('; '.join(failures))
        st.caption('Em caso de timeout, consulte o histórico antes de tentar novamente.')


def render_alerts_page(engine=None, clips_page=None):
    st.title('Alertas')
    st.caption('Acompanhe as ocorrências notificadas e gerencie os alertas.')
    if engine is None:
        st.info('Consumidor Kafka indisponível. Consulta e ações S3 bloqueadas.')
        return
    store = engine.s3_store
    client = S3Client(brokers=engine.brokers, store=store)
    with st.form('a3_alert_filters'):
        c1, c2, c3 = st.columns(3)
        with c1:
            event_id = st.text_input('ID do evento S2 (UUID)',
                value=st.session_state.get('a3_alert_event_id', ''), placeholder='UUID; vazio = todos')
        with c2:
            state = st.selectbox('Estado', ['Todos', *ALERT_STATES])
        with c3:
            severity = st.selectbox('Severidade', ['Todas', *SEVERITIES])
        limit = st.number_input('Quantidade máxima por consulta', min_value=1, max_value=500, value=100, step=10)
        query = st.form_submit_button('Consultar histórico')
    if event_id.strip() and not valid_uuid(event_id.strip()):
        st.error('event_id deve ser UUID ou vazio.')
        return
    selected_state = state if state != 'Todos' else None
    selected_severity = severity if severity != 'Todas' else None
    if query:
        st.session_state['a3_alert_event_id'] = event_id.strip()
        # Reset old pagination when a new query is started.
        st.session_state.pop('a3_s3_next_from_at', None)
        try:
            if event_id.strip():
                data = client.history_by_event(event_id.strip(), limit=int(limit), max_pages=10)
                st.session_state['a3_s3_next_from_at'] = data['next_from_at']
                if data['alerts']:
                    st.success(f"Localizados {len(data['alerts'])} alerta(s) em {data['pages_checked']} página(s) do S3.")
                elif data['complete']:
                    st.info('Consulta concluída sem alertas associados a este event_id.')
                else:
                    st.warning('Busca limitada a 10 páginas; não encontrar alertas não comprova ausência no histórico completo.')
            else:
                data = client.history(state=selected_state, severity=selected_severity, limit=int(limit))
                st.session_state['a3_s3_next_from_at'] = data['next_from_at']
                st.success(f"S3 retornou {len(data['alerts'])} alerta(s).")
        except Exception as exc:
            record('S3', 'alerts', f"{type(exc).__name__}: {exc}", "ERROR")
            st.error(f'Consulta ao S3 não confirmada: {exc}')
    if st.session_state.get('a3_s3_next_from_at'):
        if st.button('Buscar próxima página do histórico S3'):
            try:
                data = client.history(from_at=st.session_state['a3_s3_next_from_at'],
                    state=selected_state, severity=selected_severity, limit=int(limit))
                st.session_state['a3_s3_next_from_at'] = data['next_from_at']
                st.success(f"S3 retornou mais {len(data['alerts'])} alerta(s).")
            except Exception as exc:
                record('S3', 'alerts', f"{type(exc).__name__}: {exc}", "ERROR")
                st.error(str(exc))
    alerts = store.list_alerts(event_id=event_id.strip() or None,
        state=selected_state, severity=selected_severity, limit=int(limit))
    # Isolate the A3 console without deleting any shared S3 historical data.
    try:
        owned = owned_events([a.get('event_id') for a in alerts])
    except Exception as exc:
        record('A3/S3', 'Filtro de ocorrências', exc, 'ERROR')
        st.error('Não foi possível validar a origem dos alertas. Ações bloqueadas.')
        return
    hidden = len(alerts)
    alerts = [a for a in alerts if a.get('event_id') in owned]
    hidden -= len(alerts)
    if hidden:
        st.caption(f'{hidden} alerta(s) de outras fontes ou sem associação local foram ocultados; nenhum registro foi excluído.')
    operator = st.text_input('Identificador do operador', value=os.getenv('A3_OPERATOR_ID', ''),
        key='a3_s3_action_actor', placeholder='user:<id>')
    st.subheader('Console de alertas')
    st.caption('Exibição limitada às ocorrências qualificadas da fonte do A3. Histórico compartilhado preservado no armazenamento local.')
    if alerts:
        callback = render_b6_alert_console(alerts)
        _handle_b6_action(callback, alerts, client, clips_page, operator.strip())
        with st.expander('Histórico projetado localmente a partir de eventos/respostas S3'):
            st.dataframe(_display_rows(alerts), use_container_width=True, hide_index=True)
    else:
        st.info('Nenhum alerta recebido do S3 para os filtros selecionados.')
    requests = store.list_requests(event_id=event_id.strip() or None, limit=int(limit))
    st.subheader('Comandos enviados e respostas S3')
    if requests:
        st.dataframe(pd.DataFrame(requests), use_container_width=True, hide_index=True)
    else:
        st.caption('Ainda não há solicitações A3→S3 registradas.')
