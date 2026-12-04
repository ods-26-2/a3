"""Explicit operator preflight, correlated RULES and passive VER6 observation."""
import os
from datetime import datetime, timedelta, timezone
import streamlit as st
from services.diagnostics import TOPICS, preflight, RuntimeObserver, query_zone_metrics
from services.simulation_control import SimulationControl
from services.kafka_config import get_kafka_bootstrap_servers
from services.logging_config import redact
from services.rules_sync import state, check_zones, prepare, start_ready
from services.zones import load_zones


@st.cache_resource(show_spinner=False)
def control_resources(broker, source):
    observer = RuntimeObserver(broker, source)
    control = SimulationControl(broker)
    control.on_end = lambda: observer.drain(control.drain_seconds)
    return control, observer


def render_connectivity_page(engine=None):
    st.title('Diagnóstico operacional — VER6')
    broker = get_kafka_bootstrap_servers()
    source = os.getenv('A3_SOURCE_ID', 'VER6')
    control, observer = control_resources(broker, source)
    st.caption('Consulta contratos e grupos Kafka de S1/S2. Online (Kafka) indica conexão, não prova processamento. Avanço de offsets é atividade global.')
    if st.button('Executar diagnóstico', type='primary'):
        with st.spinner('Consultando configurações e interfaces existentes…'):
            st.session_state['a3_preflight'] = preflight(broker)
    if 'a3_preflight' in st.session_state:
        rows, topics = st.session_state['a3_preflight']
        st.dataframe(rows, hide_index=True, use_container_width=True)
        with st.expander('Tópicos Kafka (somente metadados)'):
            st.dataframe(topics, hide_index=True)
    st.subheader('Configuração operacional')
    zones_version = None
    try:
        z = check_zones(); zones_version = z['version']
        st.success(f'ZONES {zones_version}: {z["status"]} (a aplicação pelo S1 é verificada durante a sessão).')
        rules = prepare()
        st.caption(f'{len(rules)} regra(s) serão enviadas antes do START, com confirmação de todos os IDs. Uma configuração vazia desativa as regras A3.')
        st.json(state().get('rules') or {'status':'Ainda não confirmado'})
    except Exception as exc:
        st.warning(redact(exc))
    st.caption('Consumidor A3: ' + ('pronto' if engine and engine.is_ready() else 'indisponível'))
    st.caption('A3→S3: ' + ('comandos habilitados' if engine and engine.publish_alerts else 'comandos desabilitados; verificar ROUTING separadamente'))
    st.subheader('Controle da simulação')
    st.info('START solicita VER6 ao I1 sem force. RULES serão sincronizadas e confirmadas antes de enviar START. STOP confirma entrega ao broker; não há ACK de liberação do I1. A observação continua após STOP.')
    authorized = st.checkbox('Autorizo a execução VER6 e o envio do conjunto completo de RULES salvas do A3 ao S2 (inclusive vazio se não houver condições).')
    snapshot = control.snapshot()
    ttl = st.number_input('TTL (s)', min_value=15, max_value=600, value=60, disabled=snapshot['busy'])
    duration = st.number_input('Duração máxima da solicitação (min)', min_value=1, max_value=120, value=30, disabled=snapshot['busy'])
    left, right = st.columns(2)
    if left.button('Iniciar simulação', type='primary', disabled=not authorized or snapshot['busy'] or not broker):
        try:
            with st.spinner('Verificando prontidão, RULES e consumidor…'):
                info = start_ready(broker, engine, control, observer, int(ttl), int(duration)*60)
            st.success(f'RULES {info["version"]} confirmadas; START entregue ao broker.')
        except Exception as exc:
            st.error('Solicitação não confirmada: ' + redact(exc))
    if right.button('Parar simulação', disabled=not authorized or not broker):
        try:
            control.stop()
            st.success('STOP entregue ao broker; observação de drenagem em curso.')
        except Exception as exc:
            st.error('STOP não confirmado: ' + redact(exc))
    @st.fragment(run_every=3)
    def runtime():
        current = control.snapshot()
        st.write('**Solicitação:** ' + current['state'])
        if current['started_at']:
            st.caption(f"START solicitado em {current['started_at']} | duração {current['duration_seconds']} s | TTL {current['ttl_seconds']} s | prazo {current['deadline_at']}")
        if current['stopped_at']:
            st.caption(f"STOP em {current['stopped_at']} | drenagem {'em curso' if current['draining'] else 'janela encerrada'}; não confirma liberação da GPU.")
        if observer.error:
            st.warning('Observador: ' + observer.error)
        rows, samples = observer.observation.snapshot()
        if rows:
            for row in rows:
                topic = row['Tópico']
                if topic.startswith('ods.s1.') or topic == 'ods.s5.zone_metrics':
                    row['Escopo'] = ('ZONES A3' if zones_version and row['artifact_version'] == zones_version else 'Versão distinta/não confirmada')
                elif topic == 'ods.s5.event_metrics':
                    row['Escopo'] = 'Atividade geral; consultar por zona'
                else:
                    row['Escopo'] = 'Fonte/sessão observada'
            st.caption('Contadores por tópico, sessão, fonte e versão; não são taxa de perda. S5 de outra versão não comprova métricas do A3.')
            st.dataframe(rows, hide_index=True, use_container_width=True)
            i1 = [r for r in rows if r['Tópico']=='ods.i1.detections']
            if current['stopped_at'] and i1 and not observer.error:
                # Observed silence, not a remote STOP acknowledgment.
                age = min(r['Idade (s)'] for r in i1)
                st.caption(f'Última detecção I1 observada há {age:.1f} s. Silêncio no barramento não confirma encerramento remoto.')
            if zones_version:
                matching = [r for r in rows if r['Tópico']=='ods.s1.position' and r['artifact_version']==zones_version]
                st.write('Aplicação ZONES no S1: ' + ('versão esperada observada' if matching else 'ainda não observada'))
                other = sorted({r['artifact_version'] for r in rows if r['Tópico']=='ods.s1.position' and r['artifact_version'] and r['artifact_version'] != zones_version})
                if not matching and other:
                    st.error(f'S1: esperado {zones_version}, observado {", ".join(other)}. Não republique zonas nem altere regras às cegas; verifique a recuperação no S1.')
                elif matching and other:
                    st.warning(f'S1: versão esperada observada, mas também versões distintas: {", ".join(other)}.')
            topic = st.selectbox('Inspecionar últimos metadados JSON por tópico', sorted(samples), key='a3_debug_topic')
            st.json(samples[topic])
        else:
            st.info('Ainda sem mensagens correlacionadas à fonte configurada.')
        with st.expander('Condições e eventos observados por sessão'):
            for name, evidence in observer.observation.evidence().items():
                st.caption(name); st.dataframe(evidence, hide_index=True)
            if engine:
                st.caption(f'Consumidor operacional (desde a inicialização): eventos aceitos {engine.accepted_events}; fora do escopo {engine.rejected_events}.')
                if engine.consumer_lag():
                    st.json(engine.consumer_lag())
        missing = sorted(set(TOPICS) - {r['Tópico'] for r in rows})
        with st.expander('Tópicos sem evidência observada'):
            st.write(missing)
    runtime()
    with st.expander('Consultar métricas S5 da zona A3 (somente leitura)'):
        zones = load_zones()
        if zones:
            zid = st.selectbox('Zona', [z['zone_id'] for z in zones], format_func=lambda i: next(z['name'] for z in zones if z['zone_id']==i))
            if st.button('Consultar última hora da zona'):
                try:
                    end = datetime.now(timezone.utc).replace(second=0,microsecond=0)
                    start = end - timedelta(hours=1)
                    fmt = lambda d:d.isoformat(timespec='milliseconds').replace('+00:00','Z')
                    data = query_zone_metrics(broker,zid,fmt(start),fmt(end))
                    if data: st.dataframe(data,hide_index=True)
                    else: st.warning('Nenhuma métrica da zona confirmada no período.')
                except Exception as exc:
                    st.error(redact(exc))
        st.caption('Consulta por zone_id, não comprova a versão nem a sessão quando a resposta é agregada.')
