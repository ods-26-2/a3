"""A3 screen integrating B6.2's original ZoneEditor API and S1 6c artifact flow."""
import json
import base64
import struct
from services.registry_contract import normalize_base_url, is_local_url
from services.artifact_http import registry_root
from services.video_reference import reference_frame
import os
from pathlib import Path

from services.logging_config import record
import streamlit as st
import streamlit.components.v1 as components

from services.zones import confirm_zone_config, load_zones, save_zone_monitoring
from services.zone_monitoring import suggest_monitoring
from services.qualification_rules import generated_zone_rules
from services.live_configuration import risk_path, load_live_risk_policy
from services.kafka_config import get_kafka_bootstrap_servers
from services.s1_integration import (
    SCHEMA, build_artifact, kafka_settings_from_env, publish_artifact, send_announcement, registered_versions,
)
from services.zone_delivery import zones_delivery_mode, manual_export_dir, save_manual_zones


_FRONTEND = Path(__file__).resolve().parents[1] / 'components' / 'b6_zone_editor_frontend'
_b6_editor = components.declare_component('a3_b6_zone_editor', path=str(_FRONTEND))


def _render_monitoring_settings(zones):
    st.subheader('Condições de monitoramento por zona')
    st.caption('Configure uma vez aqui. A aba RULES receberá automaticamente as regras; a Matriz de decisão receberá as classificações para revisão.')
    if not zones:
        st.info('Desenhe, feche e confirme os polígonos para configurar as condições.')
        return
    try:
        policy = load_live_risk_policy() if risk_path().is_file() else None
    except (ValueError, OSError):
        policy = None
        st.warning('Não foi possível consultar a matriz salva. Revise as sugestões.')
    # Key from saved geometry/config so a replaced or cleared zone cannot inherit stale widgets.
    import hashlib
    fingerprint = hashlib.sha256(json.dumps(zones, sort_keys=True).encode()).hexdigest()[:16]
    configurations = {}
    with st.form('a3_zone_monitoring_' + fingerprint):
        for zone in zones:
            zid = zone['zone_id']
            config = suggest_monitoring(zone, policy)
            st.markdown(f"**{zone['name']}** — `{zid}`")
            prefix = 'a3_zcfg_' + fingerprint + '_' + zid
            options = ['SAFE', 'ATTENTION', 'PROHIBITED']
            risk = st.selectbox('Classificação de risco', options, index=options.index(config['risk_level']), key=prefix+'_risk')
            maximum = st.number_input('Ocupação máxima (0 = ninguém pode entrar; vazio = sem limite)', min_value=0, value=config['max_people'], step=1, key=prefix+'_max', placeholder='Sem limite (deixe vazio)')
            dwell = st.number_input('Permanência máxima (segundos; 0 = sem regra de permanência)', min_value=0, value=config['dwell_seconds'], step=1, key=prefix+'_dwell')
            classes = ['pessoa', 'person']
            person_class = st.selectbox('Classe de pessoa publicada por I2', classes, index=classes.index(config['person_class']), key=prefix+'_class')
            configurations[zid] = {'risk_level': risk, 'max_people': int(maximum) if maximum is not None else None,
                                   'dwell_seconds': int(dwell), 'person_class': person_class}
            st.caption('Zona PROHIBITED implica capacidade 0. Um limite 0 transforma a zona em PROHIBITED. Limites positivos e permanência geram suas regras próprias.')
        submitted = st.form_submit_button('Salvar condições e preencher RULES automaticamente', type='primary')
    if submitted:
        try:
            saved = save_zone_monitoring(zones, configurations)
            st.success(f'{len(generated_zone_rules(saved))} regra(s) automática(s) preparada(s). Revise RULES e salve a Matriz de decisão. Nada foi publicado ao Kafka.')
            st.session_state['a3_zone_monitoring_saved'] = True
            st.rerun()
        except (ValueError, OSError) as exc:
            st.error(f'Não foi possível salvar: {exc}')
    if st.session_state.pop('a3_zone_monitoring_saved', False):
        st.success('Condições salvas. RULES e Matriz de decisão serão preenchidas automaticamente para revisão.')
    if all('monitoring' in zone for zone in zones):
        st.dataframe([{'Zona': z['name'], 'Risco': z['monitoring']['risk_level'],
                       'Máximo de pessoas': 'Sem limite' if z['monitoring']['max_people'] is None else str(z['monitoring']['max_people']),
                       'Classe': z['monitoring']['person_class']} for z in zones], hide_index=True)
        st.caption(f'{len(generated_zone_rules(zones))} regra(s) gerada(s) automaticamente. Capacidade zero: ZONE_ENTER (S1 não aceita max_occupancy=0).')
    else:
        st.warning('Salve as condições de todas as zonas antes de publicar ZONES.')


def render_zone_editor_page():
    st.subheader('Editor de zonas — B6.2')
    st.caption('O editor B6 é um artefato original, sem alterações. O backend A3 valida, persiste e prepara o ZONES 6c.')
    frame = reference_frame()
    frame_width = frame_height = None
    if frame:
        raw = base64.b64decode(frame.split(',', 1)[1])
        if raw[:8] == b'\x89PNG\r\n\x1a\n':
            frame_width, frame_height = struct.unpack('>II', raw[16:24])
            st.caption(f'Resolução do vídeo local: {frame_width} × {frame_height} px. Confirme dimensões I1/I2.')
    if frame is None:
        st.warning('Coloque VER6.mp4 em safety_app/videos para desenhar sobre o vídeo.')
    else:
        st.caption('Quadro de referência local; confirme que corresponde ao enquadramento da Jetson.')
    value = _b6_editor(background=frame, key='a3_zone_editor')
    if isinstance(value, dict) and 'submitted_at' in value:
        request_id = value['submitted_at']
        if st.session_state.get('a3_last_b6_request') != request_id:
            try:
                count = confirm_zone_config(value.get('zones', []))
                st.session_state['a3_last_b6_request'] = request_id
                st.success(f'{count} zona(s) registrada(s) no A3.')
            except (ValueError, OSError, json.JSONDecodeError) as error:
                record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
                st.error(f'Falha na validação das zonas B6: {error}')
    st.info('B6: clique esquerdo adiciona vértices; clique direito em área vazia fecha o polígono. '
        'O botão de confirmação exporta apenas zonas FECHADAS. O B6 atual não oferece API pública para restaurar desenhos após recarga.')
    try:
        zones = load_zones()
        mode = zones_delivery_mode()
    except (ValueError, OSError, json.JSONDecodeError) as error:
        record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
        st.error(f'Erro ao consultar zonas ou configuração: {error}')
        return
    st.caption(f'Zonas confirmadas no A3: {len(zones)}')
    with st.expander('Consultar geometria salva'):
        st.json(zones)
    _render_monitoring_settings(zones)
    with st.expander('Preparar artefato ZONES para a instância S1 do A3', expanded=True):
        if mode == 'manual':
            st.info('Modo manual: exporta somente o JSON de conteúdo ZONES. Não publica anúncio Kafka nem exige registro compartilhado. A versão precisa ser instalada pelo responsável pelo S1.')
            st.caption(f'Exportações persistidas em {manual_export_dir()}.')
            registry = None
        elif mode == 'http':
            registry = str(registry_root())
            try:
                base_url = normalize_base_url(os.getenv('A3_REGISTRY_BASE_URL', 'http://localhost:8502'))
                announce = not is_local_url(base_url)
            except ValueError as error:
                st.error(str(error))
                return
            st.caption('Registro HTTP configurado automaticamente na implantação.')
            st.code(base_url + '/zones/', language='text')
            if announce:
                st.info('Ao publicar, o A3 registra a versão, verifica os bytes pela URL anunciada e envia o descritor ao Kafka. O S1 aplica na próxima sessão ou antes do primeiro quadro.')
                st.caption('Endereço a autorizar uma vez no S1 (S1_REGISTRY_URL), exibido acima.')
            else:
                st.info('Teste local: registra e disponibiliza o JSON, sem enviar URI local ao Kafka. Na VM, use bash subir.sh para habilitar a publicação.')
        else:
            st.caption('Modo shared: A3 e S1 precisam acessar o MESMO registro de arquivos e usar o mesmo broker. Um ACK do Kafka não confirma aplicação pelo S1.')
            registry = st.text_input('Diretório de registro compartilhado (A3)',
                value=os.environ.get('A3_S1_REGISTRY_DIR', ''),
                help='Mesmo conteúdo que S1_REGISTRY_DIR; os caminhos internos podem ser diferentes.')
        artifact_id = os.environ.get('A3_S1_ARTIFACT_ID', 'zones-a3')
        if mode == 'http':
            st.caption(f'Artefato da instância S1: {artifact_id}')
        else:
            artifact_id = st.text_input('Artifact ID da instância S1', value=artifact_id,
                help='Deve coincidir com S1_ZONES_ARTIFACT_ID.')
        camera = st.text_input('Câmera: source_id', value=os.environ.get('A3_SOURCE_ID', 'VER6'),
            help='VER6 é o padrão do I1 para o arquivo da equipe; SHM usa a fonte do P4. Confirme o valor publicado por I2.')
        cols = st.columns(2)
        with cols[0]:
            width = st.number_input('Largura real do quadro (pixels)', value=frame_width, min_value=1, step=1)
            enter = st.number_input('Histerese de entrada (ms)', value=500, min_value=0, step=100)
        with cols[1]:
            height = st.number_input('Altura real do quadro (pixels)', value=frame_height, min_value=1, step=1)
            exit_ms = st.number_input('Histerese de saída (ms)', value=1500, min_value=0, step=100)
        st.caption('Classes e limites de ocupação são definidos individualmente nas condições de monitoramento acima. Zero significa entrada proibida, não ausência de limite.')
        st.caption('Preencha as dimensões do quadro efetivamente publicado pelo I1/I2. Revise os limites e a histerese.')
        confirmed = st.checkbox('Confirmei fonte, geometria, dimensões e limites do ambiente real.', key='a3_confirm_real_geometry')
        can_export = bool(zones and width and height and confirmed and frame and all('monitoring' in z for z in zones))

        def make_artifact():
            if load_zones() != zones:
                raise ValueError('As zonas mudaram. Recarregue antes de publicar.')
            return build_artifact(camera, int(width), int(height), int(enter), int(exit_ms))

        if mode == 'manual':
            version = st.text_input('Nova versão acordada com S1',
                value=os.getenv('A3_ZONES_NEXT_VERSION', ''), key='a3_manual_zones_version', help='Sugestão do acordo com S1. Confirme se continua disponível; não reutilize uma versão implantada com conteúdo diferente.')
            if st.button('Gerar JSON ZONES para entrega manual', type='primary', disabled=not can_export):
                try:
                    result = save_manual_zones(make_artifact(), version.strip(), artifact_id=artifact_id.strip())
                    st.session_state['a3_last_manual_export'] = result
                    st.success(f'Exportação local {result["version"]} concluída. Aplicação pelo S1 ainda não confirmada.')
                except (ValueError, OSError, RuntimeError) as error:
                    record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
                    st.error(f'Falha na exportação: {error}')
            last = st.session_state.get('a3_last_manual_export')
            if last:
                st.caption(f'Última exportação desta sessão: {last["version"]}. Alterações no editor não modificam este arquivo.')
                st.code(last['sha256'], language='text')
                exported = json.loads(last['content'])
                st.caption('IDs das zonas exportadas — use exatamente estes valores em RULES no S2 e na matriz A3.')
                st.dataframe([{'zone_id': zone['zone_id'], 'nome': zone.get('name'),
                    'classes': ', '.join(zone.get('classes', []))} for zone in exported['zones']], hide_index=True)
                st.caption('Fonte exportada: ' + ', '.join(exported['source_ids']))
                st.download_button('Baixar SHA-256', data=(last['sha256'] + '  ' + last['version'] + '.json\n'),
                    file_name=f'{last["version"]}.json.sha256', mime='text/plain')
                st.download_button('Baixar JSON ZONES', data=last['content'],
                    file_name=f'{last["version"]}.json', mime='application/json')
                st.info('Entregue o JSON, a versão e o SHA-256 ao S1. Solicite a confirmação de S1_ZONES_FILE, S1_ZONES_VERSION e S1_ZONES_SHA256 e das mensagens reais com essa versão. Configure a matriz A3 para os mesmos zone_id.')
            return

        broker = get_kafka_bootstrap_servers()
        topic = os.environ.get('A3_ARTIFACT_TOPIC', SCHEMA)
        if mode != 'http':
            broker = st.text_input('Kafka bootstrap.servers', value=broker)
            topic = st.text_input('Tópico do anúncio (padrão 6c)', value=topic)
        else:
            st.caption(f'Kafka: {broker} | tópico: {topic}')
        st.warning('O S1 precisa recuperar e validar os mesmos bytes antes de aplicar a versão.')
        if st.button('Publicar ZONES para S1' if mode != 'http' or announce else 'Registrar ZONES localmente', type='primary', disabled=not can_export):
            try:
                if mode == 'http':
                    Path(registry).mkdir(parents=True, exist_ok=True)
                elif not registry.strip() or not Path(registry).expanduser().is_dir():
                    raise ValueError('Configure e monte A3_S1_REGISTRY_DIR com o registro compartilhado real')
                if not broker.strip() and (mode != 'http' or announce):
                    raise ValueError('Configure A3_KAFKA_BOOTSTRAP_SERVERS para publicar o anúncio')
                result = publish_artifact(make_artifact(), registry, artifact_id.strip(),
                    bootstrap_servers=broker.strip() if mode != 'http' or announce else None, topic=topic.strip(), kafka_options=kafka_settings_from_env(),
                    base_url=base_url if mode == 'http' else None, min_version=int(os.getenv('A3_ZONES_NEXT_VERSION', 'zones-a3-3').rsplit('-', 1)[-1] or '3'))
                st.session_state['a3_last_publish'] = result
                st.success(f'Artefato {result["version"]} registrado em {result["path"]}.')
                if result['announced']:
                    st.success('Broker Kafka confirmou a entrega do anúncio. Confirme a aplicação nos logs do S1.')
                else:
                    st.info('Arquivo disponível para download; anúncio não enviado.')
            except (ValueError, OSError, RuntimeError) as error:
                record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
                st.error(f'Falha na publicação: {error}. Se uma versão foi criada, reutilize-a no campo de reenvio.')
        history = registered_versions(registry, artifact_id.strip()) if registry and registry.strip() else []
        if history:
            labels = {'registered': 'Registrado, não anunciado', 'pending': 'Entrega incerta — reenvie se necessário',
                'failed': 'Falha na última tentativa', 'broker_ack': 'ACK Kafka (aplicação S1 não confirmada)'}
            st.markdown('**Histórico persistido de versões**')
            st.dataframe([{'Versão': row['version'], 'Estado': labels.get(row.get('status'), 'Desconhecido'),
                'URI': row['message']['payload']['uri']} for row in history], hide_index=True)
            choices = {row['version']: row for row in history}
            retry = st.selectbox('Versão registrada para download ou reenvio', list(choices))
            selected = choices[retry]
            st.json(selected['message'])
            st.download_button('Baixar JSON registrado', Path(selected['path']).read_bytes(), file_name=Path(selected['path']).name)
            if mode == 'http':
                retry_allowed = announce and selected['message']['payload']['uri'] == base_url + '/zones/' + retry + '.json'
                if announce and not retry_allowed:
                    st.warning('Versão de outro endereço: publique uma nova versão para a VM atual.')
            else:
                retry_allowed = True
            if st.button('Reenviar anúncio via Kafka', disabled=not retry_allowed):
                try:
                    message = send_announcement(registry, retry, broker.strip(), topic=topic.strip(),
                        kafka_options=kafka_settings_from_env())
                    st.success(f'Broker confirmou o anúncio de {message["payload"]["artifact_version"]}. '
                        'O S1 pode aplicar a versão na próxima sessão.')
                    st.caption('Atualize a página para consultar o estado persistido.')
                except (ValueError, OSError, RuntimeError) as error:
                    record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
                    st.error(f'Reenvio falhou: {error}')
        else:
            st.caption('Nenhuma versão registrada neste diretório.')
