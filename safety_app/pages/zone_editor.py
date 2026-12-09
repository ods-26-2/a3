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

from services.zones import load_zones, save_zone_monitoring, save_one_zone, delete_one_zone, delete_all_zones
from services.zone_preview import saved_zones_frame
from pages.remote_zones import render_remote_import
from services import remote_zones as remote
from services.rules_sync import state as sync_state, check_zones
from services.zone_monitoring import suggest_monitoring
from services.qualification_rules import generated_zone_rules
from services.live_configuration import risk_path, load_live_risk_policy
from services.kafka_config import get_kafka_bootstrap_servers
from services.s1_integration import (
    SCHEMA, build_artifact, kafka_settings_from_env, publish_artifact, send_announcement, registered_versions,
)
from services.zone_delivery import zones_delivery_mode, manual_export_dir, save_manual_zones
from services.rules_sync import mark_zones, adopt_published, synchronize, prepare


_FRONTEND = Path(__file__).resolve().parents[1] / 'components' / 'b6_zone_editor_frontend'
_b6_editor = components.declare_component('a3_b6_zone_editor', path=str(_FRONTEND))


def _render_monitoring_settings(zones, imported=None):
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
            if imported and zid in imported:
                original = imported[zid]
                if 'monitoring' not in zone:
                    config['max_people'] = original.get('max_occupancy')
                    config['risk_level'] = 'ATTENTION'  # proposal only, operator must approve
                    if len(original.get('classes') or []) == 1 and original['classes'][0] in ('pessoa','person'):
                        config['person_class'] = original['classes'][0]
                st.caption(f"S1: capacidade publicada {original.get('max_occupancy', 'não definida')}; classes {original.get('classes', [])}. Risco e permanência não constam de ZONES.")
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
        reviewed = True
        submitted = st.form_submit_button('Salvar condições e preencher RULES automaticamente', type='primary')
    if submitted:
        try:
            if not reviewed:
                raise ValueError('Confirme as condições de monitoramento importadas.')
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


def render_legacy_zone_delivery():
    st.subheader('Entrega e recuperação de configurações')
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
    render_remote_import(frame_width, frame_height)
    try:
        zones = load_zones()
        mode = zones_delivery_mode()
    except (ValueError, OSError) as error:
        st.error(f'Erro ao consultar zonas: {error}')
        return
    remote_entry = sync_state().get('zones') or {}
    imported = remote_entry.get('mode') == 'remote' and remote.local_mode()
    original = None
    if imported:
        try:
            original = {z['zone_id']:z for z in remote.imported_content(remote_entry)['zones']}
            st.success(f"ZONES remota {remote_entry['version']} — IDs e geometria preservados; aplicação S1 depende da evidência da sessão.")
        except Exception as exc:
            st.error(f'Configuração importada inválida: {exc}')
    st.caption(f'Zonas confirmadas no A3: {len(zones)}')
    if zones:
        st.dataframe([{'Zona':z['name'], 'ID':z['zone_id'], 'Risco':z.get('monitoring',{}).get('risk_level','Não confirmado')} for z in zones],hide_index=True)
    # Persist the derived frame separately from the editor and operational artifacts.
    try:
        preview = saved_zones_frame(frame, zones)
        if preview is not None:
            st.image(preview, caption='Zonas já salvas (referência; o desenho B6 abaixo é independente).', width='stretch')
            st.download_button('Baixar frame das zonas salvas', preview, file_name='VER6_zonas_salvas.png', mime='image/png')
    except (ValueError, OSError) as exc:
        st.warning(f'Não foi possível atualizar a imagem de referência: {exc}')
    if imported or any('monitoring' not in z for z in zones):
        _render_monitoring_settings(zones,original)
    else:
        st.caption('Condições individuais salvas. Revise e salve a Matriz de decisão antes do START.')
    if imported:
        try:
            check_zones(zones)
            st.success('Geometria e condições compatíveis com o ZONES remoto. RULES serão sincronizadas no START.')
        except Exception as exc: st.warning(str(exc))
        if st.button('Desvincular configuração remota'):
            remote.detach_remote(); st.rerun()
        return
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
        confirmed = True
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
            if st.button('Registrar instalação manual pelo S1', disabled=not can_export):
                try:
                    import re
                    if not re.fullmatch(re.escape(artifact_id.strip()) + r'-[1-9][0-9]*', version.strip()):
                        raise ValueError('Versão ZONES inválida.')
                    content = make_artifact()
                    existing = json.loads((manual_export_dir() / (version.strip() + '.json')).read_text())
                    if existing != content:
                        raise ValueError('Conteúdo exportado não corresponde às zonas atuais.')
                    mark_zones(version.strip(), content, zones, manual=True)
                    st.success('Confirmação do operador registrada; RULES serão sincronizadas antes do START.')
                except Exception as exc:
                    st.error(str(exc))
            return

        broker = get_kafka_bootstrap_servers()
        topic = os.environ.get('A3_ARTIFACT_TOPIC', SCHEMA)
        if mode != 'http':
            broker = st.text_input('Kafka bootstrap.servers', value=broker)
            topic = st.text_input('Tópico do anúncio (padrão 6c)', value=topic)
        else:
            st.caption(f'Kafka: {broker} | tópico: {topic}')
        st.warning('O S1 precisa recuperar e validar os mesmos bytes antes de aplicar a versão. Publicar ZONES na nuvem também autoriza enviar o conjunto completo de RULES salvas do A3 ao S2; rascunhos não salvos não são enviados.')
        if st.button('Publicar ZONES para S1' if mode != 'http' or announce else 'Registrar ZONES localmente', type='primary', disabled=not can_export):
            try:
                if mode == 'http':
                    Path(registry).mkdir(parents=True, exist_ok=True)
                elif not registry.strip() or not Path(registry).expanduser().is_dir():
                    raise ValueError('Configure e monte A3_S1_REGISTRY_DIR com o registro compartilhado real')
                if not broker.strip() and (mode != 'http' or announce):
                    raise ValueError('Configure A3_KAFKA_BOOTSTRAP_SERVERS para publicar o anúncio')
                content = make_artifact()
                if mode != 'http' or announce:
                    prepare(zones)
                minimum = int(os.getenv('A3_ZONES_NEXT_VERSION', 'zones-a3-5').rsplit('-', 1)[-1])
                if mode == 'http' and announce:
                    with st.spinner('Consultando versões anteriores (somente leitura)...'):
                        minimum, rules_floor, notes = remote.cloud_publication_floor(broker.strip(), artifact_id.strip(), minimum)
                    st.caption(f'Próxima versão mínima ZONES: {minimum}; RULES: {rules_floor}.')
                    for note in notes:
                        st.warning(note)
                result = publish_artifact(content, registry, artifact_id.strip(),
                    bootstrap_servers=broker.strip() if mode != 'http' or announce else None, topic=topic.strip(), kafka_options=kafka_settings_from_env(),
                    base_url=base_url if mode == 'http' else None, min_version=minimum)
                st.session_state['a3_last_publish'] = result
                st.success(f'Artefato {result["version"]} registrado em {result["path"]}.')
                if result['announced']:
                    mark_zones(result['version'], content, zones)
                    st.success('Broker Kafka confirmou a entrega do anúncio. Confirme a aplicação nos logs do S1.')
                    try:
                        info = synchronize(broker.strip())
                        st.success(f"S2 confirmou {info['version']}: {len(info['rule_ids'])} regra(s).")
                    except Exception as exc:
                        st.error(f'ZONES publicado, mas RULES não confirmadas: {exc}. START bloqueado até sincronização.')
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
            if st.button('Reutilizar versão publicada e sincronizar regras', disabled=not (retry_allowed and can_export)):
                try:
                    adopt_published(retry, make_artifact(), zones, registry, artifact_id.strip())
                    info = synchronize(broker.strip())
                    st.success(f"ZONES {retry} reaproveitada; S2 confirmou {info['version']}.")
                except Exception as exc:
                    st.error(f'Configuração não confirmada: {exc}')
            if st.button('Reenviar anúncio via Kafka', disabled=not retry_allowed):
                try:
                    message = send_announcement(registry, retry, broker.strip(), topic=topic.strip(),
                        kafka_options=kafka_settings_from_env())
                    st.success(f'Broker confirmou o anúncio de {message["payload"]["artifact_version"]}. '
                        'O S1 pode aplicar a versão na próxima sessão.')
                    st.caption('Atualize a página para consultar o estado persistido. Use Reutilizar versão publicada para sincronizar regras.')
                except (ValueError, OSError, RuntimeError) as error:
                    record('B6.2/S1', 'zone_editor', f"{type(error).__name__}: {error}", "ERROR")
                    st.error(f'Reenvio falhou: {error}')
        else:
            st.caption('Nenhuma versão registrada neste diretório.')


# End-user editor; B6 geometry remains the original component.
from services.zone_apply import plan_changes, apply_changes, approval_digest, current_configuration, publication_hysteresis
from services.run_guard import ensure_idle
from services.logging_config import redact

RISK_LABELS = {'SAFE': 'Segura', 'ATTENTION': 'Atenção', 'PROHIBITED': 'Proibida'}


def _dimensions(frame):
    if frame:
        raw = base64.b64decode(frame.split(',', 1)[1])
        if raw[:8] == b'\x89PNG\r\n\x1a\n':
            return struct.unpack('>II', raw[16:24])
    return None, None


@st.dialog('Aplicar alterações nas zonas')
def _apply_dialog(zones, width, height, enter, exit_ms, revision):
    try:
        policy, proposal, removed, warnings = plan_changes(zones)
        if approval_digest(zones, policy, proposal, width, height, enter, exit_ms) != revision:
            raise ValueError('As condições mudaram. Feche a janela e revise novamente.')
        st.write(f'{len(zones)} zona(s) · {len(proposal["rules"])} regra(s) de monitoramento')
        st.write('As zonas serão publicadas para S1, a matriz de decisão será atualizada e as regras serão sincronizadas com S2.')
        if not zones:
            st.warning('Todas as zonas e regras de monitoramento do A3 serão desativadas. O histórico será preservado.')
        if removed:
            st.caption('Regras antigas removidas da configuração ativa: ' + ', '.join(removed))
        for warning in warnings:
            st.warning(warning)
        st.caption('A publicação é versionada. O S1 aplica a configuração na próxima sessão; o S2 precisa confirmar as regras. Uma falha parcial pode ser retomada pelo mesmo botão.')
    except Exception as exc:
        st.error(redact(exc))
        if st.button('Voltar', key='a3_apply_back_error'): st.rerun()
        return
    a, b = st.columns(2)
    if a.button('Cancelar', key='a3_apply_cancel'): st.rerun()
    if b.button('Aplicar alterações', type='primary', key='a3_apply_execute'):
        try:
            with st.spinner('Atualizando a configuração de monitoramento…'):
                result = apply_changes(zones, width, height, enter, exit_ms, approved_digest=revision)
            st.session_state['a3_apply_result'] = result
            st.rerun()
        except Exception as exc:
            record('A3', 'Aplicar alterações', exc, 'ERROR')
            st.error('Atualização não concluída. Algumas etapas podem ter sido aplicadas. ' + redact(exc))
            st.caption('Feche e tente novamente após corrigir a pendência. O início do monitoramento exige configuração válida.')


@st.dialog('Excluir zonas')
def _delete_dialog(zones, target=None):
    name = next((z['name'] for z in zones if z['zone_id'] == target), '')
    st.write(f'Excluir {name}?' if target else 'Excluir todas as zonas cadastradas?')
    st.caption('A exclusão é local até aplicar as alterações. O histórico de ocorrências será mantido.')
    a, b = st.columns(2)
    if a.button('Cancelar', key='a3_delete_cancel'): st.rerun()
    if b.button('Excluir', type='primary', key='a3_delete_execute'):
        try:
            if target: delete_one_zone(zones, target)
            else: delete_all_zones(zones)
            st.session_state['a3_editor_epoch'] = st.session_state.get('a3_editor_epoch', 0) + 1
            st.session_state.pop('a3_pending_geometry', None)
            st.session_state['a3_reset_zone_target'] = True
            st.rerun()
        except Exception as exc: st.error(redact(exc))


def render_zone_editor_page():
    st.title('Editor de Zonas')
    st.caption('Defina as áreas, seus níveis de risco e limites. Aplique as alterações para atualizar o monitoramento.')
    try:
        zones = load_zones()
        mode = zones_delivery_mode()
        imported = (sync_state().get('zones') or {}).get('mode') == 'remote'
        try:
            ensure_idle(); idle = True
        except ValueError:
            idle = False
        frame = reference_frame()
        width, height = _dimensions(frame)
    except Exception as exc:
        st.error(redact(exc)); return
    result = st.session_state.pop('a3_apply_result', None)
    if result:
        st.success(f'Configuração enviada. {result["rules_count"]} regra(s) confirmada(s) pelo serviço de eventos. A nova geometria será utilizada pelo S1 na próxima sessão, após carregamento.')
    with st.container(border=True):
        left, right = st.columns([3, 2])
        with left:
            st.markdown('**Configuração das zonas**')
            if current_configuration(zones): st.success('Configuração sincronizada (regras confirmadas)')
            else: st.warning('Há alterações pendentes de aplicação.')
        with right:
            if st.button('Aplicar alterações', type='primary', use_container_width=True,
                         disabled=not idle or not width or not height or mode == 'manual' or imported):
                try:
                    enter, exit_ms = publication_hysteresis()
                    policy, proposal, _, _ = plan_changes(zones)
                    _apply_dialog(zones, width, height, enter, exit_ms, approval_digest(zones, policy, proposal, width, height, enter, exit_ms))
                except Exception as exc: st.error(redact(exc))
        if not idle: st.caption('Pare o monitoramento e aguarde o processamento antes de editar.')
        elif mode == 'manual' or imported: st.caption('Entrega manual/remota: utilize Configurações avançadas → Entrega de zonas.')
        elif not frame: st.caption('Imagem de referência indisponível. Verifique a configuração avançada.')
    cols = st.columns(3)
    for col, level in zip(cols, RISK_LABELS):
        col.metric(RISK_LABELS[level], sum(z.get('monitoring', {}).get('risk_level') == level for z in zones))
    if zones:
        st.dataframe([{'Zona': z['name'], 'Risco': RISK_LABELS.get(z.get('monitoring',{}).get('risk_level'), 'Não definido'),
            'Capacidade': str(z.get('monitoring',{}).get('max_people')) if z.get('monitoring',{}).get('max_people') is not None else 'Sem limite',
            'Permanência': f"{z.get('monitoring',{}).get('dwell_seconds')} s" if z.get('monitoring',{}).get('dwell_seconds') else 'Sem limite'} for z in zones], hide_index=True, use_container_width=True)
    try:
        preview = saved_zones_frame(frame, zones)
        if preview: st.image(preview, caption='Mapa das zonas cadastradas', width='stretch')
    except Exception as exc: st.warning(redact(exc))
    if not idle or imported: return
    targets = {z['zone_id']: z for z in zones}
    if st.session_state.pop('a3_reset_zone_target', False): st.session_state['a3_zone_target'] = '__new__'
    target = st.selectbox('Zona para editar', ['__new__', *targets], format_func=lambda k: 'Criar nova zona' if k == '__new__' else targets[k]['name'], key='a3_zone_target')
    epoch = st.session_state.get('a3_editor_epoch', 0)
    if st.session_state.get('a3_target_previous') != target:
        epoch += 1; st.session_state['a3_editor_epoch'] = epoch
        st.session_state['a3_target_previous'] = target; st.session_state.pop('a3_pending_geometry', None)
    old = targets.get(target)
    if frame:
        st.subheader('Desenhar área')
        st.caption('Desenhe um polígono e confirme no editor. Ao editar apenas nome ou condições, não é necessário redesenhar.')
        value = _b6_editor(background=frame, key=f'a3_zone_editor_{epoch}')
        if isinstance(value, dict) and 'submitted_at' in value:
            request = (epoch, value['submitted_at'])
            if st.session_state.get('a3_last_b6_request') != request:
                st.session_state['a3_last_b6_request'] = request
                shapes = value.get('zones', [])
                if len(shapes) == 1:
                    st.session_state['a3_pending_geometry'] = shapes[0]
                    st.success('Área selecionada. Preencha as condições abaixo.')
                else:
                    st.session_state.pop('a3_pending_geometry', None)
                    st.warning('Desenhe somente uma área por vez.')
    shape = st.session_state.get('a3_pending_geometry') or old
    cfg = suggest_monitoring(old) if old else {'risk_level':'ATTENTION','max_people':None,'dwell_seconds':0,'person_class':'pessoa'}
    with st.form(f'a3_save_one_{epoch}'):
        st.subheader('Condições da zona')
        name = st.text_input('Nome', value=old['name'] if old else '')
        c1,c2,c3 = st.columns(3)
        risk = c1.selectbox('Nível de risco', list(RISK_LABELS), index=list(RISK_LABELS).index(cfg['risk_level']), format_func=RISK_LABELS.get)
        maximum = c2.number_input('Capacidade (pessoas)', min_value=0, value=cfg['max_people'], step=1, placeholder='Sem limite')
        dwell = c3.number_input('Permanência (segundos)', min_value=0, value=cfg['dwell_seconds'], step=1, help='0 = sem limite de permanência')
        st.caption('Zona proibida: capacidade zero. Capacidade vazia: sem limite. Salvar cria um rascunho local.')
        save = st.form_submit_button('Salvar zona', type='primary')
    if save:
        try:
            if shape is None: raise ValueError('Desenhe uma área antes de salvar.')
            # Keep configured person class on edits; use deployment setting for new zones.
            person = cfg['person_class'] if old else os.getenv('A3_PERSON_CLASS', 'pessoa')
            save_one_zone(zones, shape, name, {'risk_level':risk, 'max_people':0 if risk=='PROHIBITED' else maximum,
                'dwell_seconds':dwell, 'person_class':person}, edit_id=target if old else None)
            st.session_state.pop('a3_pending_geometry',None)
            st.session_state['a3_editor_epoch'] = epoch+1
            st.session_state['a3_reset_zone_target'] = True
            st.rerun()
        except Exception as exc: st.error(redact(exc))
    if old and st.button('Excluir zona', key=f'a3_delete_{target}'): _delete_dialog(zones, target)
    if zones and st.button('Excluir todas as zonas', key='a3_delete_all'): _delete_dialog(zones)
