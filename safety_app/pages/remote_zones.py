"""A3 local import UI. Never publish ZONES or fetch without explicit approval."""
import os
from urllib.parse import urlsplit
import streamlit as st
from services import remote_zones as remote
from services import rules_sync as rs
from services.zones import load_zones
from services.kafka_config import get_kafka_bootstrap_servers


def render_remote_import(width, height):
    if not remote.local_mode():
        return
    with st.expander('Importar ZONES da nuvem (reutilizar S1 remoto)', expanded=not bool(load_zones())):
        st.info('Apenas leitura: consulte anúncios no Kafka, obtenha o JSON original e preserve os IDs. Nenhuma zona será republicada. Para a simulação, o A3 enviará RULES oficiais ao S2 após aprovação.')
        st.warning('Não execute outro A3 ativo para a mesma aplicação durante a homologação. O registro da VM pode estar em rede privada; nesse caso, obtenha o JSON e SHA-256 instalados no S1.')
        if st.button('Consultar histórico remoto (somente leitura)'):
            try:
                with st.spinner('Consultando anúncios, comandos RULES e posições recentes...'):
                    st.session_state['a3_remote_discovery'] = remote.discover(get_kafka_bootstrap_servers())
            except Exception as exc:
                st.error(f'Consulta falhou: {exc}')
        result = st.session_state.get('a3_remote_discovery', {})
        descriptors = result.get('descriptors', {})
        if result:
            st.caption('Versões S1 observadas em posições recentes (não prova instalação atual): '+(', '.join(result['observed']) or 'nenhuma'))
            for note in result['notes']: st.warning(note)
        version_list = sorted(descriptors, key=lambda v:int(v.rsplit('-',1)[-1]), reverse=True)
        selection = st.selectbox('Anúncio ZONES encontrado', ['Informar versão manualmente', *version_list], index=1 if version_list else 0)
        desc = descriptors.get(selection)
        if desc:
            p = remote.validate_descriptor(desc)
            version = p['artifact_version']; sha = p['hash_sha256']
            st.json(p)
            uri = urlsplit(p.get('uri',''))
            suggested = f'{uri.scheme}://{uri.netloc}' if uri.scheme in ('http','https') and uri.hostname and not uri.username and not uri.password else ''
            origin = st.text_input('URL base remota autorizada (igual à do anúncio)', value=suggested, key='a3_import_origin_'+version)
            if st.button('Recuperar JSON pelo registro remoto', disabled=not origin.strip()):
                try:
                    raw=remote.download_descriptor(desc,origin)
                    st.session_state['a3_remote_download']={'version':version,'sha':sha,'raw':raw}
                    st.success('JSON recuperado e SHA-256 validado.')
                except Exception as exc: st.error(f'Registro inacessível ou inválido: {exc}. Use o JSON original do S1 abaixo.')
        else:
            version=st.text_input('Versão instalada no S1 (exata)',value='')
            sha=st.text_input('SHA-256 original (fornecido pelo S1 ou anúncio)')
        uploaded=st.file_uploader('Ou selecione o JSON original instalado no S1',type=['json'],key='a3_remote_upload')
        saved=st.session_state.get('a3_remote_download',{})
        raw=uploaded.getvalue() if uploaded else saved.get('raw') if saved.get('version')==version and saved.get('sha')==sha else None
        a,b=st.columns(2)
        w=a.number_input('Largura do quadro remoto (px)',min_value=1,value=width,step=1,key='a3_import_w')
        h=b.number_input('Altura do quadro remoto (px)',min_value=1,value=height,step=1,key='a3_import_h')
        minimum=max(result.get('rules_floor',1),rs.state().get('remote_rules_floor',1),int(os.getenv('A3_RULES_MIN_VERSION','1')))
        floor=st.number_input('Próxima versão mínima RULES acordada',min_value=minimum,max_value=99999,value=minimum,step=1,help='Estimativa baseada no histórico disponível; confirme se existem versões anteriores não retidas. S2 rejeita versões conflitantes.')
        if (rs.state().get('zones') or {}).get('mode')=='remote' and st.button('Atualizar somente numeração mínima RULES'):
            try:
                remote.update_rules_floor(int(floor))
                st.success('Numeração mínima atualizada localmente. Nenhuma regra enviada.')
            except Exception as exc: st.error(str(exc))
        valid=False
        if raw is not None and w and h:
            try:
                content,zones=remote.decode_zones(raw,version,sha,int(w),int(h))
                st.dataframe([{'ID original':z['zone_id'],'Nome':z['name'],'Capacidade S1':z.get('max_occupancy'),'Classes':z.get('classes')} for z in content['zones']],hide_index=True)
                valid=True
            except Exception as exc: st.error(str(exc))
        if result.get('observed') and version not in result['observed']:
            st.warning('A versão selecionada não apareceu nas posições recentes do S1. Confirme com o responsável pelo S1 antes de importar.')
        previous=load_zones()
        confirm_key='a3_remote_confirm_'+rs.digest([version,sha,w,h,previous])[:20]
        confirm=st.checkbox('Confirmo a versão atualmente instalada no S1, resolução e substituição das zonas locais. Nenhum anúncio ZONES será enviado.',key=confirm_key)
        if st.button('Importar e reutilizar versão remota',type='primary',disabled=not(valid and confirm)):
            try:
                remote.import_zones(raw,version,sha,int(w),int(h),expected_zones=previous,rules_floor=int(floor),descriptor=desc)
                st.session_state.pop('a3_remote_download',None)
                st.session_state['a3_import_success']=version
                st.session_state['a3_editor_epoch']=st.session_state.get('a3_editor_epoch',0)+1
                st.session_state.pop('a3_pending_geometry',None)
                st.rerun()
            except Exception as exc: st.error(f'Importação falhou: {exc}')
    version=st.session_state.pop('a3_import_success',None)
    if version: st.success(f'{version} importada. Revise as condições de cada zona e salve a matriz de decisão.')
