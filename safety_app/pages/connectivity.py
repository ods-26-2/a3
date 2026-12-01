"""Read-only Kafka connectivity diagnostics for the configured cluster."""
import streamlit as st
from services.connectivity import check_kafka_metadata
from services.kafka_config import get_kafka_bootstrap_servers

def render_connectivity_page():
    st.title('Diagnóstico Kafka')
    brokers = get_kafka_bootstrap_servers()
    st.caption('Consulta somente metadados; não publica, consome nem cria tópicos.')
    if not brokers:
        st.error('A3_KAFKA_BOOTSTRAP_SERVERS não está configurada.')
        return
    st.write(f'**Cluster configurado:** `{brokers}`')
    if st.button('Consultar metadados do cluster', type='primary'):
        try:
            from confluent_kafka.admin import AdminClient
            from services.s1_integration import kafka_settings_from_env
            client = AdminClient({**kafka_settings_from_env(),
                'bootstrap.servers': brokers, 'client.id': 'a3-connectivity-check',
                'socket.timeout.ms': 8000, 'api.version.request.timeout.ms': 8000})
            metadata = client.list_topics(timeout=8)
            if not metadata or not metadata.brokers:
                st.error('O cluster não retornou metadados de brokers.')
                return
            st.success(f'{len(metadata.brokers)} broker(s) alcançável(is).')
            st.write('**Tópicos de entrada do A3:**')
            required = ('ods.s2.event', 'ods.s2.entity', 'ods.s3.alert')
            rows = [{'Tópico': name, 'Estado': 'Disponível' if name in metadata.topics else 'Ausente'}
                for name in required]
            st.dataframe(rows, hide_index=True, use_container_width=True)
            if any(row['Estado'] == 'Ausente' for row in rows):
                st.warning('Há tópicos consumidos pelo A3 que não aparecem nos metadados. Verifique criação, ACLs e nomes.')
        except Exception as exc:
            st.error(f'Falha ao consultar metadados Kafka: {type(exc).__name__}: {exc}')
