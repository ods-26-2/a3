import streamlit as st
import pandas as pd
import plotly.express as px
from theme import PRIMARY_BLUE, SECONDARY_BLUE, LIGHT_BLUE


def render_violations_chart_component(df: pd.DataFrame):
	st.subheader('Violações por hora')
	if df.empty:
		st.info('Nenhuma violação para representar.')
		return
	st.caption(f'{len(df)} violações na fonte selecionada, por câmera')
	df_chart = df.copy()
	df_chart['Hour'] = pd.to_datetime(df_chart['Horário da violação']).dt.strftime('%H:00')
	grouped_df = df_chart.groupby(['Hour', 'Nome da câmera']).size().reset_index(name='Count')
	pivot_df = grouped_df.pivot(index='Hour', columns='Nome da câmera', values='Count').fillna(0).astype(int)
	pivot_df['Total'] = pivot_df.sum(axis=1)
	all_hours = sorted(set(grouped_df['Hour']))
	pivot_df = pivot_df.reindex(all_hours, fill_value=0)
	tab_graph, tab_table = st.tabs(['Gráfico', 'Tabela'])
	with tab_graph:
		fig = px.bar(grouped_df, x='Hour', y='Count', color='Nome da câmera',
			category_orders={'Hour': all_hours}, barmode='stack',
			color_discrete_sequence=[PRIMARY_BLUE, SECONDARY_BLUE, LIGHT_BLUE])
		fig.update_layout(xaxis_title='', yaxis_title='',
			plot_bgcolor='rgba(0,0,0,0)', paper_bgcolor='rgba(0,0,0,0)',
			legend_title_text='', legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='left', x=0))
		st.plotly_chart(fig, use_container_width=True)
	with tab_table:
		st.dataframe(pivot_df.style.highlight_max(axis=0, color=PRIMARY_BLUE, subset=['Total']),
			use_container_width=True)


def render_registration_latency_component(df: pd.DataFrame):
    """Separate first registration from first server-side dashboard publication."""
    st.subheader('Latência — detecção até registro e Dashboard')
    st.caption('Atualização automática a cada 1 segundo enquanto o Dashboard está aberto. '
               'A primeira publicação pode incluir tempo de espera com o Dashboard fechado. '
               'A origem é o início informado pelo S2 (ZONE_ENTER); sincronize os relógios.')
    required = {'Tipo', 'Risco', 'Latência (ms)', 'Registro A3 (UTC)', 'Latência Dashboard (ms)', 'Primeira publicação no Dashboard (UTC)'}
    if not required.issubset(df.columns):
        st.info('Não há medições disponíveis nesta fonte.')
        return
    entries = df.loc[(df['Tipo'] == 'ZONE_ENTER') & (df['Risco'] == 'PROHIBITED')].copy()
    st.caption(f'{len(entries)} entrada(s) proibida(s) no histórico exibido.')
    for label, metric, time_col in (
        ('Detecção → registro A3', 'Latência (ms)', 'Registro A3 (UTC)'),
        ('Detecção → publicação no Dashboard', 'Latência Dashboard (ms)', 'Primeira publicação no Dashboard (UTC)'),
    ):
        st.markdown(f'**{label}**')
        valid = entries.loc[entries[metric].notna()].copy()
        st.caption(f'{len(valid)} de {len(entries)} entradas com medição válida.')
        if valid.empty:
            st.info('Aguardando novas entradas com medição válida; registros antigos não recebem valores retroativos.')
            continue
        values = valid[metric]
        cols = st.columns(3)
        cols[0].metric('Média', f'{values.mean()/1000:.2f} s')
        cols[1].metric('Mínima', f'{values.min()/1000:.2f} s')
        cols[2].metric('Máxima', f'{values.max()/1000:.2f} s')
        valid = valid.sort_values(time_col)
        seconds_col = metric.replace('(ms)', '(s)')
        valid[seconds_col] = valid[metric].astype(float)/1000
        fig = px.scatter(valid, x=time_col, y=seconds_col, color='Nome da câmera',
                         hover_data=['Zona (ID)', 'ID do evento'])
        fig.update_traces(marker={'size': 9})
        st.plotly_chart(fig, use_container_width=True, key='a3_latency_' + metric)
