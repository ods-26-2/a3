> **Revisão vigente — S1 HTTP atualizado (02/12/2026):** siga primeiro [GUIA_OPERACIONAL_VER6.md](GUIA_OPERACIONAL_VER6.md). Na VM GCE, em `safety_app`, execute `bash subir.sh`; localmente `bash subir.sh --local`. Não edite o `.env` para a implantação padrão. O texto abaixo é histórico (incluindo instruções de entrega manual e limitações antigas do S1).

> **Atualização 02/12/2026:** consulte `ATUALIZACAO_HTTP_VER6.md` na raiz do pacote para o modo HTTP, vídeo Jetson e limitações atuais. Os procedimentos abaixo descrevem a versão anterior.

> **Atualização 02/12/2026:** consulte `GUIA_OPERACIONAL_VER6.md` na raiz do pacote para os procedimentos e testes vigentes. O conteúdo abaixo é histórico; os controles START/STOP e diagnóstico/logs já estão integrados na interface.

# Revisão da interface de homologação — 01/12/2026

## Escopo

Revisão estática do código da [main do A3](https://github.com/ods-26-2/a3/tree/056e71058e2de0ae94d2e1c6f2ae9453abc6728a), commit `056e71058e2de0ae94d2e1c6f2ae9453abc6728a`, obtido do ZIP original enviado pelo usuário e sobreposto pelo pacote de interface limpa. Não foi executado o navegador/Streamlit: o contêiner não tem Streamlit, confluent-kafka, Docker nem acesso DNS para clonar o GitHub. Nenhum comando Kafka foi enviado nesta revisão.

## Estado anterior e ajuste

| Área | Evidência na base | Ajuste entregue |
|---|---|---|
| Navegação | `main.py` já não registra a página simulador | Exclusão física no projeto montado; nenhuma navegação de demonstração. Em falha de inicialização, `engine` fica indisponível. |
| Dashboard | `pages/dashboard.py`, `components/violations_chart.py` e `violations_table.py` recebem o dataframe do consumidor, sem gerador fictício | Estado vazio explícito; sem tabela/gráfico de preenchimento. |
| Matriz | `services/risk_policy.py:default_policy` contém graus de exemplo, inclusive override para vehicle; `pages/risk_matrix.py` carregava o baseline quando não havia arquivo | Rascunho inicial sem zonas/regras, confirmação e política salva obrigatória; `main.py` injeta leitor estrito. Parâmetros gerais editáveis não são observações fictícias. |
| Alertas | `services/alert_delivery.py:default_delivery_policy` contém `role:supervisor`; `pages/alerts.py` pré-preenchia essa política | Destinatários/canais inicialmente vazios; confirma configuração; usa apenas S3 para histórico e ações. Sem renderizar console de alertas vazio. |
| Clipes | `pages/clips.py` e `services/clips.py` consultam `ods.s4.clip.query` e usam HTTP | Mantidos. Não há fallback para vídeo demonstrativo. |
| Zonas | `services/zones.py:load_zones` já retornava lista vazia sem arquivo; o pacote anterior sugeria 1920x1080 | Dimensões obrigatórias, sem presumir resolução. Exige confirmação da fonte, polígonos e limites. Não cria zona automaticamente. |
| RULES / ROUTING | `pages/contracts.py` do pacote anterior fornecia exemplos de entrada e destinatários | Remove exemplos de conteúdo. JSON inicia com arrays vazios. Mantém guardas de publicação explícita e substituição de RULES. |
| Dados persistidos | O Compose montava `./data` e `./db`; o consumidor usava `earliest` | Volumes novos e exclusivos de homologação; grupo novo com offset reset `latest`. A cópia anterior não é apagada. |
| Docker | Dockerfile original fazia `COPY . .` | Cópia explícita de código operacional e `.dockerignore`. Exclui testes, fixtures, dados, segredos, caches e simulador do build. |

## Arquivos eliminados da montagem completa

- `safety_app/pages/simulator.py`
- `safety_app/services/integrated_simulator.py`
- `safety_app/services/mock_validation.py`
- `safety_app/services/violations.py` (wrapper de demonstração)
- `safety_app/data/a3_demo_video.mp4`
- `safety_app/data/mock_clips.json`
- `safety_app/data/mock_scenarios.json`
- `safety_app/db/safaty.py` (placeholder de conexão mock)

A montagem já realizada também exclui estado de runtime em `data/`, caches e bancos versionados/acidentais. Os arquivos de `tests/fixtures` e `tests/support` permanecem no projeto fonte para regressões offline; não são copiados na imagem operacional. Os helpers legados `demo_policy`, `default_delivery_policy`, `MockS3Client` e `_mock_envelope` continuam definidos nos módulos de serviço para compatibilidade dos testes existentes, mas não são selecionados pelo `main.py`, pelas páginas ou pelos provedores estritos do runtime. As versões conhecidas com token `demo` são recusadas nas políticas operacionais. Isso não é um detector geral de dados fictícios renomeados.

## Procedimento para homologar

1. Extraia este projeto completo em pasta nova e mantenha a instância antiga desligada. Não importe bancos antigos ou fixtures para as novas pastas. Preserve os arquivos antigos para auditoria.
2. Revise o `.env`, mantenha os dois flags de alertas em 0 e valide o Compose. Execute `docker compose up -d --build`.
3. Abra `http://localhost:8501`. Sem zonas e política deve aparecer configuração pendente, sem eventos ou gráficos falsos. Abra cada página e confirme que não existe menu Simulador, dados de exemplo nos editores, alertas fictícios ou vídeo local.
4. Cadastre somente as zonas da fonte real e a resolução efetiva. Confirme o JSON, sua versão e SHA com S1. Cadastre a matriz e regras reais acordadas. O S2 pode substituir regras de toda a instância; não envie sem autorização da equipe.
5. Inicie o consumidor antes de solicitar o I1. Confirme os tópicos e o grupo Kafka no diagnóstico. Use o script I1 manual apenas no intervalo de GPU autorizado. Confirme o evento em `ods.s2.event`, sua zona, fonte e classe antes de validar a linha e gráfico no dashboard.
6. Consulte S3 e S4 por `event_id` real. Valide o operador e a mídia HTTP real. Confirme que a reprodução, as ações S3 e a atualização das telas funcionam. Uma ausência de dados deve continuar sendo exibida como estado vazio, não como erro de detecção inventado.

## Limitações remanescentes

- `latest` evita o replay inicial do backlog apenas quando o grupo não possui offset válido; mensagens novas, inclusive testes enviados por outras equipes, podem chegar. A consulta explícita ao histórico S3 pode retornar registros antigos. Não há marcador confiável de mock no contrato consultado. O isolamento por fonte/instância continua pendente; `A3_SOURCE_ID` é parâmetro do editor, não filtro geral de eventos. Confirme com S2/S3 a separação de tráfego durante homologação.
- Não foi validado visualmente o layout, a execução Docker, o Kafka remoto, o carregamento real do S1/S2, as permissões S3 ou a mídia S4. O resultado é uma preparação de código, não homologação concluída.
- Não foram alterados os algoritmos B6 ou os repositórios das outras equipes. A limitação do B6 atual para restaurar desenhos salvos e as pendências da integração anterior continuam registradas no README.
