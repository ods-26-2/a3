# Alterações A3 — preparação para homologação Sprint 4

Base de trabalho: A3 `2c22c5c` (conforme confirmado pelo usuário).

## Alterações

- Retirado o modo mock da navegação e da execução operacional: dashboard, alertas e clipes usam somente serviços reais.
- Removida a página do simulador e retirados os dados de demonstração da pasta operacional `data/`; simulador e fixtures permanecem em `tests/support/` e `tests/fixtures/` para a suíte automatizada.
- Kafka deixou de possuir IP/porta padrão embutidos. A3 exige `A3_KAFKA_BOOTSTRAP_SERVERS` (aceita `KAFKA_BOOTSTRAP_SERVERS` como compatibilidade de configuração).
- Startup do consumidor faz preflight de metadados, exige `ods.s2.event`, `ods.s2.entity` e `ods.s3.alert`, aguarda atribuição de partições e falha de modo explícito.
- Consumidor passa a confirmar offsets manualmente depois de processar cada mensagem.
- Um consumidor é compartilhado pelo processo Streamlit para evitar que cada sessão de navegador entre no mesmo grupo Kafka e divida as partições.
- A3 continua consumindo `ods.s2.event`/`ods.s2.entity` e `ods.s3.alert`; não consome diretamente os tópicos de saída S1, pois esses são entradas do S2 na arquitetura documentada.
- Publicação do artefato ZONES exige o registro compartilhado e anúncio Kafka real; a interface diferencia confirmação do broker da aplicação efetiva pelo S1.
- Clipes: consulta de descritores S4 por Kafka e mídia pela rota HTTP documentada `/api/v1/clips/{clip_id}/media`.
- Alertas: retirada de clientes e telas de simulação S3; callbacks B6.3 encaminham ações ao S3 real.
- B6.1/B6.2/B6.3 mantêm os módulos compilados e as APIs públicas. Os testes de integridade/hash dos módulos B6 existentes passaram. B6.4/AppShell não foi inserido dentro do Streamlit porque o componente encapsulado não envolveria o DOM das páginas e criaria navegação concorrente; a decisão está documentada em `B6_COMPATIBILITY.md`.
- Adicionado bloqueio de prontidão: sem broker, endpoint HTTP S4, registro compartilhado, política A3 salva e zonas com níveis de risco configurados, o A3 fica em modo de configuração e não consome eventos.
- Docker Compose exige variáveis explícitas e monta o registro compartilhado.

## Verificações executadas nesta preparação

- `python -m pytest -q`: **96 passed, 53 subtests passed**.
- `compileall`: sintaxe Python aprovada.
- `node --check`: sintaxe dos três módulos B6 compilados e das três bridges aprovada.
- Os testes de integridade dos artefatos B6 incluídos no A3 passaram.

## Não executado / depende da infraestrutura

- Não foi possível iniciar o Streamlit neste ambiente de preparação porque o pacote Streamlit não está instalado aqui.
- Docker/Compose não está disponível neste ambiente; a validação do Compose deve ser executada no host de implantação após preencher `.env`.
- Não houve conexão com Kafka, S1, S2, S3, S4, Jetson ou câmeras reais.
- O script `scripts/sync_b6_assets.py --verify` não foi executado contra um checkout local do B6. Os módulos B6 empacotados passaram os testes de hash já existentes e as APIs públicas foram conferidas contra os fontes consultados; a verificação byte a byte contra o checkout B6 fixado deve ser feita no ambiente que tenha o repositório B6 e `tsc`.
