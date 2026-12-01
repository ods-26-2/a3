# A3 — execução real para homologação Sprint 4

Esta entrega remove os caminhos de demonstração da interface operacional. O A3 inicia somente quando consegue consultar metadados Kafka e obter atribuição de partições dos tópicos que consome. Não há fallback para dados sintéticos.

## Posição correta do A3 no fluxo 6c

O A3 **não consome diretamente** `ods.s1.position`, `ods.s1.zone_transition` ou `ods.s1.zone_occupancy`. Esses tópicos são saídas do S1 e entradas do S2. O S2 também consome `ods.i2.tracks`, `ods.i9.ppe_compliance` e os demais tópicos definidos em seu próprio contrato; depois publica `ods.s2.entity` e `ods.s2.event`. O A3 consome essas duas saídas e `ods.s3.alert`.

Fluxo relevante:

```text
Jetson: P4/P5/P6/P7 + I1-I9
          |
          +-- Kafka local: mensagens não-stream entre camadas 1 e 2
          |
          +-- Kafka da nuvem: eventos I*, sessão, replay e pan-tilt
                                      |
                         S1: ods.s1.position / zone_transition / zone_occupancy
                                      |
                         S2: consome S1 + I2/I9 e publica
                             ods.s2.entity / ods.s2.event
                                      |
                         A3: consome S2; decide risco e apresenta alertas
                          |                       |
                         S3                 S4 (consulta Kafka)
                                                  |
                                         HTTP para recuperar MP4
```

O A3 publica o artefato ZONES e seu anúncio `ods.artifact.published` para o S1. O broker confirmar a publicação não prova que o S1 carregou o arquivo: A3 e S1 precisam ler o mesmo registro compartilhado e o log do S1 deve confirmar a aplicação da versão.

## Configuração

1. Copie `.env.example` para `.env`.
2. Configure `A3_KAFKA_BOOTSTRAP_SERVERS` com o mesmo cluster usado por S1, S2 e S4. Não há IP ou porta padrão embutidos.
3. Configure `A3_S1_REGISTRY_HOST_PATH` para o caminho host do registro compartilhado que S1 também monta. O container A3 o vê como `/shared/artifacts`.
4. Para execução direta fora do Docker, configure `A3_S1_REGISTRY_DIR` com o mesmo caminho compartilhado. No Compose, o caminho interno é `/shared/artifacts`.\n5. Configure `A3_S4_HTTP_BASE_URL` com a URL HTTP do S4 que seja acessível pelo navegador do operador (não use `localhost` se o navegador estiver em outra máquina).
6. Configure `A3_OPERATOR_ID` no formato `user:<id>` para ações B6/S3.
7. Só habilite `A3_PUBLISH_S3_ALERTS=1` e `A3_S3_COMMANDS_EXCLUSIVE=1` depois de confirmar que o ROUTING automático do S3 não criará os mesmos alertas. Por padrão, o envio contextual A3→S3 fica desligado para evitar duplicidade.

As variáveis opcionais de segurança Kafka usam o prefixo `A3_KAFKA_` (`SECURITY_PROTOCOL`, `SASL_MECHANISM`, `SASL_USERNAME`, `SASL_PASSWORD`, `SSL_CA_LOCATION`).

## Inicialização

```bash
cd safety_app
cp .env.example .env
# Edite .env com os endereços e caminhos reais
docker compose config
docker compose up --build -d
docker compose logs -f app
```

A interface fica em `http://<IP-DO-HOST-A3>:8501`.

Para execução sem Docker:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
set -a; source .env; set +a
streamlit run main.py
```

## Comportamento de inicialização

- Sem `A3_KAFKA_BOOTSTRAP_SERVERS`: a aplicação para com erro explícito.
- Sem broker acessível, metadados ou tópicos consumidos (`ods.s2.event`, `ods.s2.entity`, `ods.s3.alert`): a aplicação não apresenta o dashboard como operacional.
- O A3 usa um consumidor por processo Streamlit, compartilhado entre sessões.
- O A3 confirma offsets após processar a mensagem recebida.
- O A3 não cria tópicos Kafka.
- A3 não consome as saídas S1 diretamente; o S2 é o consumidor dessas saídas.
- O fluxo de clipes consulta `ods.s4.clip.query` pelo Kafka; a mídia é recuperada em `/api/v1/clips/{clip_id}/media` por HTTP. O S4 deve publicar um descritor com `clip_id` e manter sua API HTTP acessível.
- O player B6.1 recebe uma URL HTTP(S); o A3 não inventa URL baseada em caminho de filesystem nem transfere mídia pelo Kafka.

## Teste ponta a ponta necessário

1. Confirmar logs e sessão ativa do P4/P5/P6/P7 na Jetson.
2. Confirmar I2/I3/I9 e Kafka da nuvem recebendo eventos reais.
3. Confirmar no S1 a aplicação do artefato ZONES anunciado pelo A3.
4. Confirmar que o S2 consome as saídas S1 e publica `ods.s2.entity`/`ods.s2.event`.
5. Confirmar que o A3 recebe o evento e registra a decisão na projeção SQLite.
6. Confirmar que S3 publica `ods.s3.alert` e que o A3 atualiza a projeção.
7. Confirmar consulta S4 via Kafka e reprodução do MP4 pela API HTTP.

Os testes automatizados do A3 não substituem essas verificações em Jetson/nuvem. A atualização não instala nem altera S1, S2, S3, S4, B6, P4 ou I1–I9.
\n## Fixtures de teste\n\nOs arquivos e módulos `mock_*`/`integrated_simulator` permanecem apenas porque a suíte automatizada testa a matriz e os contratos offline. Eles não são importados nem expostos pela navegação operacional. A página do simulador foi removida da aplicação.\n