> **Revisão vigente — S1 HTTP atualizado (02/12/2026):** siga primeiro [../GUIA_OPERACIONAL_VER6.md](../GUIA_OPERACIONAL_VER6.md). Na VM GCE, em `safety_app`, execute `bash subir.sh`; localmente `bash subir.sh --local`. Não edite o `.env` para a implantação padrão. O texto abaixo é histórico (incluindo instruções de entrega manual e limitações antigas do S1).

> **Atualização 02/12/2026:** consulte `ATUALIZACAO_HTTP_VER6.md` na raiz do pacote para o modo HTTP, vídeo Jetson e limitações atuais. Os procedimentos abaixo descrevem a versão anterior.

> **Atualização 02/12/2026:** consulte `GUIA_OPERACIONAL_VER6.md` na raiz do pacote para os procedimentos e testes vigentes. O conteúdo abaixo é histórico; os controles START/STOP e diagnóstico/logs já estão integrados na interface.

# A3 — execução real para homologação Sprint 4

Atualização proposta sobre a `main` do A3, commit `056e71058e2de0ae94d2e1c6f2ae9453abc6728a`. A revisão de 01/12/2026 limpa a interface e a imagem Docker. Preserva os contratos S2/S3/S4, os algoritmos de classificação, os componentes B6 originais e a solicitação manual do I1. O consumidor passa a aceitar uma política explícita de offset.

## Posição do A3 no fluxo 6c

O A3 não consome diretamente `ods.s1.position`, `ods.s1.zone_transition` ou `ods.s1.zone_occupancy` nesta versão. O S2 consome S1 e as demais entradas previstas, como I2 e I9, e publica `ods.s2.entity` e `ods.s2.event`. O A3 consome essas duas saídas e `ods.s3.alert`.

```text
Operador -> script manual -> ods.i1.command -> I1 (VER6)
                                               |
                                      ods.i1.detections
                                               |
                                              I2
                                               |
                                      ods.i2.tracks
                                               |
                      ZONES -> S1 -> ods.s1.* -> S2
                                               |
                              ods.s2.event / ods.s2.entity
                                               |
                                              A3
                                              / \
                                             S3  S4 (consulta Kafka / mídia HTTP)
```

O B5 de MOD-1 fornece pacotes MODEL e as engines foram validadas na Jetson em 28/11/2026. Isso não demonstra que exista um armazenamento remoto de ZONES acessível pelo A3 e pelo S1. O S1 aceita um ZONES fixado em arquivo local ou um registro compartilhado `registry://`. Não há API B5 de ZONES identificada nos repositórios consultados.

## Configuração padrão (modo manual)

1. Em `safety_app`, use o `.env` de homologação fornecido, preservando as configurações reais que já possuía; `.env.example` é alternativa. Nunca faça commit do `.env` real.
2. Configure `A3_KAFKA_BOOTSTRAP_SERVERS` com o broker compartilhado. O exemplo usa o endereço informado para a homologação; o Python não adivinha o broker.
3. Mantenha `A3_ZONES_MODE=manual`. Não há montagem compartilhada obrigatória. O JSON exportado fica em `/app/data/zones_exports` no container (`./data_homologacao/zones_exports` no host, por padrão).
4. Confirme `A3_SOURCE_ID`. O I1 usa `VER6` por padrão para arquivos da equipe, mas o P4/SHM pode fornecer outro identificador. Use a mesma fonte no S1, S2, I2 e I3, conforme o contrato.
5. Configure `A3_S4_HTTP_BASE_URL` com a URL HTTP acessível ao navegador do operador (não use localhost se o navegador estiver em outra máquina).
6. Configure `A3_OPERATOR_ID` no formato `user:<id>` apenas após receber um identificador válido do S3.
7. Preserve `A3_PUBLISH_S3_ALERTS=0` e `A3_S3_COMMANDS_EXCLUSIVE=0` na homologação atual para não criar uma segunda geração automática de alertas.
8. As opções de segurança Kafka `A3_KAFKA_SECURITY_PROTOCOL`, `A3_KAFKA_SASL_MECHANISM`, `A3_KAFKA_SASL_USERNAME`, `A3_KAFKA_SASL_PASSWORD`, `A3_KAFKA_SSL_CA_LOCATION` continuam opcionais. O broker informado não exige autenticação; proteja acessos e dados reais.

```bash
cd safety_app
# O .env já está incluído; revise antes de iniciar.
# Revise o .env
docker compose config
docker compose up --build -d
docker compose logs -f app
```

O Streamlit fica em `http://<IP-DO-HOST-A3>:8501`. `docker compose config` pode exibir valores de ambiente; não publique sua saída sem revisão.

### Entrega manual de ZONES

A próxima versão sugerida pelo acordo atual é `zones-a3-3`, configurada em `A3_ZONES_NEXT_VERSION`. Consulte `../PLANO_INTEGRACAO_S1_I1.md` para a sequência acordada.

- Confirme a câmera, resolução, classe do objeto, polígonos, histerese e limites operacionais com S1/I2. O valor inicial `pessoa` é a classe de I1/VER6 e I2 preserva a classe. O ZONES de exemplo do S1 usa `person` e `cam_frontal`: é necessário alinhar ambos antes da homologação.
- Cadastre e confirme as zonas no editor B6.2 do A3; salve a matriz de risco com os mesmos `zone_id`.
- No editor A3, informe uma versão **nova e acordada** com S1 (nesta revisão, `zones-a3-3`, se continuar disponível). Clique em **Gerar JSON ZONES para entrega manual**, baixe o arquivo e envie também a versão e o SHA-256 apresentado.
- O S1 deve instalar exatamente esses bytes, ajustar `S1_ZONES_FILE`, `S1_ZONES_VERSION` e, se utilizado, `S1_ZONES_SHA256`, e reiniciar sua instância conforme seu processo de implantação. Não é necessário mudar o código S1 para essa modalidade.
- Confirme nos logs do S1 e nas mensagens reais `ods.s1.*` o `artifact_version` e `source_id` esperados. A exportação local não comprova aplicação remota. Nunca reutilize uma versão publicada com outro conteúdo.
- O A3 pode iniciar seu consumidor mesmo sem esse volume, mas o processamento de eventos contextualizados continua dependendo de S1/S2 operacionais e da correspondência entre as zonas. Não declare homologação ponta a ponta somente porque o consumidor Kafka iniciou.

### Registro compartilhado opcional (modo shared)

Use apenas se a infraestrutura realmente disponibilizar os mesmos bytes ao S1 e ao A3. Não basta criar duas pastas locais com o mesmo nome.

No `.env`, configure `A3_S1_REGISTRY_HOST_PATH` com o caminho real no host. Depois:

```bash
docker compose -f docker-compose.yml -f docker-compose.shared.yml config
docker compose -f docker-compose.yml -f docker-compose.shared.yml up --build -d
```

O override fixa `A3_ZONES_MODE=shared` e monta o registro em `/shared/artifacts`. O S1 precisa configurar seu próprio `S1_REGISTRY_DIR` para os mesmos arquivos e acompanhar o mesmo `artifact_id`. Antes de publicar, alinhe e preserve o histórico de versões já utilizado. O editor mantém o fluxo anterior de `ods.artifact.published` e reenvio. Um ACK de Kafka só prova entrega ao broker. Nunca anuncie um `registry://` cujo conteúdo não está disponível ao consumidor.

### Diretórios limpos e execução direta

A instalação recomendada é Docker Compose em uma pasta nova, extraída do ZIP completo. Os volumes de homologação são `./data_homologacao` e `./db_homologacao`. As pastas antigas não são apagadas nem montadas por padrão. Não copie bancos, JSONs ou vídeos de demonstração. O `.env` pode mudar os caminhos via `A3_DATA_HOST_PATH` e `A3_DB_HOST_PATH`, mas use apenas diretórios revisados.

Para rodar diretamente com Python, use a cópia completa extraída em uma pasta vazia, instale `requirements.txt`, exporte as variáveis do `.env` para o processo e execute `streamlit run main.py` dentro de `safety_app`. Fora do Docker os caminhos internos padrão continuam em `data/`; as variáveis de montagem do Compose não mudam esses caminhos. Não execute a versão direta em uma cópia antiga com dados não revisados.

## RULES / ROUTING

O comando `ods.s2.rules.command` já leva `artifact_version` e o array `rules` completos. A tela permite registrar a cópia local de RULES em `data/rules_registry` e usar o comando direto, sem depender de S1/B5. O tópico correto de retorno é `ods.s2.rules.reply`. Antes de enviar, confirme a versão vigente, as zonas, classes, instância S2 e regras autorizadas: o comando pode substituir as regras ativas. Preserve o histórico local para evitar reutilização de versão. Não publique um anúncio `registry://` para uma cópia local inacessível.

O fluxo original de anúncio ROUTING/S3 continua disponível quando houver registro real acessível. O S3 atual carrega ROUTING por arquivo na partida: use a nova exportação manual, com versão acordada e SHA-256, e entregue ao responsável do S3. Nenhuma publicação automática ocorre. Confirme a rota completa, pois o roteamento por tipo/status pode abranger outras aplicações. O envio RULES exige confirmação explícita da substituição autorizada. `A3_SHARED_REGISTRY_DIR` permanece opcional. Os flags de alertas continuam em zero.

## Solicitar VER6 pelo I1

Os scripts manuais agora leem `safety_app/.env`. Antes do START, execute `python scripts/diagnostico_i2.py --seconds 120 --output diagnostico_ver6.json` em terminal separado. Aguarde `PRONTO`. Omita `--source-id` na descoberta para não sobrescrever a fonte real. O relatório correlaciona `source_id`, `session_id` e `frame_index` para identificar as dimensões dos quadros I1 correspondentes; confirme com INV-1.

Execute `scripts/request_i1.py` em um terminal com Python e as dependências de `requirements.txt`, fora da aplicação. O script não é importado nem executado pelo Streamlit e não força a GPU de outra equipe. Consulte `LEIA-ME.md` na raiz do projeto para a sequência completa. O I1 na branch `develop` `3b2a9cc` usa JSON simples em `ods.i1.command` com `squad=VER6` e chave Kafka VER6.

```bash
python scripts/request_i1.py hold --dry-run
python scripts/request_i1.py hold --duration 120
# Em caso de interrupção abrupta, confirme STOP em outro terminal:
python scripts/request_i1.py stop --broker 34.66.235.91:9093
```

Somente execute o segundo comando no horário autorizado para homologação. `hold` renova START a cada 20 s (TTL 60 s) por padrão, pois HEARTBEAT sozinho não reabre uma sessão finalizada por EOF. `--renew heartbeat` é uma alternativa quando a fonte é contínua. O STOP é enviado ao encerrar normalmente, por Ctrl+C ou SIGTERM, mas não pode ser garantido em caso de término forçado, falta de energia ou rede. O I1 trabalha com um modelo por vez e não publica uma resposta de controle de sessão no código consultado; ACK do Kafka não significa que a GPU iniciou. Uma solicitação enfileirada pode permanecer até ser atendida ou removida por STOP.

## Comportamento de inicialização

- O A3 não usa fallback para dados sintéticos no runtime. Continua exigindo broker, endpoint HTTP S4 válido, política salva e zonas reais com risco configurado.
- O modo manual não exige diretório compartilhado; o modo shared continua exigindo-o.
- Sem broker acessível, metadados ou tópicos consumidos (`ods.s2.event`, `ods.s2.entity`, `ods.s3.alert`), o dashboard não pode operar.
- O A3 usa um consumidor por processo Streamlit, compartilhado entre sessões. Não cria tópicos Kafka. O grupo novo `a3-ver6-homologacao-live-v1` usa `A3_KAFKA_AUTO_OFFSET_RESET=latest` quando não há offset válido. Inicie e configure o A3 antes do START do I1. O Kafka retoma offsets existentes normalmente. `latest` não comprova a origem real das mensagens nem filtra outras equipes.
- O A3 confirma offsets após o processamento. `A3_SOURCE_ID` parametriza a exportação de zonas; não adiciona um filtro aos eventos do consumidor A3. Confirme a separação de fontes/instâncias no S2/S3 para evitar cruzamento de aplicações.
- O fluxo de clipes consulta `ods.s4.clip.query` pelo Kafka; mídia por `/api/v1/clips/{clip_id}/media` via HTTP.
- O player B6.1 recebe URL HTTP(S); o A3 não inventa caminho de filesystem nem transfere mídia pelo Kafka.

## Testes

```bash
python -m unittest discover -s tests -p 'test_a3_clean_homologation.py' -v
python -m unittest discover -s tests -p 'test_a3_zone_delivery_modes.py' -v
python -m unittest discover -s tests -p 'test_a3_request_i1.py' -v
python -m unittest discover -s tests -p 'test_a3_s2_rules_reply_topic.py' -v
python -m unittest discover -s tests -p 'test_*.py' -v
```

Testes de unidade não substituem homologação:

1. Confirmar sessão ativa na Jetson, agendamento do I1 e detecções VER6 reais.
2. Confirmar `source_id`, classe e mensagens I2; confirmar I3 quando for necessária calibração métrica. ZONES PIXELS não exige homografia por si só no S1.
3. Confirmar aplicação de ZONES pelo S1 e saídas com a versão correta.
4. Confirmar que o S2 consome as saídas S1 e publica `ods.s2.entity`/`ods.s2.event` com tipo, identificadores e contexto espacial adequado. `zone_id` é condicional; evento sem zona continua sujeito a REVIEW conforme a matriz A3. A instância e as fontes precisam estar isoladas.
5. Confirmar que A3 recebe evento e registra decisão na projeção SQLite.
6. Confirmar que S3 publica `ods.s3.alert`, atualização da projeção e ações do operador.
7. Confirmar consulta S4 via Kafka e reprodução do MP4 pela API HTTP; vídeo gravado não é evidência de câmera real.

## Fixtures de teste

Os arquivos de demonstração duplicados no runtime foram retirados do projeto completo. Fixtures e simuladores de teste permanecem em `tests/fixtures` e `tests/support`, fora da imagem operacional; os helpers legados de políticas e S3 permanecem disponíveis no código para compatibilidade dos testes, sem chamadas pela interface real. Consulte `REVISAO_INTERFACE.md`. A atualização não instala nem altera os repositórios de S1, S2, S3, S4, B6, P4 ou I1–I9.

## Diagnóstico somente leitura

`python scripts/check_integration.py --seconds 120 --output evidencias_integracao.json` (no host) ou `docker compose run --rm --no-deps --entrypoint python app scripts/check_integration.py --seconds 60` observa mensagens novas, fonte/classe/versão e correlação por event_id; verifica tópicos e `/healthz` do S4. Não publica nem grava offsets. Execute antes da solicitação I1. A ausência de mensagens não prova falha. Leia `REVISAO_INTEGRACAO.md`.

## Revisão: matriz inicial e diagnóstico S1/S2

Na primeira execução, abra a página Matriz de risco: as 25 regras de referência já existentes são exibidas preenchidas. Revise, confirme e salve a política operacional; uma política salva anteriormente é preservada. Não há ativação automática de uma política não aprovada, nem classificação automática de zonas. O preflight informa `Aguardando confirmação` quando a política ainda não foi salva.

O preflight consulta os grupos Kafka `S1-zonas-a3` e `ods-s2-consumer`, conforme os scripts/Compose dos repositórios S1/S2. Se a implantação remota usar outros IDs, as variáveis opcionais `A3_S1_KAFKA_GROUP_ID` e `A3_S2_KAFKA_GROUP_ID` permitem indicar os IDs reais. `Online (Kafka)` comprova membros ativos e atribuição de entrada esperada em grupo estável; `Sem consumidor ativo` não prova VM desligada. Erros de permissão, grupo desconhecido e timeout são `Não confirmado`. A consulta não entra nos grupos operacionais, não publica e não altera offsets. Duas amostras dos offsets finais dos tópicos de saída indicam atividade global, não necessariamente da instância A3 ou do VER6. P4/I1/I2/I3 continuam dependentes de evidência durante a simulação. Não é preciso iniciar o vídeo para consultar S1/S2.

Referências: `ods-26-2/s1/nuvem/subir.sh` e `ods-26-2/s2/docker-compose.yml`, branch main. As consultas administrativas e cenários de erro foram testados offline com mocks; permissões e grupos reais dependem do ambiente compartilhado.
