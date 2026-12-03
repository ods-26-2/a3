# A3 — instalação, simulação VER6 e diagnóstico

Versão consolidada de 02/12/2026. Este guia prevalece sobre os procedimentos históricos do pacote. Alterações apenas em A3; nenhum repositório remoto foi editado.

## 1. Preparar e iniciar o A3

O pacote já contém `.env` preenchido com o broker e S4 conhecidos e o modo HTTP. Não é preciso editar código nem `.env` para a implantação padrão em VM Google Compute Engine (GCE). Preserve os volumes reais `data_homologacao/`, `db_homologacao/` e `videos/` se substituir uma instalação existente. Não use `docker compose down -v` para trocar versões. O arquivo MP4 real não integra o ZIP: mantenha a cópia exata `safety_app/videos/VER6.mp4`. O editor usa seu primeiro quadro e sugere a resolução; confirme a resolução, enquadramento, fonte e classe reais de I1/I2.

### Nuvem (VM GCE, Linux com Docker Compose e Python 3)

```bash
cd safety_app
bash subir.sh
```

O script consulta apenas os metadados de IP privado da VM (interface 0, cabeçalho `Metadata-Flavor: Google`, sem proxy ou redirecionamento), valida o endereço, configura URL/bind do registro para aquela interface e inicia os dois containers. Espera pelos healthchecks e testa `/healthz` pela URL anunciada a partir do A3. Imprime a URL da interface 8501 e o prefixo `/zones/` que o S1 deverá autorizar. Não altera o `.env`, o firewall, o Git, nem envia comandos I1 ou anúncios Kafka na inicialização. Para atualizar ou recriar os containers na nuvem, use novamente `bash subir.sh`; `docker compose restart` conserva a configuração do container existente. O Compose direto, sem o script, usa os padrões locais. Caso não consiga detectar o IP GCE, o script interrompe com diagnóstico; em outra VM com rede privada autorizada, a alternativa é `bash subir.sh --ip IP_PRIVADO_DA_VM`.

**Dependências externas:** a rede/VPC precisa permitir ao S1 acesso TCP 8502 no IP privado descoberto e o operador precisa alcançar a porta 8501. Autorize somente origens necessárias (firewall da infraestrutura). O registro nativo não possui TLS nem autenticação. Não exponha publicamente a porta 8502. O serviço não modifica permissões da nuvem. O responsável pelo S1 precisa implantar a imagem atualizada, manter o ZONES inicial real e configurar uma vez o valor `S1_REGISTRY_URL` impresso no terminal, com a barra final `/zones/`, na instância `zones-a3`. Nenhuma configuração do S1 pode ser alterada pelo A3. Recomenda-se IP privado estável; se mudar, a autorização do S1 deve acompanhar e será necessário publicar uma nova versão com a nova URI. O teste executado pelo A3 não comprova acesso a partir do S1.

### Teste local

```bash
cd safety_app
bash subir.sh --local
# Alternativa local: docker compose up --build -d
```

Acesse `http://localhost:8501`. A porta 8502 fica vinculada ao loopback e o editor registra JSONs para teste, mas não envia anúncios HTTP locais ao broker compartilhado. Ambos os modos mantêm o broker e S4 já preenchidos; outros comandos e consultas existentes ainda são operacionais e devem ser usados somente com autorização. O diretório de vídeos e os logs continuam montados como antes.

## 2. Cadastrar e publicar zonas

1. Confirme os polígonos reais no editor B6.2; confirme a fonte, classe, resolução e histerese. Configure a matriz de decisão e as regras necessárias no A3/S2 (não são geradas automaticamente pelo ZONES).
2. Na VM, clique **Publicar ZONES para S1**. Não há mais checkbox de confirmação de suporte HTTP, nem campos para configurar URL, broker, tópico ou artifact_id no modo HTTP. O A3 gera a versão, grava os bytes e o descritor imutáveis em `data_homologacao/zones_registry/`, confere o limite de 1.000.000 bytes, o download direto pela URI (sem proxy/redirecionamento, timeout de 5 s) e o SHA-256. Só então envia `ods.artifact.published` com `kind=ZONES`, `owner=A3`, `artifact_id=zones-a3`, versão e hash. O arquivo é servido em `/zones/zones-a3-N.json`. Em teste local, use **Registrar ZONES localmente**.
3. A numeração começa no mínimo acordado `zones-a3-3` e avança acima da maior versão armazenada, inclusive exportações manuais locais e arquivos órfãos. As gravações são atômicas, serializadas com lock de arquivo e não sobrescrevem JSONs/descritores. Preserve o volume entre implantações. O A3 não tem API para consultar a versão atual do S1 antes de publicar; o mínimo 3 segue o acordo informado anteriormente. Se outra publicação externa tiver ultrapassado esse mínimo, alinhe o valor inicial antes de usar uma instalação sem histórico.
4. Consulte o **Histórico persistido de versões**. Uma falha HTTP ou Kafka não apaga o arquivo; selecione a versão e clique **Reenviar anúncio via Kafka** após normalizar o serviço. Reenvio conserva bytes, versão, URI, SHA-256 e valid_from; gera novo message_id. Não há republicação automática em startup. Se um arquivo tiver sido criado localmente com URI localhost ou outra VM, não se pode reenviar seu descritor para a nova VM; publique uma nova versão. Registros de status indicam registro, tentativa pendente, falha ou ACK Kafka (não aplicação remota).
5. Confirme a versão no S1 antes de iniciar a próxima sessão VER6. A main atualizada em `s1/ingestion.py` aceita HTTP(S) somente dentro de `S1_REGISTRY_URL`, não segue redirects, limita a 1 MB, verifica SHA-256 e tenta duas vezes. `s1/runtime.py` agenda a atualização para a próxima sessão ou imediatamente antes do primeiro quadro. `S1_STATE_DIR`, quando configurado pelo S1, persiste a última versão aceita. A3 não modifica essa configuração. Não há sincronização automática entre max_occupancy do ZONES e thresholds RULES do S2.

## 3. Diagnóstico operacional

Clique em **Diagnóstico operacional → Executar diagnóstico**. A3 consulta metadados Kafka, valida suas configurações, matriz, vídeo e arquivos B6, confere `/healthz` do próprio registro e, na nuvem, a URL anunciada; se houver ZONES registrado, verifica o download e SHA-256. A verificação é feita pelo A3, não pelo S1. Verifica S4 `GET /healthz` e `GET /api/v1/buffer/stats`; S3 `ods.s3.alerts.query/.reply` (limit=1) e S5 `ods.s5.metrics.query/.reply` (EVENT/ZONE_ENTER, última hora fechada). As consultas Kafka só são feitas se os tópicos de pedido e resposta estiverem visíveis. Uma resposta correlacionada é evidência de comunicação mesmo se o serviço reportar erro de negócio; o status aparece na interface. Nenhuma dessas verificações inicia o I1.

Tópicos são apenas metadados, não comprovação de serviço. P4, I1, I2, I3, S1 e S2 ficam não confirmados antes da observação de eventos. Ausência de evidência não bloqueia os botões; confirme os pré-requisitos reais antes de iniciar. Falta de política/zona válida bloqueia o consumidor operacional original do A3, não o controle do I1. A3 não verifica arquivos da Jetson nem logs privados de componentes externos. Não há novos tópicos nem contratos.

## 4. Iniciar e parar simulação

Na mesma página marque a autorização operacional, escolha TTL (60 s sugerido) e limite de duração da solicitação (30 min sugeridos) e clique **Iniciar simulação**. A3 inicia o observador passivo, e envia `{"action":"START","squad":"VER6","ttl_seconds":60}` para `ods.i1.command`. I1 resolve o arquivo/modelo e gerencia FIFO; A3 nunca envia force nem especifica caminho arbitrário. O A3 renova por HEARTBEAT a cada TTL/3, sem repetir START após EOF. HEARTBEAT não garante que a equipe esteja ativa ou na fila. A interface não afirma que o comando foi executado apenas pelo ACK Kafka. A3 envia STOP ao clicar Parar, na expiração do limite de duração ou na falha de renovação (melhor esforço). A solicitação é compartilhada pelos usuários do mesmo processo A3, inclusive se navegar para outra página ou fechar a aba. Para encerrar, clique **Parar simulação** antes de fechar; se o processo/container morrer, a renovação cessa e o TTL limita sessão ativa, mas uma solicitação ainda na fila pode permanecer. Se STOP falhar, reenvie quando a conexão voltar e confirme com os responsáveis. Não use simultaneamente o script hold para VER6.

O consumidor diagnóstico tem grupo próprio sem commit e começa em latest. Observa somente tópicos visíveis e mensagens novas correlacionadas à fonte VER6 (ou fonte explicitamente configurada), sessão ou event_id. A tabela mostra contagem, idade, fonte, sessão e versão; há detalhes JSON de metadados e campos selecionados, sem dump de payload integral. Atualiza a cada 3 s enquanto a página estiver aberta. A evidência é observacional, não prova da causalidade do START nem do funcionamento interno do produtor. Eventos condicionais (alertas, transições, clipes) podem não acontecer. A observação encerra com STOP ou limite de solicitação. A filtragem é do observador diagnóstico; não foi alterada a política preexistente do consumidor de negócio do A3.

## 5. Logs de execução

A página **Logs de execução** acompanha arquivos `safety_app/logs/a3.log` e `registry.log` com rotação (até 2 MB + 3 backups por processo). Exibe UTC, nível, componente, operação e detalhe. Há atualização automática, filtros, pesquisa, detalhes e download dos últimos registros filtrados. Limpar visualização não apaga logs. Os logs registram operações e erros observáveis no A3, inclusive publicação de ZONES, requisições HTTP, comandos I1, RPC Kafka correlacionadas, erros do consumidor e da matriz. A3 não tem acesso a stack traces internos de outros serviços. Credenciais conhecidas e padrões de segredo são mascarados; mantenha logs em ambiente autorizado e revise antes de compartilhar. Para investigar início/falha do Docker, use `docker compose logs --tail=100 app registry` localmente.

## 6. Validação

`python -m unittest discover -s tests -v` executa a suíte offline em safety_app. 156 testes passaram no ambiente de preparação. Inclui requisições HTTP reais em loopback, verificação SHA-256, comandos I1 simulados, correlação VER6, healthz e proteção de credenciais conhecidas. Não houve publicação no Kafka real nem execução na Jetson. Docker e interface no navegador não foram executados neste ambiente; valide-os no ambiente de homologação. As cópias vendorizadas de B6 foram preservadas. Nenhum código externo foi alterado.

## Referências do projeto

- I1 develop: https://github.com/ods-26-2/i1/blob/develop/HOW_TO_RUN.md ; https://github.com/ods-26-2/i1/blob/develop/I1/detector/orchestrator.py
- P4: https://github.com/ods-26-2/p4/blob/main/docs/integracao-consumidores.md
- S1: https://github.com/ods-26-2/s1/blob/main/s1/ingestion.py ; https://github.com/ods-26-2/s1/blob/main/s1/__main__.py ; https://github.com/ods-26-2/s1/blob/main/s1/runtime.py
- S3: https://github.com/ods-26-2/s3/blob/main/docs/KIT_APLICACOES_KAFKA_LOCAL.md
- S4: https://github.com/ods-26-2/s4/blob/master/src/presentation/http/clip_descriptor_http_server.cpp
- S5: https://github.com/ods-26-2/s5/blob/main/README.md ; https://github.com/ods-26-2/s5/blob/main/contracts/examples/ods.s5.metrics.query/valid-eventos-por-tipo.json
- Arquitetura ODS 6c, especificação de interfaces 1.0, atividades v6 e Guia Kafka B2 (materiais disponibilizados anteriormente).
