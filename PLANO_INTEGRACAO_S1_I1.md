> **Revisão vigente — S1 HTTP atualizado (02/12/2026):** siga primeiro [GUIA_OPERACIONAL_VER6.md](GUIA_OPERACIONAL_VER6.md). Na VM GCE, em `safety_app`, execute `bash subir.sh`; localmente `bash subir.sh --local`. Não edite o `.env` para a implantação padrão. O texto abaixo é histórico (incluindo instruções de entrega manual e limitações antigas do S1).

> **Atualização 02/12/2026:** consulte `ATUALIZACAO_HTTP_VER6.md` na raiz do pacote para o modo HTTP, vídeo Jetson e limitações atuais. Os procedimentos abaixo descrevem a versão anterior.

> **Atualização 02/12/2026:** consulte `GUIA_OPERACIONAL_VER6.md` na raiz do pacote para os procedimentos e testes vigentes. O conteúdo abaixo é histórico; os controles START/STOP e diagnóstico/logs já estão integrados na interface.

# Plano de integração VER6 — I1, I2, S1, S2 e A3

**Revisão de 01/12/2026.** Este projeto completo parte do ZIP enviado pelo usuário `A3_projeto_completo_homologacao(1).zip`. Os três prints fornecidos pela equipe S1 indicam que o formato ZONES já é aceito e que a próxima versão acordada é `zones-a3-3`. O relato de teste do S1 é da equipe, não uma execução deste pacote. O áudio enviado foi aberto (53 s), mas não houve transcrição inteligível/confiável neste ambiente; os comandos I1 abaixo foram verificados no código e no guia de execução da branch `develop` (`3b2a9cc932d14e181a6d42cf31448ab1405a39ab`), sem atribuir falas não verificadas ao autor do áudio.

## 1. Preparação e solicitação manual do I1

Extraia este ZIP completo em pasta nova. Se já houver A3 instalado na VM, preserve e faça backup das configurações e bancos reais antes de atualizar; não suba uma segunda instância nem substitua dados reais por uma pasta vazia. Revise `safety_app/.env` e mantenha os dois flags S3 em 0.

No PowerShell, entre em `safety_app`. Para os três scripts manuais no host, basta ter Python e `confluent-kafka`:

```powershell
python -m pip install "confluent-kafka>=2.3,<3"
python scripts/request_i1.py start --dry-run
```

O `--dry-run` imprime a mensagem, sem conexão ao Kafka. Os scripts agora carregam o `.env` de `safety_app` automaticamente, independentemente do diretório de execução. Variáveis de ambiente explícitas prevalecem sobre esse arquivo; `--broker` prevalece sobre ambas. O leitor de `.env` aceita valores simples `CHAVE=valor`, aspas externas e comentários em linhas próprias; não executa comandos nem expande variáveis. A configuração Docker continua usando o Compose.

**Terminal 1: diagnóstico inicial I1/I2 (sem publicação)**

```powershell
python scripts/diagnostico_i2.py --seconds 120 --output diagnostico_ver6.json
```

Espere a linha `PRONTO`. Na primeira descoberta não passe filtro de fonte, pois ela pode não ser `VER6`. Use uma janela acordada com as equipes e compare os resultados com a sessão observada na Jetson.

**Terminal 2: solicitação, somente em horário autorizado**

```powershell
python scripts/request_i1.py start
```

Mensagem JSON enviada ao tópico `ods.i1.command`, chave Kafka `VER6`:

```json
{"action":"START","squad":"VER6","ttl_seconds":60}
```

O I1 resolve o perfil A3, modelo `app-epi-1.0.0`, filtro `pessoa` e fonte padrão da equipe. O script não envia `force` e não força `source_id` a partir da configuração A3, para permitir a descoberta real da fonte. Um caminho `--source` só deve ser fornecido se o MOD-1/P3 confirmar o caminho ou alias acessível na Jetson; não é um caminho do Windows. Em SHM o `source_id` vem do P4. O código do I1 aceita `source_id` explícito para arquivo, caso haja acordo; não o altere apenas para fazer o diagnóstico bater com a configuração do A3.

O `START` simples é suficiente para solicitar uma execução. Para fonte contínua, é possível renovar manualmente com `python scripts/request_i1.py heartbeat`. Se o vídeo acabar, HEARTBEAT sozinho não reinicia o processamento. Se as equipes autorizarem uma janela de testes com reinícios do vídeo, use `hold` **em vez de** START isolado:

```powershell
python scripts/request_i1.py hold --duration 120
```

O modo `hold` envia START e renova START a cada 20 s, TTL 60 s, podendo reiniciar após EOF; `--renew heartbeat` só renova execução ativa. A duração conta desde o ACK do broker, não desde a obtenção da GPU. Ao encerrar normalmente ou por Ctrl+C tenta enviar STOP. Em caso de falha, ou para encerrar START isolado, execute:

```powershell
python scripts/request_i1.py stop
```

Confirme com MOD-1 que a fila foi liberada, inclusive se o processo tiver sido interrompido à força. A entrega Kafka não é ACK de execução; o I1 pode ficar enfileirado. Não há comando do I2, ele consome as detecções automaticamente. Não use `force=true`.

Referências: [HOW_TO_RUN.md, seção 3](https://github.com/ods-26-2/i1/blob/3b2a9cc932d14e181a6d42cf31448ab1405a39ab/HOW_TO_RUN.md#L98-L142), [parser e orquestrador](https://github.com/ods-26-2/i1/blob/3b2a9cc932d14e181a6d42cf31448ab1405a39ab/I1/detector/orchestrator.py#L146-L239), [fila](https://github.com/ods-26-2/i1/blob/3b2a9cc932d14e181a6d42cf31448ab1405a39ab/I1/detector/orchestrator.py#L496-L549).

## 2. Câmera, classe e dimensões observadas

O relatório `diagnostico_ver6.json` separa as fontes e sessões, mostra as classes I1/I2, quantidade de mensagens e máximo `point_px`. A saída do I2 **não contém a largura/altura da imagem** ([contrato I2](https://github.com/ods-26-2/i2/blob/5f4957cd6b101d7eff991bd1503e804a614ee39d/I2/rastreio/contrato.py)); ela mantém `source_id`, `session_id` e `frame_index` do I1. Por isso o diagnóstico também lê `image_width` e `image_height` de `ods.i1.detections` e compara os mesmos quadros. A chave de correlação é `(source_id, session_id, frame_index)`. Se a dimensão for única e consistente na sessão amostrada, apresenta `resolucao_metadados_correlacionados`. Sem correspondência, com conflito de dimensões ou sem dados I1, esse campo fica nulo. `max_point_px` não é dimensão de quadro. Se a classe I2 estiver vazia, nenhum rastro com classe foi observado. Confirme o resultado com INV-1/MOD-1; não escolha o resultado de outra equipe só porque o modelo é `app-epi`.

Se a câmera do VER6 for diferente do esperado, ajuste `A3_SOURCE_ID` no `.env` e recrie a instância A3 com `docker compose up -d --build` (preservando os volumes reais). O `source_id` também pode ser preenchido manualmente no editor. O `.env` configura a sugestão do editor, não filtra toda a ingestão A3. Não modifique o S1 antigo antecipadamente: o novo JSON deverá conter a fonte confirmada.

## 3. Gerar ZONES e política de risco

No A3, cadastre os polígonos reais e confirme o editor B6.2. A largura/altura permanecem vazias até o operador inserir as dimensões observadas e confirmadas. Classe inicial `pessoa`, histerese de entrada 500 ms e saída 1500 ms; valide limites do cenário. Use `zones-a3-3`, agora sugerida por `A3_ZONES_NEXT_VERSION` (confirme se continua disponível). Baixe o JSON e o arquivo `.sha256`; o editor também exibe a fonte e os `zone_id` exportados. A exportação manual não publica anúncio Kafka nem aplica o arquivo no S1. Salve a matriz de risco real com os mesmos IDs; não crie zonas ou regras de exemplo para parecer operacional.

## 4. Entrega ao S1 na VM (responsável pelo S1)

Entregue `zones-a3-3.json` e seu SHA-256 ao responsável. Preserve os bytes originais (evite editar, reformatar ou converter quebras de linha). Na VM dele, após receber o arquivo, a validação pode ser feita com:

```bash
sha256sum -c zones-a3-3.json.sha256
```

O procedimento informado nos prints é instalar o arquivo como `~/zonas/zones_a3.json`, conferir `sha256sum ~/zonas/zones_a3.json`, ajustar a entrada A3 em `apps-s1.txt` e executar `bash ~/subir-s1.sh a3 zones-a3-3`. A equipe S1 deve confirmar o script/caminhos e a configuração implantada; não foi possível inspecionar a VM nem o conteúdo do script. Não execute esses comandos em uma VM que não seja a instância correta. Verifique `S1_ZONES_FILE`, `S1_ZONES_VERSION`, `S1_ZONES_ARTIFACT_ID=zones-a3`, SHA-256 se configurado, e que as mensagens `ods.s1.*` tragam a nova versão e a fonte correta. A configuração local do A3 não comprova essa aplicação remota.

## 5. Regras do S2

Entregue ao responsável S2 os IDs exatos exportados, fonte, classe e condições reais. Registre o conjunto RULES validado e envie apenas se o responsável confirmar que o conjunto é completo para a instância autorizada, pois o comando pode substituir as regras ativas. O tópico de resposta correto é `ods.s2.rules.reply`. Não há dados suficientes nos anexos para criar polígonos, regras ou políticas reais. A3 consome `ods.s2.entity`, `ods.s2.event` e `ods.s3.alert`, não `ods.s1.*` diretamente. A matriz de risco permanece no A3.

## 6. Homologação ponta a ponta

Depois de configurar o A3, instalar ZONES no S1 e confirmar RULES no S2, inicie o consumidor A3 e confirme que está operacional. Em outro terminal, observe o fluxo antes de solicitar I1:

```powershell
python scripts/check_integration.py --seconds 120 --output evidencias_integracao.json
```

A fonte esperada e a próxima versão ZONES são lidas do `.env`; podem ser sobrescritas com `--source-id` e `--zones-version`. Espere `PRONTO`, solicite START/hold no terminal separado, provoque somente o evento de teste autorizado e encerre com STOP. O relatório agora inclui fontes, classes, versões, amostra de IDs de sessão/evento/zona, contagem da versão ZONES esperada e correlação S3/S4 por event_id observado no S2. O diagnóstico é passivo; não cria tópicos, não publica, não confirma offsets e não usa o grupo de consumo do A3. Não é prova isolada de causalidade nem de persistência no A3. Registre os seguintes resultados:

| Etapa | Evidência a confirmar |
|---|---|
| I1 | Detecções da fonte acordada, sessão e metadados de resolução reais |
| I2 | Rastros na mesma fonte/sessão, classes confirmadas e quadros correlacionados |
| S1 | `source_id`, `artifact_version=zones-a3-3` (ou versão efetivamente acordada), transição/ocupação e zone_id corretos |
| S2 | `ods.s2.event` com `event_id`, `zone_id`, tipo e fase esperados |
| A3 | Captura da interface/auditoria mostrando o mesmo `event_id` e a decisão da matriz real |
| S3 | `ods.s3.alert` relacionado ao mesmo `event_id`, quando ROUTING autorizar; nenhuma segunda geração A3 |
| S4 | Descritor/clipe do mesmo `event_id` quando disponível e reprodução HTTP |

A ausência de mensagem em uma janela não prova falha: confirme fila, duração da sessão, tipo de evento, regras e versão. Os relatórios podem conter identificadores internos; não publique fora das equipes autorizadas. Nenhum comando ou evento foi publicado durante a produção do pacote.
