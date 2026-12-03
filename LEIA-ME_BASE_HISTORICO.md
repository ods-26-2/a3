> **Revisão vigente — S1 HTTP atualizado (02/12/2026):** siga primeiro [GUIA_OPERACIONAL_VER6.md](GUIA_OPERACIONAL_VER6.md). Na VM GCE, em `safety_app`, execute `bash subir.sh`; localmente `bash subir.sh --local`. Não edite o `.env` para a implantação padrão. O texto abaixo é histórico (incluindo instruções de entrega manual e limitações antigas do S1).

> **Atualização 02/12/2026:** consulte `ATUALIZACAO_HTTP_VER6.md` na raiz do pacote para o modo HTTP, vídeo Jetson e limitações atuais. Os procedimentos abaixo descrevem a versão anterior.

> **Atualização 02/12/2026:** consulte `GUIA_OPERACIONAL_VER6.md` na raiz do pacote para os procedimentos e testes vigentes. O conteúdo abaixo é histórico; os controles START/STOP e diagnóstico/logs já estão integrados na interface.

# A3 — pacote completo de homologação VER6

**Revisão atual:** siga primeiro [`PLANO_INTEGRACAO_S1_I1.md`](PLANO_INTEGRACAO_S1_I1.md), que consolida o acordo dos prints, o diagnóstico I1/I2 e a próxima versão ZONES. Nenhum montador é necessário.

**Base:** [main, commit 056e71058e2de0ae94d2e1c6f2ae9453abc6728a](https://github.com/ods-26-2/a3/tree/056e71058e2de0ae94d2e1c6f2ae9453abc6728a). Preserva as mudanças do pacote de integração anterior (ZONES manual/shared, correção RULES, exportação ROUTING, script I1, diagnóstico e .env) e acrescenta a revisão da interface sem dados de demonstração.

## Instalação direta — projeto completo

Este ZIP já contém o projeto integral, montado a partir do arquivo original enviado nesta conversa e do pacote de atualização da interface. Não é necessário Git, clonar o repositório ou executar montador. Extraia em uma pasta nova e vazia, sem reaproveitar bancos anteriores. O `.env` já está em `safety_app/.env`, sem credenciais.

No PowerShell, abra a pasta extraída e execute:

```powershell
cd safety_app
docker compose config
docker compose up -d --build
```

O Docker Desktop deve estar iniciado. Se outra instância do A3 estiver usando a porta 8501 ou o nome `a3_monitoring_app`, encerre-a pelo Compose antigo (`docker compose down`, sem `-v`) antes de iniciar a nova. Acesse http://localhost:8501. Cadastre zonas e uma matriz de risco reais, confirme sua aplicação no S1/S2 e a disponibilidade dos serviços externos. Uma tela inicialmente vazia é esperada.

## Alterações desta revisão

- Dashboard vazio sem ocorrências; tabela/gráfico só exibidos quando há eventos classificados disponíveis.
- Matriz de risco e destinatários S3 sem preenchimento demonstrativo; carregadores operacionais exigem políticas salvas e recusam as versões `demo` conhecidas.
- RULES/ROUTING iniciam vazios, sem regras ou destinos fictícios; dimensões de câmera exigem preenchimento e confirmação no editor ZONES.
- Exclusão de oito caminhos obsoletos, incluindo página simulador, serviços de demonstração, vídeo, JSONs e placeholder de banco.
- Dockerfile com allowlist de código e `.dockerignore` para excluir testes, fixtures, dados locais, `.env` e os caminhos demonstrativos remanescentes de clones antigos.
- Pastas persistentes separadas `data_homologacao` e `db_homologacao`, preservando os dados anteriores. Novo grupo Kafka e `latest` quando não houver offset válido; nenhum offset externo é alterado diretamente.
- O I1 continua sendo solicitado exclusivamente pelo script manual; os flags S3 permanecem em zero. O player B6 e a consulta S4 continuam usando serviços reais.

Veja `REVISAO_INTERFACE.md` para evidências, lista de exclusão, limites e roteiro de validação. `REVISAO_INTEGRACAO.md` registra a análise dos demais componentes da entrega anterior. `VALIDACAO_LOCAL.txt` distingue os testes atuais dos resultados anteriores.

## Por que não há cliente de API do B5?

O [B5 main](https://github.com/ods-26-2/b5/tree/018d0034a19a93a1d27fa991a2f8e93c5e81ff66) empacota modelos, descritores e metadados; também conferi a árvore de `feat/migracao-mod1`. Não encontrei um serviço de registro remoto para ZONES/RULES/ROUTING. O documento `situacao_componentes(1).md`, linhas 78–86, confirma engines prontas na Jetson, não um volume compartilhado para as VMs. O [S1 main](https://github.com/ods-26-2/s1/tree/6e3b4a9459e2abd99cb603b2b96464477c06f6f6), em `s1/__main__.py`, aceita `S1_ZONES_FILE` e `S1_ZONES_VERSION`; `S1_REGISTRY_DIR` é opcional. Em `s1/runtime.py` e `s1/ingestion.py`, o registro só recupera bytes de `registry://` pelo filesystem e valida SHA-256. Não há fallback remoto documentado. Portanto, o modo manual remove a exigência de compartilhamento físico, não a dependência semântica do S1/S2 para gerar eventos válidos. O modo shared continua disponível quando a infraestrutura realmente existir.

## Execução e validação

Leia `safety_app/README_HOMOLOGACAO_SPRINT4.md`. No Windows PowerShell, entre em `safety_app` da cópia completa extraída em uma pasta nova. O `.env` de homologação já está incluído; revise-o. Para iniciar:

```powershell
# Revise o .env antes de subir.
docker compose config
docker compose up -d --build
```

O aplicativo continua exigindo uma matriz de risco salva e zonas reais. O diretório compartilhado deixou de ser obrigatório no modo manual. Confirme o arquivo ZONES realmente usado pelo S1 antes de homologar: enviar o JSON, versão e SHA-256 é uma etapa explícita, não publicação automática. Em caso de registro compartilhado disponível, utilize o override descrito no README e alinhe o histórico de versões.

## I1 — comandos documentados e script manual

Fonte: [I1 develop, HOW_TO_RUN.md](https://github.com/ods-26-2/i1/blob/3b2a9cc932d14e181a6d42cf31448ab1405a39ab/HOW_TO_RUN.md), seção 3, e [orchestrator.py](https://github.com/ods-26-2/i1/blob/3b2a9cc932d14e181a6d42cf31448ab1405a39ab/I1/detector/orchestrator.py). O contrato oficial 6c/B1 de comando ainda não está demonstrado; o script utiliza o protocolo implementado e documentado no I1. Use `squad=VER6` (não apenas `artifact_id=app-epi`, compartilhado com VER3). Chave Kafka `VER6`; tópico `ods.i1.command`. Sem `force`. O perfil VER6 utiliza `app-epi-1.0.0`, classe `pessoa`, vídeo da equipe por padrão e `source_id=VER6` se não for sobrescrito. Em SHM, o identificador pode vir do P4.

No terminal com Python 3.11 e `confluent-kafka` instalado (já consta em `requirements.txt` do A3):

```powershell
# Sem rede: conferir a mensagem
python scripts/request_i1.py hold --dry-run

# Publicar uma solicitação isolada, somente em horário autorizado:
python scripts/request_i1.py start

# Enviar uma renovação da sessão ativa:
python scripts/request_i1.py heartbeat --broker 34.66.235.91:9093

# Alternativa ao start isolado: solicitar e renovar até 120 s; encerra com STOP.
python scripts/request_i1.py hold --duration 120

# Encerrar / remover uma solicitação VER6 pendente:
python scripts/request_i1.py stop --broker 34.66.235.91:9093
```

Escolha `start` isolado OU `hold`, não é necessário executar ambos. O `hold` envia START inicialmente e a cada 20 segundos (TTL 60 segundos). Isso renova a execução ativa ou solicita outra se o vídeo chegou ao EOF. `--renew heartbeat` só renova se ativo; não reabre uma sessão encerrada. `--duration` mede o tempo após a entrega inicial ao broker, não a duração efetiva na GPU. Para manter aberto até Ctrl+C, omita `--duration`. Use somente durante um intervalo acordado com as demais equipes; um único modelo pode ocupar a GPU. STOP é tentado ao sair normalmente, Ctrl+C ou SIGTERM. Em término forçado/rede indisponível, o STOP pode falhar; uma solicitação na fila não tem expiração garantida. Reenvie STOP e confirme com MOD-1/P3. Não há tópico de resposta de controle identificado: ACK do Kafka não é confirmação de início ou término de inferência. Confirme as detecções I1, rastros I2 e logs da Jetson.

Se o vídeo padrão VER6 não estiver instalado, indique `--source` com um caminho/alias real na Jetson fornecido pelo P3 (não um caminho do computador local). Não use `--source video` sem alinhar o P4/SHM e o `source_id` correspondente. O script não seleciona artificialmente uma fonte que não foi confirmada. Não há nenhuma ação automática na interface A3.

## Pendências externas (não resolvidas por este pacote)

- S1: receber versão ZONES, ajustar `source_id`, `classes` (`pessoa` vs `person`), IDs e polígonos; confirmar aplicação. O arquivo `data/zones_a3.json` do S1 é um exemplo com `cam_frontal` e `person`, não a prova do ambiente implantado.
- MOD-1/P3: confirmar vídeo VER6 e coordenar fila FIFO com A4/A5. O relatório da Jetson marca o A3 como não pronto porque ninguém solicitava VER6 e a GPU atendia uma equipe por vez. Esta atualização não muda o orquestrador nem libera GPU ocupada.
- S2: alinhar as regras (classe e zonas), separar instâncias/fontes e executar E2E. Em `components/S2/motor_estado_concorrente.py`, o S2 publica `event_type` e inclui `zone_id` condicionalmente ao contexto. Não inventar zona em A3. O comando RULES pode substituir regras da instância, portanto só enviar se acordado. Nenhum tópico de consumo A3 foi alterado.
- I3: calibração métrica conforme necessidade e fonte confirmada; ZONES PIXELS no S1 não exige homografia por si só.
- S3: obter identificador de operador válido; integração existente e flags de alertas preservadas. Entregar ROUTING exportado ao S3 para carregamento por arquivo na partida; não anunciar registro exclusivamente local.
- S4: endereço configurado segundo resposta da equipe; falta validar acesso e clip real. A API HTTP pública e Kafka sem autenticação requerem proteção antes de dados reais.
- O registro remoto geral do B5 permanece não verificável pelo documento; não foi criado serviço novo nem contrato fictício.

## Testes

A suíte completa de 132 testes passou nesta revisão integral, incluindo nove novos testes de diagnóstico e configuração. Consulte `VALIDACAO_LOCAL.txt`. Nenhuma conexão real foi realizada nesta entrega. Não substitua a homologação do conjunto I1/I2/S1/S2/A3/S3/S4 por testes offline.
