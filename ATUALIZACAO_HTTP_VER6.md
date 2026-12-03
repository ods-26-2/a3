# Atualização A3 — integração HTTP com S1 atualizado (02/12/2026)

**Guia vigente:** [GUIA_OPERACIONAL_VER6.md](GUIA_OPERACIONAL_VER6.md). Este pacote substitui a revisão que bloqueava anúncios HTTP até a atualização do S1. Documentos mais antigos são históricos.

## Implantação

Na VM GCE: `cd safety_app && bash subir.sh`. Para teste local: `cd safety_app && bash subir.sh --local`. Nenhuma edição manual do `.env` é necessária na configuração conhecida. A VM deve ter Docker Compose, Python 3, rede e firewall autorizados; preserve volumes e copie o VER6.mp4 real para `videos/`. O script imprime o prefixo que o responsável pelo S1 precisa autorizar uma única vez. Não altera a VM do S1 ou permissões da nuvem.

## Alterações do A3

- `subir.sh` e `scripts/cloud_registry.py`: descoberta do IP interno GCE, bind da interface, inicialização e healthchecks; falha explícita se a descoberta não funcionar.
- `services/registry_contract.py`: limites HTTP do S1, validação de URL, GET sem redirects/proxy, SHA-256 e bloqueio de URI local.
- `services/s1_integration.py`: validação de conteúdo, limite de tamanho, versão crescente, gravação atômica com lock, descritor imutável, verificação HTTP prévia ao anúncio, estado de entrega persistido e reenvio idempotente por versão/hash.
- `services/artifact_http.py`: serve exclusivamente arquivos ZONES com descritor íntegro e tamanho/hash válidos; não expõe sidecars nem dados de outros serviços.
- `pages/zone_editor.py`: retirada da advertência e checkbox obsoletos; URL/broker/tópico/id vêm da configuração; publicação explícita com um botão na nuvem, registro sem anúncio no modo local, histórico e reenvio.
- `services/diagnostics.py`: verifica endpoint anunciado além do registro interno.
- Compose: healthchecks, ordem de inicialização, modo HTTP padrão e valores de homologação preservados.

O S1 atualizado aceita HTTP(S) dentro do prefixo autorizado, com limite de 1.000.000 bytes, timeout de 5 s, duas tentativas, sem redirecionamentos. Aplica nova versão na próxima sessão ou antes do primeiro quadro; ACK Kafka não confirma recebimento/aplicação pelo S1. A3 preserva os modos manual/shared alternativos, a simulação VER6, logs, B6 e integração com S2/S3/S4. Não há anúncio automático na inicialização nem mudança em componentes externos.

## Evidências e limites

156 testes unittest aprovados, incluindo HTTP real local, Kafka simulado, validações e script de implantação com Docker/metadados simulados. Compilação Python, sintaxe Bash e leitura YAML aprovadas. Docker Engine, navegador, VM, Kafka real, S1 em execução e Jetson não foram executados nesta preparação. Consulte `TESTES_OFFLINE.log` e `VALIDACAO_LOCAL.txt`. Não se trata de homologação ponta a ponta.

## Referências verificadas (Git somente leitura)

- https://github.com/ods-26-2/s1/blob/main/s1/ingestion.py (blob `80f5f43c251e6302fa35986a0129be48e3dc793b`)
- https://github.com/ods-26-2/s1/blob/main/s1/runtime.py (blob `e5c0a0df8469fb10184cd9183eea4a7f2be609be`)
- https://github.com/ods-26-2/s1/blob/main/nuvem/subir.sh (blob `609e4abc31dd529ba93926d2621ba93ae7d8e4e4`)
- https://github.com/ods-26-2/s1/blob/main/README.md
- https://docs.cloud.google.com/compute/docs/metadata/predefined-metadata-keys
- https://docs.cloud.google.com/compute/docs/metadata/querying-metadata
