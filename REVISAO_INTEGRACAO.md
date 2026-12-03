> **Revisão vigente — S1 HTTP atualizado (02/12/2026):** siga primeiro [GUIA_OPERACIONAL_VER6.md](GUIA_OPERACIONAL_VER6.md). Na VM GCE, em `safety_app`, execute `bash subir.sh`; localmente `bash subir.sh --local`. Não edite o `.env` para a implantação padrão. O texto abaixo é histórico (incluindo instruções de entrega manual e limitações antigas do S1).

> **Atualização 02/12/2026:** consulte `ATUALIZACAO_HTTP_VER6.md` na raiz do pacote para o modo HTTP, vídeo Jetson e limitações atuais. Os procedimentos abaixo descrevem a versão anterior.

> **Atualização 02/12/2026:** consulte `GUIA_OPERACIONAL_VER6.md` na raiz do pacote para os procedimentos e testes vigentes. O conteúdo abaixo é histórico; os controles START/STOP e diagnóstico/logs já estão integrados na interface.

> Atualização: o plano vigente do S1/I1 está em [PLANO_INTEGRACAO_S1_I1.md](PLANO_INTEGRACAO_S1_I1.md). Os scripts agora leem o .env; o diagnóstico inicial I2 é separado, e a versão ZONES sugerida é zones-a3-3.

# Revisão consolidada — 01/12/2026

Base: A3 main `056e71058e2de0ae94d2e1c6f2ae9453abc6728a`. Esta entrega é a árvore completa do ZIP original, com os arquivos atualizados já aplicados e as exclusões da revisão de interface. Não requer montagem local. Não foram realizados pushes, mudanças nos servidores ou publicações Kafka.

## Pendências e responsáveis

| Componente | Ação restante | Evidência para aceitar |
|---|---|---|
| A1 | Nenhuma dependência direta; não modificar | README A1: inspeção I8, tópico industrial |
| B5 | Confirmar eventual serviço remoto para artefatos não MODEL; não bloquear A3 por isso | API/URI real acessível ou entrega manual |
| I1 | Confirmar vídeo VER6 na Jetson, reservar GPU, solicitar START/STOP | Detecções com fonte real e classe pessoa |
| I2 | Nenhum ajuste de código; não iniciar instância duplicada | Rastros da mesma fonte, sessão e classe |
| S1 | Instalar ZONES real do A3, com fonte/classe corretas, versão e SHA-256 | Saídas S1 com zonas e versão correspondentes |
| S2 | Acordar regras completas e instância autorizada; comando pode substituir regras de outras equipes | Reply OK com correlation_id e eventos reais com event_type, zone_id quando aplicável e source_ids |
| S3 | Confirmar operador autorizado e ROUTING completo; configurar arquivo na partida com VER-3 | Alerta correlacionado, ação autorizada e histórico; evitar duplicidade |
| S4 | Confirmar URL e captura sincronizada do vídeo VER6; saúde HTTP não prova evidência | Consulta Kafka por event_id e MP4 real recuperável |
| A3 | Salvar zonas e matriz de risco; verificar isolamento de eventos entre aplicações | Decisão com a zona correta e clipe/alerta correlacionados |

**Atenção:** o A3 main não filtra os eventos S2/S3 por `A3_SOURCE_ID`; essa variável apenas configura o editor de zonas. Não foi adicionado filtro arbitrário, porque eventos S3 podem não possuir fonte e precisam ser correlacionados por event_id; eventos S2 sem zona/fonte precisam ter uma política de tratamento acordada. Não use o fluxo compartilhado como produção isolada até confirmar escopo, regras e histórico. Não invente `zone_id` quando faltar no S2. Os exemplos de polígonos, regras e rotas não representam a instalação real. O operador S3 ficou vazio de propósito. Os dois flags S3 continuam em zero.

## O que mudou nesta revisão

Além das correções B5/S1/I1/S2 da entrega anterior: `.env` já preenchido com valores não secretos conhecidos; exportação local versionada e SHA-256 de ROUTING sem publicar anúncio; confirmação explícita na tela antes do comando de substituição RULES; diagnóstico de leitura do Kafka e saúde HTTP S4; testes dessas funções. O modo de registro compartilhado foi preservado. Nenhum componente externo foi modificado. O S3 carrega ROUTING de arquivo na partida, portanto encaminhar o JSON ao responsável não significa que a configuração foi aplicada. O ROUTING atual seleciona tipo/status de evento, não necessariamente zona ou fonte: não instalar a rota de exemplo sem validar impacto em outras aplicações. A matriz contextual A3 e o ROUTING S3 têm papéis distintos.

## Uso no Windows

Extraia o ZIP completo em uma pasta nova. Não sobrescreva configurações reais, bancos ou trabalho não commitado. Não faça commit do `.env`. Entre em `safety_app`, revise o `.env`, execute `docker compose config` e `docker compose up -d --build`. Cadastre as zonas e a matriz reais na interface.

Diagnóstico sem iniciar a interface nem publicar nada (de `safety_app`, após construir a imagem):

```powershell
docker compose build app
docker compose run --rm --no-deps --entrypoint python app scripts/check_integration.py --seconds 60
```

Comece a observação antes de solicitar I1, num segundo terminal autorizado. O diagnóstico usa offset final de cada partição, grupo exclusivo, sem commit e sem criação de tópicos. Contagens por fonte, classes e versões; S3/S4 são correlacionados somente com eventos S2 vistos nessa janela. Ausência de mensagens não prova falha (por exemplo: não ocorreu uma transição); presença de tópicos não prova serviço operacional. Não imprime payloads completos. Não realiza consulta de clipe nem publica comandos. O script I1 continua exclusivamente manual; consulte LEIA-ME. Se o código roda fora do Compose, passe `--broker`, `--source-id` e `--s4-url` explicitamente (o Python não lê automaticamente `.env`).

## Fontes conferidas

- [A1 main 5e0f07e](https://github.com/ods-26-2/a1/tree/5e0f07e2726a985aa5b4ca7869213cc286934193), README.
- [A3 main 056e710](https://github.com/ods-26-2/a3/tree/056e71058e2de0ae94d2e1c6f2ae9453abc6728a), README de homologação, kafka_engine, S3 alerts, decision_matrix.
- [B5 main 018d003](https://github.com/ods-26-2/b5/tree/018d0034a19a93a1d27fa991a2f8e93c5e81ff66), README e artefatos MODEL; README marca ONNX EPI pendente no B5, mas relatório de 28/11 registra engines prontas na Jetson e pacotes usados em I1 develop.
- [I1 develop 3b2a9cc](https://github.com/ods-26-2/i1/tree/3b2a9cc932d14e181a6d42cf31448ab1405a39ab), HOW_TO_RUN, orquestrador.
- [I2 main 5f4957c](https://github.com/ods-26-2/i2/tree/5f4957cd6b101d7eff991bd1503e804a614ee39d), contrato e entrada.
- [S1 main 6e3b4a9](https://github.com/ods-26-2/s1/tree/6e3b4a9459e2abd99cb603b2b96464477c06f6f6), README, compose, data/zones_a3.json.
- [S2 main 6722682](https://github.com/ods-26-2/s2/tree/67226826effd63e062de6b293b6eb9d9d9460856), config, motor_estado_concorrente.py linhas 1060–1155 e 2630–2690.
- [S3 main 246774e](https://github.com/ods-26-2/s3/tree/246774ec988e51365cb1b350e67b0c8651b40593), README, compose servidor, exemplos ROUTING e permissões.
- [S4 master 298e3de](https://github.com/ods-26-2/s4/tree/298e3de2c9f9899a23507a3152a4b49de0f4af87), README e .env.example.
- Relatório fornecido `situacao_componentes(1).md` de 28/11/2026; respostas de equipes em `preenchimento de .env.txt` (endereço S4, fonte de teste, broker sem autenticação, ZONES provisório).
