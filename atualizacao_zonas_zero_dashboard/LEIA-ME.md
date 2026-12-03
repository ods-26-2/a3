# A3 VER6 — regras automáticas, capacidade zero e latência do Dashboard

Atualização incremental sobre `A3_VER6_matriz_diagnostico_S1_S2.zip` ou `a3_ver6_latencia_regras.zip`. Não é uma cópia integral da aplicação. Não modifica o GitHub. Preserva `.env`, vídeo, B6, Compose, registry HTTP, I1, dados, SQLite e demais arquivos locais. Instale somente em `~/a3-ver6-novo/A3_homologacao/safety_app`.

## Implantação na VM

1. Se houver uma execução do I1 ativa, encerre-a pelo procedimento autorizado. Não execute durante a demonstração.
2. Envie `a3_ver6_zonas_zero_dashboard.zip` à VM, descompacte em uma pasta nova e entre na pasta da aplicação.

```bash
mkdir -p ~/a3_ver6_zonas_zero_dashboard
unzip -o ~/a3_ver6_zonas_zero_dashboard.zip -d ~/a3_ver6_zonas_zero_dashboard
cd ~/a3-ver6-novo/A3_homologacao/safety_app
pwd
ls -lh videos/VER6.mp4
bash ~/a3_ver6_zonas_zero_dashboard/atualizar.sh --check "$PWD"
bash ~/a3_ver6_zonas_zero_dashboard/atualizar.sh "$PWD"
```

Se houver divergências no `--check`, pare. O instalador não modifica arquivos incompatíveis e não usa Git. Anote o caminho do backup emitido.

```bash
docker build -t a3-ver6-zonas-zero-validacao .
docker run --rm --network none \
  --mount type=bind,source="$PWD/tests",target=/app/tests,readonly \
  -e A3_LOG_DIR=/tmp/a3-test-logs \
  a3-ver6-zonas-zero-validacao \
  python -m unittest discover -s tests -p 'test_a3_zone_automation_and_dashboard.py' -v
```

Execute também `test_a3_registration_latency.py` se desejar. A imagem ignora os testes na construção, daí o bind mount. Os testes usam SQLite temporário e não enviam Kafka. Se os testes passarem:

```bash
bash subir.sh
docker compose ps
docker compose logs --tail=80 app
docker inspect a3_monitoring_app --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}'
```

O diretório retornado deve ser `~/a3-ver6-novo/A3_homologacao/safety_app` (caminho absoluto). Não utilize `docker compose down -v`. A configuração de rede HTTP continua sendo responsabilidade de `subir.sh`. Se houver containers de outro projeto ou conflito de porta, interrompa e verifique os labels Compose; não remova volumes.

## Fluxo operacional

1. Editor de zonas: desenhe, feche os polígonos e confirme no A3. A seção Condições de monitoramento por zona aparece abaixo da geometria. Para cada zona escolha risco, capacidade e permanência. Campo capacidade em branco = sem limite; 0 = ninguém pode entrar. PROHIBITED sempre implica zero. Classe de pessoa padrão: `pessoa`; confirme I2.
2. Clique em **Salvar condições e preencher RULES automaticamente**. As condições são persistidas com os IDs das zonas. As regras geradas são derivadas das condições salvas, não do nome textual. O A3 mantém apenas configurações aprovadas pelo operador; a classificação sugerida usa matriz anterior ou tipo B6 e deve ser revisada.
3. Publique ZONES para S1 pelo fluxo HTTP já existente. Confirme aplicação no S1. S1 main rejeita `max_occupancy=0`; para zona zero omitimos esse campo no JSON de S1 e filtramos pela classe de pessoa. Para limite positivo enviamos `max_occupancy` da respectiva zona. Zero é aplicado via ZONE_ENTER no S2 e classificação A3; não é um bloqueio físico.
4. RULES / ROUTING: a tabela e o JSON são preenchidos automaticamente. SAFE sem limite e sem permanência não gera regra; ATTENTION gera ZONE_ENTER; zero gera ZONE_ENTER; limite positivo gera OCCUPANCY_ABOVE; permanência positiva gera DWELL_EXCEEDED. Não geramos OCCUPANCY_ABOVE=0 simultaneamente com ZONE_ENTER para evitar incidentes duplicados e porque o S2 não avalia o primeiro valor de ocupação. A regra avançada permite threshold=0 se for necessária em outro contexto. Revisar os avisos de regras manuais, especialmente as referentes a zonas removidas. Regras automáticas antigas são reconciliadas; o rascunho legado gerado de OCCUPANCY_BELOW=1 na zona agora zero é removido da proposta, com aviso. As regras manuais não relacionadas são preservadas e equivalentes reutilizadas; outras sobreposições são sinalizadas. Não enviar conjunto vazio nem substituir RULES de outras equipes sem autorização.
5. Clique em **Salvar e registrar versão RULES**. A versão registrada é preenchida automaticamente. Confirme a autorização do conjunto completo e clique **Enviar comando ods.s2.rules.command (após registro)**. Aguarde resposta OK. O envio usa apenas versão imutável coerente com as condições e com o JSON atual. Nenhuma ação real é feita só por criar zonas. Versões já publicadas não são editadas.
6. Matriz de decisão: condições já preenchidas; revise e confirme, clique **Validar e salvar política A3**. A nova versão é gerada automaticamente se deixar em branco. Capacidade zero força risco PROHIBITED e grau 3 nas entradas confirmadas da classe selecionada; exige revisão em eventos incertos/baixa confiança. Limite positivo excedido e permanência excedida têm pelo menos grau 2. S3 continua condicionado às flags e política já configuradas.
7. Abra Dashboard; após prontidão operacional, acompanhe uma entrada real VER6 em janela autorizada. Atualização automática de 1 s enquanto aberto. Não há disparo automático de I1.

## Latência

- **Início S2 (UTC)**: timestamp de início do evento qualificado. Para `ZONE_ENTER`, S2 main usa o timestamp da transição S1. Não é o instante físico exato antes da detecção.
- **Registro A3 (UTC)**: relógio UTC da primeira gravação persistente da violação. **Latência (ms)** = registro menos início S2.
- **Primeira publicação no Dashboard (UTC)**: primeiro snapshot preparado para a tabela no servidor Streamlit. **Latência Dashboard (ms)** = publicação menos início S2. Se a tela estiver fechada, inclui tempo até abertura; não mede paint/recebimento real no navegador. Atualizações, encerramentos e replays não sobrescrevem os primeiros timestamps.
- Indicadores mínimo, médio, máximo e gráfico de ambas as latências para entradas proibidas. Relógios precisam estar sincronizados; horários ausentes, antigos ou inválidos não são convertidos em zero. Registros pré-upgrade não recebem um horário de Dashboard retrospectivo. A migração SQLite adiciona colunas, preservando registros.

## Validação e limitações

192 testes offline aprovados, incluindo 14 testes novos. Testes locais não equivalem à homologação real S1/S2/Kafka, vídeo e Streamlit na VM. S1 precisa observar a entrada e S2 precisa reconhecer o rastro e qualificar o evento; ausência de dados não comprova ausência de pessoas. Teste a entrada real com I1 e confirme os relógios. Os IDs são os da geometria confirmada, e não os nomes digitados. Preserve o histórico e as versões.

## Restauração

O instalador emite um caminho de backup. Restaure o código com `bash ~/a3_ver6_zonas_zero_dashboard/restaurar.sh /caminho/exato/do/backup` e execute `bash subir.sh` na pasta correta. Restauração não desfaz dados novos, regras publicadas, política salva nem migrações aditivas SQLite. Antes de alterar dados operacionais, faça backup separado dos volumes, conforme seu procedimento.
