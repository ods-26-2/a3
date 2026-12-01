# Testes automatizados — A3

A suíte contém testes unitários, testes de contratos internos e simulações isoladas utilizadas exclusivamente para validar a lógica do A3. As simulações não fazem parte da interface operacional e não substituem a homologação com os serviços reais.

## Execução

A partir de `safety_app/`:

```bash
python -m pytest -q
```

## Escopo existente

- **Matriz de decisão:** classificação A3, regras por zona, reincidência, ocupação, confiança, incerteza e ciclo de vida dos eventos.
- **Contratos e artefatos:** validação de RULES/ROUTING/ZONES, versionamento, hash, publicação e construção de envelopes.
- **Fixtures offline:** cinco cenários de entrada e simulador contratual isolado para testar a lógica interna. Não são acessíveis pela navegação operacional.
- **S3 e B6:** adaptação de alertas, severidades, estados, timestamps, callbacks e validação de comandos.
- **S4 e RPC Kafka:** envelopes de consulta, correlação de respostas e formação da rota HTTP de mídia.
- **Configuração operacional:** ausência de broker implícito, exigência de configuração explícita e bloqueio do runtime quando faltam política, zonas, registro compartilhado ou endpoint HTTP do S4.

## Resultado desta revisão

Na revisão preparada a partir do A3 `2c22c5c`:

- `96 passed`;
- `53 subtests passed`;
- execução em aproximadamente 2 segundos no ambiente de preparação.

Os testes usam doubles/mocks em fronteiras de rede quando o objetivo é validar lógica local. **Não houve conexão real com Kafka, S1, S2, S3, S4 ou Jetson nesta execução.**

## Validações operacionais ainda necessárias

1. Kafka compartilhado acessível, com `ods.s2.event`, `ods.s2.entity` e `ods.s3.alert` provisionados e ACLs adequadas.
2. S1 lendo o mesmo registro compartilhado no qual A3 grava o artefato ZONES.
3. S2 consumindo as saídas S1 e publicando `ods.s2.event`/`ods.s2.entity`.
4. S3 respondendo aos comandos e consultas quando essas operações forem habilitadas.
5. S4 respondendo à consulta Kafka e entregando o arquivo pela API HTTP.
6. Navegador do operador alcançando a URL HTTP do S4.
7. Jetson com P4/P5/P6/P7 e I1–I9 operacionais e conectados aos brokers previstos no diagrama.

Essas validações devem ser registradas separadamente como `APROVADO`, `REPROVADO` ou `BLOQUEADO`. A aprovação da suíte local não deve ser descrita como homologação ponta a ponta.
