# Compatibilidade do A3 com o kit B6

## Revisão upstream utilizada

- Repositório: `ods-26-2/b6`
- Revisão de referência: `e91dfe41` (prefixo do commit consultado na `main` durante esta atualização).
- O A3 mantém os componentes visuais B6 como dependências externas compiladas. Não altera nem copia regras de negócio para o backend A3.

## B6.1 — OverlayPlayer

O adaptador A3 chama a API pública `loadVideo(videoUrl)` e `loadMetadataTimeline(intervals)`. Os intervalos usam `startTime`, `endTime` e `boxes`; os metadados de vídeo não trafegam pelo Kafka. O A3 consulta o descritor S4 por Kafka e recupera o MP4 pela rota HTTP documentada do S4.

## B6.2 — ZoneEditor

O adaptador recebe `ZonePayload[]` com `zone_id`, `name`, `type` e `points`. Os pontos são normalizados em `[0, 1]`. O A3 valida a geometria, atribui IDs persistentes próprios e converte os pontos para pixels somente ao montar o artefato ZONES do S1. O kit B6 não é modificado.

## B6.3 — AlertConsole

O adaptador converte o contrato S3 para `AlertPayload` do B6: severidade `LOW/MEDIUM/HIGH` para `INFO/WARNING/CRITICAL`, estados S3 para os estados públicos B6 e timestamp UTC para epoch milliseconds. O texto recebido do S3 é escapado no adaptador A3 porque a implementação visual B6 usa `innerHTML`. As ações emitidas pelo B6 são encaminhadas ao S3; o A3 não altera o estado oficial localmente.

## B6.4 — AppShell

O B6.4 fornece uma casca DOM própria, com navegação e painel de status da Jetson. O A3 desta entrega continua usando Streamlit como runtime e navegação multipágina. Inserir o AppShell dentro de um componente Streamlit isolado não envolveria o DOM das páginas Streamlit e criaria duas navegações concorrentes. Por isso, o B6.4 não é falsamente apresentado como integrado; a integração exigiria uma migração de frontend, fora desta correção de conectividade e contratos.

## Verificação das distribuições compiladas

Com o checkout B6 na revisão de referência:

```bash
python scripts/sync_b6_assets.py /caminho/para/b6 --verify
```

Para atualizar somente os artefatos compilados dentro do A3:

```bash
python scripts/sync_b6_assets.py /caminho/para/b6
```

O script exige a revisão upstream fixada e nunca escreve no checkout B6.
