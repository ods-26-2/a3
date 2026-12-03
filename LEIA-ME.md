# A3 VER6 completo — homologação na nuvem

Pacote integral do código do A3 com a última atualização implementada de zonas, RULES automáticas, capacidade zero e latências. Não é uma exportação direta do estado da VM.

## Composição e escopo

- Base: `A3_VER6_matriz_diagnostico_S1_S2.zip`.
- Atualização: `a3_ver6_zonas_zero_dashboard.zip` (19 arquivos de código e testes); hashes de origem e destino conferidos com o manifesto original.
- Inclui o vídeo original `safety_app/videos/VER6.mp4` recuperado dos arquivos fornecidos; H.264, 1918 x 1076, aproximadamente 55,47 s. A resolução realmente publicada pelo I1/I2 deve ser conferida separadamente.
- Inclui Dockerfile, Docker Compose, `subir.sh`, registry HTTP, controles I1, diagnóstico, B6, todos os módulos, testes e documentação de homologação.
- Inclui `.env.example`, não inclui o `.env` ativo, bancos SQLite, zonas/regras operacionais, logs reais, credenciais ou outros dados da VM. Dependências instaladas durante o build Docker não estão embutidas.
- O diretório `atualizacao_zonas_zero_dashboard/` contém o pacote incremental original e seu manifesto para atualizar uma instalação existente sem trocar toda a árvore.
- O diagnóstico posterior do S2 não corresponde a uma nova implementação. As correções propostas para S2, nome/ID individual de zona, salvamento automático da matriz, filtros, player integrado e atualização orientada a eventos não foram incorporadas nesta consolidação. Não foram modificados os outros componentes.

## Qual documento seguir

Use este LEIA-ME para implantação. Para o fluxo de zonas, RULES, matriz, latência e restauração, consulte `atualizacao_zonas_zero_dashboard/LEIA-ME.md`. Os outros documentos e relatórios originais foram preservados para consulta histórica; se conflitarem com a última atualização, siga o guia da atualização.

## Instalação existente na VM

A pasta operacional conhecida é `~/a3-ver6-novo/A3_homologacao/safety_app`. Não extraia o ZIP completo por cima dela. Preserve o `.env`, dados, vídeo, logs e bancos. Confirme que não há execução do I1 em andamento e que há autorização para substituir o container, antes de implantar.

Após transferir o arquivo completo para a VM, extraia em uma pasta nova:

```bash
mkdir -p ~/a3-ver6-completo-conferencia
unzip ~/A3_VER6_NUVEM_COMPLETO_ATUALIZADO.zip -d ~/a3-ver6-completo-conferencia
```

Se a última atualização ainda não estiver aplicada, use o instalador incremental embutido (não substitui o projeto inteiro):

```bash
mkdir -p ~/a3-ver6-update-zero
unzip -o ~/a3-ver6-completo-conferencia/A3_homologacao/atualizacao_zonas_zero_dashboard/a3_ver6_zonas_zero_dashboard.zip -d ~/a3-ver6-update-zero
cd ~/a3-ver6-novo/A3_homologacao/safety_app
bash ~/a3-ver6-update-zero/atualizar.sh --check "$PWD"
```

Se o check indicar divergências, interrompa. Se confirmar compatibilidade, execute:

```bash
bash ~/a3-ver6-update-zero/atualizar.sh "$PWD"
```

O instalador verifica hashes e cria backup dos arquivos que altera. Se retornar que a atualização já está aplicada, não há mudança de código a fazer. Após revisar a configuração existente, se necessário execute `bash subir.sh` na pasta operacional. Não remova volumes, nem troque o diretório Compose ou grupo consumidor inadvertidamente.

## Nova instalação (não substituir a existente sem planejamento)

Para uma VM sem A3, entre em `A3_homologacao/safety_app`, copie `.env.example` para `.env` e revise os valores para o ambiente autorizado. Nunca sobrescreva um `.env` existente. O exemplo mantém a configuração conhecida do broker, fonte e grupos; confirme a configuração real com os responsáveis. O script `subir.sh` resolve o IP interno da GCE e inicia os containers. Não execute uma segunda instância operacional com os mesmos nomes, portas, volumes ou grupo consumidor da instância ativa.

## Validação offline

A suíte foi reexecutada sobre a árvore consolidada, antes de compactar: 192 testes, todos aprovados (ver `TESTES_OFFLINE.log`). O primeiro quadro do vídeo foi decodificado por `services.video_reference.reference_frame()`. O código de atualização foi conferido contra os hashes do manifesto. Não houve execução real na VM, Jetson ou Kafka durante a consolidação. A integração ponta a ponta e a UI em execução continuam pendentes de homologação. A latência de Dashboard representa a primeira disponibilização pelo servidor Streamlit, não a renderização física no navegador. Zero pessoas é implementado por regra de entrada qualificada e não garante detectar uma ocupação inicial que não produza uma transição.
