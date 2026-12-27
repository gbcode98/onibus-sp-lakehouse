# Ônibus de SP em tempo real: um lakehouse de streaming

[![CI](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml)

Lakehouse de streaming feito com ferramentas open source. Ele recebe a posição GPS dos ônibus da cidade de São Paulo, enviada pela API pública **Olho Vivo** da SPTrans:

1. Um produtor consulta a API a cada 30 segundos e publica um evento por veículo no **Redpanda** (compatível com Kafka).
2. Um consumidor grava os eventos como chegaram na camada **bronze**, em micro-lotes numa tabela **Apache Iceberg**.
3. Um job de **Spark Structured Streaming** lê o mesmo tópico e monta a camada **silver**. Ele remove duplicatas, separa as posições com problema e cruza cada posição com o **GTFS** da SPTrans (nome da linha, viagem e trajeto oficial).
4. Modelos **dbt** executados no **Trino** montam a camada **gold**: velocidade por linha e por região, intervalo entre ônibus comparado ao planejado e saúde dos dados.
5. O **Dagster** orquestra o que não é streaming: carrega o GTFS todo dia, atualiza a gold a cada 15 minutos, avisa quando o streaming para e faz a manutenção diária das tabelas Iceberg.
6. Um painel em **Streamlit** mostra o mapa ao vivo dos ônibus (onde cada um está, o caminho que acabou de fazer e o trajeto planejado da linha), o diagrama espaço-tempo de uma linha, a velocidade por região, as linhas mais lentas, o intervalo entre ônibus e a saúde dos dados.
7. No mesmo painel, dá para **perguntar em português** ("quais linhas tiveram mais comboios hoje?"). Um modelo de linguagem aberto, rodando na própria máquina pelo **Ollama**, escreve o SQL sobre a gold. Uma trava confere o SQL antes de ele rodar, e o Trino só deixa esse usuário ler a gold.

As tabelas ficam num object storage S3 (**RustFS**) e são registradas num **catálogo Iceberg REST**, que Python, Spark e Trino compartilham.

O objetivo final é responder, quase em tempo real, perguntas como:

- Qual a velocidade média de cada linha, hora a hora? Em que regiões da cidade o trânsito trava?
- Os ônibus passam no intervalo que a SPTrans programou?
- Onde os ônibus andam em comboio (vários da mesma linha colados) e onde há buracos de horário?

## Começo rápido

Só precisa do Docker com Compose. Sem token da SPTrans, os ônibus são **simulados** sobre as linhas e os trajetos reais do GTFS, na cidade inteira (veja [Sem token](#sem-token-a-simulação-e-a-gravação-de-exemplo)):

```bash
git clone https://github.com/gbcode98/onibus-sp-lakehouse.git
cd onibus-sp-lakehouse
cp .env.example .env
docker compose up -d --build
```

O painel abre em http://localhost:8501. A primeira subida constrói as imagens e baixa o GTFS, então leva alguns minutos. O mapa aparece logo depois, e os indicadores da gold vêm na primeira atualização, em até 15 minutos. Com um token da API, as posições passam a ser as reais (veja [Como rodar](#como-rodar)).

## O painel

![Mapa do painel com uma linha escolhida: os ônibus andando sobre o trajeto planejado, cada um com o caminho dos últimos 10 minutos](docs/imagens/mapa.gif)

Todas as imagens são de dados reais da API Olho Vivo. O GIF junta as atualizações do mapa de uma linha ao longo de 12 minutos, uma por minuto, aceleradas.

![Painel com a cidade inteira: indicadores e mapa com quase 7 mil ônibus](docs/imagens/painel.png)

Com uma linha escolhida no filtro, o mapa mostra os ônibus dela sobre o trajeto planejado, e o diagrama espaço-tempo mostra cada ônibus percorrendo o trajeto. Os traços deitados no km 0 e no fim do trajeto são ônibus esperando a próxima viagem no terminal.

![Linha escolhida no filtro: ônibus, caminho feito e trajeto planejado](docs/imagens/linha.png)

![Diagrama espaço-tempo da linha, ida e volta](docs/imagens/espaco-tempo.png)

![Linhas mais lentas e intervalo entre ônibus comparado ao planejado](docs/imagens/graficos.png)

![Pergunta em português, com a resposta, a tabela e o SQL que o modelo escreveu](docs/imagens/perguntas.png)

As imagens saem do workflow manual [Imagens do painel](.github/workflows/imagens.yml). Ele sobe a stack com a API ao vivo (o token fica no segredo `SPTRANS_TOKEN` do repositório), deixa 90 minutos de posições acumularem, atualiza a gold e tira os prints com o Playwright ([`scripts/capturar_painel.py`](scripts/capturar_painel.py)). As imagens ficam como artefato da execução, para conferir antes de irem para `docs/imagens`. Rodar o painel com dados reais também mostrou problemas que a gravação sintética não tinha; eles estão em [Decisões de projeto](#decisões-de-projeto).

## Etapas do projeto

O projeto é construído em etapas, e cada uma vira um pull request.

| Etapa | Conteúdo | Situação |
|---|---|---|
| 1. Ingestão | Produtor da API, Redpanda, camada **bronze** em Iceberg, CI ponta a ponta | ✅ pronta |
| 2. Silver em streaming | Spark Structured Streaming: deduplicação com marca d'água, regras de qualidade com quarentena, enriquecimento com o GTFS (linhas, paradas, trajetos e frequências) | ✅ pronta |
| 3. Gold | dbt + Trino: velocidade por linha e por região, intervalo entre ônibus (*headway*) comparado ao planejado, comboios e buracos, qualidade dos dados; testes unitários e de dados | ✅ pronta |
| 4. Orquestração | Dagster: linhagem de ponta a ponta, GTFS diário, dbt a cada 15 min, verificações de atualização do streaming, compactação e expiração de snapshots do Iceberg | ✅ pronta |
| 5. Painel | Streamlit: mapa ao vivo (posição e caminho dos últimos 10 min de cada ônibus, da silver; trajeto planejado do GTFS; velocidade por região da gold), diagrama espaço-tempo da linha escolhida, linhas mais lentas, intervalo entre ônibus comparado ao planejado e saúde dos dados; atualiza sozinho a cada 30 s | ✅ pronta |
| 6. Perguntas em linguagem natural | Ollama + Qwen 3.5 (modelo aberto, local, nada pago): a pergunta vira SQL sobre a gold, conferido pelo sqlglot (só uma consulta de leitura, só as tabelas da gold, com limite de linhas) e executado com um usuário do Trino que só lê a gold; o erro volta para o modelo corrigir; resposta em uma frase, com a tabela e o SQL à vista | ✅ pronta |

Com as seis etapas prontas, o projeto chegou à versão 1.0. O que entrou em cada versão está no [histórico de versões](CHANGELOG.md).

## Arquitetura

```mermaid
flowchart LR
    API["API Olho Vivo<br/>GET /Posicao"]
    GRAV["Gravação .jsonl<br/>(reprodução sem token)"]
    GTFS["GTFS SPTrans<br/>(espelho Mobility Database)"]
    P["Produtor Python<br/>1 evento por veículo<br/>chave = prefixo"]
    subgraph rp["Redpanda (Kafka)"]
        T[["onibus.posicoes<br/>3 partições"]]
    end
    C["Consumidor bronze<br/>Python, micro-lotes"]
    S["Spark Structured Streaming<br/>dedup + qualidade + GTFS"]
    subgraph dg["Dagster"]
        G["gtfs_sptrans<br/>diário, 4h"]
        DB["dbt build<br/>a cada 15 min"]
        M["manutenção Iceberg<br/>diária, 3h30"]
    end
    subgraph lh["Lakehouse: Iceberg REST + RustFS (S3)"]
        B[("bronze.posicoes")]
        SV[("silver.posicoes")]
        RJ[("silver.posicoes_rejeitadas")]
        D[("silver.linhas · paradas<br/>trajetos · frequencias")]
    end
    API --> P
    GRAV -.-> P
    P --> T
    T --> C --> B
    T --> S
    S --> SV
    S --> RJ
    GTFS --> G --> D
    D -. "join por letreiro + sentido" .-> S
    subgraph gold["Gold: dbt + Trino"]
        GV[("velocidade_linha_hora<br/>velocidade_grade_hora")]
        GH[("headway_linha_hora")]
        GQ[("qualidade_hora")]
    end
    SV --> GV
    SV --> GH
    D --> GH
    SV --> GQ
    RJ --> GQ
    DB -. "Trino" .-> gold
    PN["Painel Streamlit<br/>mapa ao vivo + perguntas"]
    OL["Ollama<br/>modelo aberto local"]
    SV -. "Trino" .-> PN
    gold -. "Trino (usuário só leitura)" .-> PN
    PN <-. "pergunta → SQL" .-> OL
    M -. "optimize · expire_snapshots<br/>remove_orphan_files" .-> lh
```

| Peça | Ferramenta | Papel |
|---|---|---|
| Orquestração | [Dagster](https://dagster.io) 1.13 + `dagster-dbt` | Ativos com linhagem do Kafka à gold, agendas, sensor, verificações e manutenção. Histórico no Postgres |
| Mensageria | [Redpanda](https://redpanda.com) 26.3 + Console | Broker compatível com Kafka, sem ZooKeeper nem JVM |
| Consulta e transformação | [Trino](https://trino.io) 484 + [dbt](https://www.getdbt.com) 1.12 (`dbt-trino`) | Camada gold em SQL, com modelos incrementais por janela de tempo, testes unitários e testes de dados |
| Processamento em streaming | [Apache Spark](https://spark.apache.org) 4.1 (Structured Streaming) | Camada silver: marca d'água, `dropDuplicatesWithinWatermark`, `foreachBatch` idempotente |
| Formato de tabela | [Apache Iceberg](https://iceberg.apache.org) 1.12 | Tabelas com snapshots, particionamento oculto e metadados consultáveis |
| Catálogo | [Iceberg REST catalog](https://github.com/apache/iceberg/tree/main/docker/iceberg-rest-fixture) 1.10 | Implementação de referência da especificação REST. pyiceberg, Spark e Trino enxergam as mesmas tabelas |
| Armazenamento | [RustFS](https://github.com/rustfs/rustfs) 1.0.7 | Object storage compatível com S3 |
| Ingestão | Python: `httpx`, `confluent-kafka`, `pyiceberg`, `pyarrow` | Cliente da API, produtor idempotente, bronze e carga do GTFS |
| Painel | [Streamlit](https://streamlit.io) 1.68 + pydeck + Altair | Mapa ao vivo sobre o mapa base gratuito da Carto (OpenStreetMap) e gráficos interativos, lidos pelo Trino |
| Perguntas em linguagem natural | [Ollama](https://ollama.com) 0.40 + [Qwen 3.5](https://ollama.com/library/qwen3.5) 4B (Apache 2.0) + [sqlglot](https://github.com/tobymao/sqlglot) | O modelo escreve o SQL na própria máquina; o sqlglot confere o SQL antes de ele ir para o Trino |
| Qualidade | pytest, ruff, GitHub Actions | Testes sem internet (Spark incluído) e teste ponta a ponta com Docker a cada push |

## Fontes de dados

### API Olho Vivo

A [API Olho Vivo](https://www.sptrans.com.br/desenvolvedores/api-do-olho-vivo-guia-de-referencia/) é a API pública da SPTrans. O endpoint `GET /Posicao` devolve a última posição conhecida de todos os ônibus em operação, agrupados por linha. O uso é gratuito: basta criar uma conta na área de desenvolvedores e gerar um token.

Cada veículo vira um evento com nomes legíveis:

| Campo da API | Coluna | Significado |
|---|---|---|
| `hr` | `hora_referencia` | Hora em que a API gerou a resposta (horário de SP) |
| `c` | `letreiro` | Letreiro completo da linha, por exemplo `8000-10` |
| `cl` | `codigo_linha` | Código interno da linha. Cada sentido tem um código |
| `sl` | `sentido` | 1 = do terminal principal para o secundário; 2 = volta |
| `lt0` / `lt1` | `destino` / `origem` | Letreiros de destino e de origem |
| `p` | `prefixo` | Número do veículo na frota |
| `a` | `acessivel` | Acessível para pessoas em cadeira de rodas |
| `ta` | `posicao_em` | Horário (UTC) em que o GPS registrou a posição |
| `py` / `px` | `latitude` / `longitude` | Coordenadas |

### GTFS da SPTrans

O GTFS é a programação oficial no formato padrão de transporte público: linhas, viagens, paradas, trajetos e intervalos planejados. Na SPTrans, ele inclui também o metrô e os trens da CPTM. No site da SPTrans, o download exige login. Por isso, o projeto usa o espelho público da [Mobility Database](https://mobilitydatabase.org) (feed `mdb-8`, a cópia oficial atualizada diariamente). Dá para trocar a fonte com `GTFS_URL`.

A ligação com a API é direta: o `route_id` do GTFS é o letreiro, e o `trip_id` é `<letreiro>-<direction_id>`, em que `direction_id` 0/1 corresponde ao sentido 1/2 da API.

A exceção é a linha circular, que sai do terminal e volta a ele: 374 das 1.310 linhas de ônibus. No GTFS ela tem uma viagem só, com o traçado da volta inteira. A API, no entanto, divide a volta em duas: os ônibus da primeira metade do traçado aparecem no sentido 1, e os da segunda, no sentido 2. Por isso, numa linha com uma viagem só no GTFS, os dois sentidos da API ligam a essa viagem. Pelo letreiro e sentido apenas, 5,6% das posições ficavam sem traçado (a segunda metade de cada volta), e o ônibus sumia justamente no ponto de controle, na metade do traçado.

No arquivo da SPTrans, a palavra que começa com letra acentuada vem com as duas primeiras letras trocadas de caixa: "Jd. âNgela", "Pça. Da áRvore", "Term. áGua Espraiada". A carga corrige para "Jd. Ângela" e as outras nos nomes das linhas e nos destinos.

## Como rodar

Você precisa do Docker com Compose.

```bash
cp .env.example .env
# Com token: coloque SPTRANS_TOKEN=... no .env para as posições reais.
# Sem token: os ônibus são simulados sobre o GTFS (o produtor avisa no log).
docker compose up -d --build
```

As portas abrem só nesta máquina (`127.0.0.1`). Para abrir na rede, coloque `EXPOR_EM=0.0.0.0` no `.env`, mas troque antes as credenciais de exemplo do RustFS: o Trino, o Kafka, o catálogo, o Dagster e o Ollama não pedem senha.

| Endereço | O que é |
|---|---|
| http://localhost:8501 | **Painel**: mapa ao vivo e indicadores da gold |
| http://localhost:3000 | Dagster: linhagem dos ativos, execuções, agendas e verificações |
| http://localhost:8080 | Redpanda Console: tópico, partições e mensagens chegando |
| http://localhost:8088/ui | Trino: consultas em execução e histórico |
| http://localhost:4040 | Spark UI. A aba *Structured Streaming* mostra a vazão, a duração dos lotes e a marca d'água |
| http://localhost:9001 | Console do RustFS: arquivos Parquet e metadados do Iceberg no bucket `lakehouse` |
| http://localhost:8181/v1/namespaces | Catálogo Iceberg REST |
| http://localhost:11434 | Ollama (só com o perfil `perguntas`, abaixo) |

Para conferir as tabelas:

```bash
docker compose exec bronze onibus resumo                                     # bronze.posicoes
docker compose exec bronze onibus resumo --tabela silver.posicoes
docker compose exec bronze onibus resumo --tabela silver.posicoes_rejeitadas
docker compose exec bronze onibus resumo --tabela silver.linhas
```
```
            tabela: silver.posicoes
         registros: 148906
         snapshots: 26
          veiculos: 11702
 linhas_e_sentidos: 2380
  primeira_captura: 2026-12-20T14:00:02.113000+00:00
    ultima_captura: 2026-12-20T14:12:32.540000+00:00
          com_gtfs: 147511
```
*(números ilustrativos)*

Na primeira subida, um sensor do Dagster carrega o GTFS sem esperar a agenda das 4h, e a gold é atualizada a cada 15 minutos. Para rodar um job na hora, abra o job `atualizar_gold` na UI (*Jobs* > *Launchpad*) ou use o comando abaixo. Os dois passam pela fila com a tag do job e respeitam o limite de uma escrita por vez. O botão *Materialize* de um ativo não leva essa tag: ele pode rodar junto com a gold agendada ou com a manutenção e falhar por conflito no Iceberg.

```bash
docker compose exec dagster-webserver dagster job launch -m onibus.orquestracao -j atualizar_gold
docker compose run --rm dbt build              # dbt avulso, para desenvolver os modelos
docker compose exec trino trino --catalog lakehouse --schema gold
```
```sql
-- As 10 linhas mais lentas no pico da tarde
SELECT letreiro, nome_linha, velocidade_media_kmh, pct_parado
FROM velocidade_linha_hora
WHERE hora BETWEEN 17 AND 19 AND deslocamentos >= 50
ORDER BY velocidade_media_kmh
LIMIT 10;
```

### Perguntas em linguagem natural

O modelo de linguagem é opcional, porque pesa: a imagem do Ollama tem uns 3,5 GB e o modelo, 3,3 GB, baixados só na primeira vez. Para ligar:

```bash
docker compose --profile perguntas up -d
```

A seção "Pergunte aos dados", no fim do painel, passa a responder. Pela linha de comando:

```bash
docker compose exec painel onibus perguntar "Quais linhas tiveram mais comboios hoje?"
docker compose exec painel onibus perguntar "Em que hora do dia os ônibus andam mais devagar?" --json
```

O modelo roda na CPU: num processador de 6 núcleos, cada pergunta levou de 13 s a 1 min (30 s em média), contando o SQL e a frase da resposta. Com o Ollama instalado fora do Docker (que usa a GPU no Windows e no Mac), aponte o painel para ele com `OLLAMA_URL=http://host.docker.internal:11434` no `.env`. Para usar outro modelo do Ollama (por exemplo, um maior, como o `qwen3.5:9b`, mais lento na CPU), troque `PERGUNTAS_MODELO`.

### Sem token: a simulação e a gravação de exemplo

Sem token (ou com `FONTE=simulacao`), o produtor baixa o GTFS e simula os ônibus da cidade inteira ([`simulacao.py`](src/onibus/simulacao.py)). A resposta tem o formato exato da API, então o resto do pipeline é o mesmo.

- **O que é real:** as linhas de ônibus, os trajetos e o intervalo planejado de cada faixa de horário, tirados do GTFS.
- **O que é inventado:** os ônibus, a hora exata de saída, a velocidade e a lentidão. De cada terminal sai um ônibus a cada intervalo planejado, com atraso ou adiantamento sorteado e, às vezes, uma viagem a menos (buraco). Cada ônibus e cada linha têm um ritmo próprio, então o mais rápido alcança o da frente (comboio). O ônibus espera no terminal antes de sair, para nos pontos e anda mais devagar no pico e perto de alguns centros da cidade.
- **O que os dados reais mostraram, reproduzido:** a linha circular aparece no sentido 1 na primeira metade da volta e no 2 na segunda; de vez em quando o GPS manda o ônibus, por uma posição, para o início do traçado; e, mais raramente, manda a coordenada 0,0.

O prefixo dos ônibus simulados começa com **S** (os reais só têm números): o próprio dado diz que é simulado, e o painel mostra um aviso. São uns 10 mil ônibus no pico da tarde, 8 mil às 20h (eram 6 mil reais nessa hora, porque cada viagem simulada é um ônibus novo) e algumas centenas de madrugada. Comparada com 1h50 de dados reais no mesmo horário, a velocidade média das linhas fica parecida (de 8 a 13 km/h na simulação, de 6 a 13 km/h nos dados reais), há mais comboios (9% dos intervalos, contra 6%) e menos buracos (5%, contra 12%). Serve para ver o pipeline e o painel funcionando, não para tirar conclusões sobre o trânsito.

A **gravação de exemplo**, `dados/exemplo/gravacao-sintetica.jsonl` tem 6 capturas no formato exato de `GET /Posicao`. As **linhas e os trajetos são reais**: 8000-10 nos dois sentidos, 875A-10 e 917H-10, tirados do GTFS. Os **11 ônibus, os horários e os códigos internos são inventados**. Cada ônibus anda cerca de 150 m por captura sobre o trajeto oficial. Um ônibus de cada linha com três ou mais veículos só transmite a cada duas capturas, para exercitar a deduplicação, e um deles manda uma vez a coordenada 0,0, uma falha de GPS. Os dois ônibus da 917H-10 passam, um depois do outro, pelo ponto de controle do trajeto, o que alimenta o intervalo entre ônibus da gold. O arquivo é gerado por [`scripts/gerar_gravacao_sintetica.py`](scripts/gerar_gravacao_sintetica.py).

Com `FONTE=gravacao`, o produtor reproduz o arquivo em loop e traz os horários para o presente. É assim que o CI roda, porque o resultado é sempre o mesmo. Se `INTERVALO_SEGUNDOS` for menor que o intervalo da gravação, a reprodução fica acelerada: uma volta só começa onde a anterior terminou, e os horários andam à frente do relógio. A marca d'água da silver vai junto e fica no checkpoint do Spark. Por isso, depois de uma reprodução acelerada, apague os volumes antes de reiniciar o produtor ou trocar a fonte (ver abaixo): senão, a silver descarta as posições novas, que parecem atrasadas, até o relógio alcançar a marca d'água.

Para ter uma gravação **real** e reproduzi-la depois:

```bash
pip install -e .
SPTRANS_TOKEN=seu-token onibus gravar --minutos 15 --saida dados/gravacoes/posicoes.jsonl.gz
# depois, no .env: FONTE=gravacao e GRAVACAO=/app/dados/gravacoes/posicoes.jsonl.gz
```

A reprodução lê o arquivo uma captura por vez, a cada volta: uma gravação de um dia inteiro não precisa caber na memória. Se uma captura falhar (rede, API fora), o `gravar` avisa e segue para a próxima. Cada captura é gravada no arquivo assim que chega, então uma gravação interrompida no meio ainda pode ser reproduzida: a leitura pula a última linha incompleta e avisa.

### Trocar a fonte

Trocar `FONTE` e reiniciar o produtor basta: a bronze e a silver seguem lendo o mesmo tópico. Só que as posições já gravadas continuam nas tabelas, e os ônibus da simulação ou da gravação de exemplo ficariam misturados aos reais. Para começar do zero, apague os volumes (tópico, tabelas, checkpoint do Spark e histórico do Dagster):

```bash
docker compose down -v
docker compose up -d
```

## Decisões de projeto

### Ingestão e bronze

- **Chave da mensagem = prefixo do veículo.** Todas as posições de um ônibus caem na mesma partição e chegam em ordem.
- **Deduplicação na origem.** A API devolve a *última* posição de cada veículo. Quem não transmitiu desde a consulta anterior volta repetido. O produtor só publica quando o horário da posição (`ta`) muda, comparando por prefixo e linha: a API às vezes mostra dois ônibus de mesmo prefixo, em linhas diferentes, um em cada consulta.
- **Produtor idempotente** (`enable.idempotence`). Uma nova tentativa de envio não duplica a mensagem no tópico.
- **Pelo menos uma vez no bronze.** O consumidor só confirma o offset no Kafka *depois* do commit no Iceberg. Cada linha guarda `kafka_particao` e `kafka_offset` para auditoria.
- **Micro-lotes por tamanho ou tempo** (50 mil mensagens ou 60 segundos), para não criar milhares de arquivos minúsculos.
- **Particionamento oculto por dia.** Consultas filtradas por data leem só as partições do período, sem coluna `dia` na tabela.

### Silver

- **Bronze e silver leem o tópico de forma independente.** O bronze é o registro fiel do que chegou. O silver pode ser reconstruído do zero relendo o tópico (retenção de 7 dias), sem depender do bronze.
- **Marca d'água sobre o horário de captura, não sobre o horário do GPS.** A deduplicação (`dropDuplicatesWithinWatermark` por veículo + horário da posição) precisa de uma marca d'água para limitar o estado. Se ela fosse sobre o horário do GPS, uma posição velha (ônibus parado, GPS sem sinal) seria descartada em silêncio como "atrasada". Sobre o horário de captura, ela limita o estado do mesmo jeito, e a posição velha chega às regras de qualidade com o motivo certo.
- **Quarentena em vez de descarte.** Cada posição recusada vai para `silver.posicoes_rejeitadas` com o motivo e a mensagem original. Os motivos são `json_invalido`, `sem_prefixo`, `sem_horario_da_posicao`, `coordenada_fora_da_regiao` (fora da Grande São Paulo, como a coordenada 0,0), `posicao_no_futuro` (GPS mais de 2 minutos à frente da captura) e `posicao_desatualizada` (mais de 60 minutos atrás).
- **Exatamente uma vez na silver.** O `foreachBatch` grava as duas tabelas, e cada snapshot do Iceberg leva nas propriedades o id da consulta e o número do lote. Se o Spark cair e reprocessar um lote que já tinha sido gravado, o lote é pulado. A conferência é feita na tabela de metadados `.snapshots`.
- **GTFS como tabela, relido a cada lote.** O cruzamento é um *broadcast join* com `silver.linhas`. Como o catálogo do Spark roda sem cache, uma nova carga do GTFS vale a partir do lote seguinte, sem reiniciar o streaming. Posição de linha que não está no GTFS não é rejeitada: fica com `linha_no_gtfs = false`.
- **GTFS só é regravado quando muda.** A carga guarda o sha256 do arquivo nas propriedades de `silver.linhas` e compara antes de regravar.

### Gold

- **Velocidade a partir do GPS.** `int_deslocamentos` liga cada posição à anterior do mesmo ônibus na mesma viagem e calcula distância (`great_circle_distance`) e velocidade. Intervalos com menos de 10 s amplificam o erro do GPS, e intervalos com mais de 5 min escondem o trajeto real: os dois ficam de fora. Acima de 100 km/h é salto de GPS, marcado como implausível.
- **Ônibus fora de operação não é linha lenta.** A API manda também a posição dos ônibus parados na garagem ou no terminal com o GPS ligado, ainda com o letreiro da linha. O ruído do GPS faz esses ônibus "andarem" de 0,1 a 1 km/h: com os dados ao vivo, as "linhas mais lentas" eram todas assim, abaixo de 1 km/h. Por isso, nas tabelas de velocidade, só entra na hora o ônibus que andou pelo menos 500 m em trechos a 5 km/h ou mais (`minimo_andando_por_hora_m`), contados naquela linha e sentido: o ônibus que acabou de chegar ao terminal e espera já no sentido de volta ainda não está rodando a volta. Um ônibus em serviço passa disso em poucos minutos, mesmo no trânsito parado.
- **A espera no fim da linha não é trânsito.** Entre uma viagem e outra, o ônibus fica parado no terminal, às vezes por mais de meia hora (no diagrama espaço-tempo, são os traços deitados no km 0 e no fim do trajeto). Esse tempo dividia os quilômetros de uma hora inteira e deixava linhas a menos de 4 km/h. Por isso, mais de 10 minutos seguidos abaixo de 1 km/h (`parada_longa_min`, `parada_kmh`) não entram na velocidade; no ponto e no semáforo o ônibus fica bem menos. A espera continua a mesma quando o ônibus troca de sentido no terminal (o trecho seguinte começa logo depois e no mesmo lugar). As duas regras ficam numa macro só ([`em_operacao.sql`](dbt/macros/em_operacao.sql)), usada pela velocidade por linha e por região.
- **Incremental por janela de tempo.** Os modelos intermediários e a gold não são reconstruídos a cada 15 minutos. Cada execução recalcula só a **janela de reprocessamento**: do fim do que já está gravado menos 70 minutos (`janela_reprocessamento_min`) até agora. Ela é maior que o atraso máximo que a silver aceita (60 minutos), então uma posição que chega atrasada ainda entra no cálculo. A estratégia `substituir_periodo` ([macro própria](dbt/macros/incremental_por_periodo.sql)) troca a janela inteira pelo resultado novo. Ao contrário de um `MERGE` por chave, ela também tira o que deixou de existir (por exemplo, o trecho que uma posição atrasada dividiu em dois). A troca é um `MERGE` só, um commit só no Iceberg: quem lê a tabela (o painel) vê a versão anterior ou a nova, nunca a janela apagada e ainda não regravada. O CI confere que cada execução incremental gera um snapshot só por tabela. Como a janela parte do que já está gravado, uma execução que falha é coberta pela seguinte. O histórico fica inteiro: o intervalo entre ônibus de meses atrás continua na tabela.
- **Regularidade, não atraso.** O GTFS da SPTrans é baseado em frequência ("um ônibus a cada 10 min"), sem horário fixo de partida. Por isso a métrica certa é o intervalo entre ônibus (*headway*): ele é medido onde cada ônibus passa pelo **ponto de controle** (o ponto do traçado oficial na metade do trajeto) e comparado ao intervalo planejado em `frequencies.txt`. Intervalo menor que 1/4 do planejado é **comboio**, maior que o dobro é **buraco**.
- **A passagem certa no ponto de controle.**
  - **Entre duas posições.** O GPS manda uma posição a cada 30 s ou mais, e um ônibus a 40 km/h anda mais de 300 m nesse tempo: ele pode cruzar o raio de 300 m do ponto sem nenhuma posição dentro. Por isso a passagem também considera o trecho entre duas posições seguidas (até 5 min, em velocidade plausível): o momento é interpolado onde o trecho passa mais perto do ponto. Sem isso, a passagem perdida virava um buraco falso.
  - **Planejado da hora de partida.** O GTFS define a frequência pela hora em que o ônibus sai do início do trajeto, e não pela hora em que passa no meio. A partida é a última vez que o ônibus esteve no início do traçado antes da passagem (até 3 h antes, e depois da passagem anterior dele, para a linha circular). Na virada das 9h, um ônibus que saiu às 8:50, quando o plano era de 10 min, é comparado a 10 min, mesmo passando no meio às 9:10, quando o plano já é de 20. Sem a partida vista, vale a hora da passagem.
  - **Linha circular.** O ponto de controle da circular fica no meio da volta, exatamente onde a API troca o sentido 1 pelo 2. Com os dois sentidos ligados à mesma viagem (ver [GTFS da SPTrans](#gtfs-da-sptrans)), a visita continua inteira na troca, e o intervalo é agrupado pelo sentido da viagem no GTFS, não pelo da API. Em 1h50 de dados ao vivo, as passagens nas linhas circulares subiram de 342 para 471, e as circulares com alguma passagem, de 127 para 165 (de 179 em operação). As linhas de ida e volta não mudaram (4.505). A segunda metade da volta também passou a entrar na velocidade das linhas circulares.
  - **Salto de GPS.** De vez em quando a API põe o ônibus, por uma posição só, num terminal da linha, a quilômetros de onde ele está: em 1h50, foram 559 posições assim, dois terços delas no início do traçado ou no meio da volta da circular. Uma posição a que o ônibus teria de chegar e de onde teria de sair a mais de 100 km/h, comparada com as posições vizinhas da mesma linha, não conta nem como passagem nem como partida. Sem isso, 11 das 482 passagens nas circulares (2,3%) eram falsas, e 1,2% das partidas ficavam, em mediana, 20 min atrasadas. A comparação é na mesma linha porque a API às vezes mostra dois ônibus de mesmo prefixo, em linhas diferentes, um em cada consulta.
  - **Ônibus parado perto do ponto.** Uma visita que continua uma já gravada antes da janela de reprocessamento não gera uma segunda passagem. Também não gera o ônibus que fica parado no ponto com o GPS mudo: quem volta ao raio depois de 20 min sem ter mandado nenhuma posição em outro lugar (até 2 h) não saiu dali, e a visita continua. Em 1h50 de dados ao vivo, foram 2 passagens duplicadas assim, de 4.976, nas duas com o ônibus na mesma coordenada antes e depois do silêncio.
  - **Troca de GTFS.** Os pontos de controle são incrementais por `shape_id`: um trajeto que sai do GTFS continua com o seu ponto, e as passagens das últimas horas dele não somem no reprocessamento.
- **Velocidade por região.** Uma grade de 0,01° (cerca de 1 km) mostra onde o trânsito trava, independentemente da linha. É ela que pinta as células da camada "Velocidade por região" do mapa do painel.
- **Testes em três níveis.** Os **testes unitários do dbt** verificam a lógica com dados fixos: 150 m em 30 s têm de dar 18 km/h, um ônibus parado na garagem ou esperando no fim da linha não pode entrar na velocidade da linha, uma sequência de passagens tem de dar o intervalo e os comboios esperados, um ônibus que cruza o raio entre duas posições tem de ter a passagem interpolada, um salto de GPS não pode virar passagem nem partida, um ônibus parado no ponto com o GPS mudo não pode virar duas passagens, uma posição publicada de novo depois da marca d'água tem de ficar uma só, as passagens dos dois sentidos da API numa linha circular têm de dar um intervalo só, o planejado tem de ser o da hora de partida, e o caminho incremental de cada modelo só pode recalcular a janela, sem perder a posição atrasada. Os **testes de dados** verificam chaves únicas, valores aceitos e limites de velocidade nos dados reais. Nas tabelas que crescem, eles olham só os últimos 2 dias (`dias_testados`): o incremental reescreve só a janela de reprocessamento, então o que é mais antigo não muda mais, e testar o histórico inteiro a cada 15 minutos ficaria mais caro a cada dia sem verificar nada novo. O **`source freshness`** avisa se a silver parou de receber dados.

### Orquestração

- **Ativos, não tarefas.** Cada tabela é um ativo do Dagster, e o grafo vai do tópico do Redpanda até a gold. O tópico, a bronze e a silver de streaming entram como **ativos externos**: o Dagster não os executa (são serviços que rodam sem parar), mas mostra de onde vêm os dados. Cada modelo do dbt vira um ativo com a chave `[schema, tabela]`, e as fontes do dbt (`silver.posicoes`, `silver.linhas`...) se ligam sozinhas aos ativos de mesmo nome.
- **Testes do dbt como verificações.** Cada teste de dados vira um *asset check* do Dagster, com o resultado no histórico do ativo. Duas verificações a mais, na bronze e na silver, falham se a última gravação tem mais de 10 minutos: é o alarme de que o streaming parou.
- **Agendas no fuso de São Paulo.** GTFS às 4h, manutenção às 3h30 e gold a cada 15 minutos. Se a atualização anterior da gold ainda está rodando, a agenda pula a vez em vez de acumular execuções na fila. Um **sensor** dispara a carga do GTFS quando `silver.linhas` ainda não existe, para a stack nova não ficar sem GTFS até a madrugada seguinte. Se a carga falhar (o espelho do GTFS fora do ar, por exemplo), ele tenta de novo na hora seguinte, e não dispara outra enquanto uma estiver em andamento.
- **Uma escrita por vez no Trino.** Os jobs de gold e de manutenção levam a tag `lakehouse/escrita=trino`, limitada a 1 na fila do Dagster (`QueuedRunCoordinator`). Assim a compactação nunca disputa a mesma tabela com uma escrita do dbt.
- **Execução órfã não trava a fila.** Se o Docker para no meio de uma execução, o processo dela morre sem avisar o Dagster, e ela ficaria "rodando" para sempre: a agenda da gold pularia todas as vezes seguintes, e a manutenção esperaria na fila. Com o monitoramento de execuções ligado, passado o tempo máximo (30 min para a gold, 2 h para os outros jobs), o daemon a marca como falha, o alerta sai e a fila volta a andar.
- **Manutenção do Iceberg.** O streaming grava um arquivo pequeno por micro-lote, e cada execução incremental do dbt cria arquivos de exclusão. Todo dia, nas tabelas que recebem escrita contínua (bronze, silver, intermediárias e gold), o job roda pelo Trino `optimize` (junta arquivos pequenos e aplica as exclusões) só nas partições dos últimos 3 dias, `expire_snapshots` e `remove_orphan_files` com retenção de 3 dias, mais que o suficiente para o Spark reprocessar um lote. O número de arquivos antes e depois fica nos metadados da execução. O filtro de dias é necessário porque um dia inteiro de uma tabela média continua abaixo dos 128 MB mesmo compactado: sem ele, o `optimize` reescreveria a tabela inteira toda noite.
- **Alertas.** Um sensor avisa quando qualquer job falha, e outro quando uma verificação não passa (um teste do dbt ou o streaming parado). O alerta vai para o log do daemon e, com `ALERTA_WEBHOOK_URL` no `.env`, para um webhook do Slack ou do Discord. Para não virar ruído, o aviso de job sai quando ele quebra, e não a cada execução que repete a mesma falha; o de verificação sai quando ela quebra e de novo quando volta a passar. Um webhook fora do ar não derruba o sensor. Esses sensores ficam sempre ligados.
- **Manifest do dbt no build da imagem.** O `dbt parse` roda no `docker build`. O Dagster lê o grafo do manifest pronto, sem compilar o projeto a cada subida.

### Painel

- **Janelas a partir do dado mais recente.** As janelas contam a partir da hora mais recente que a tabela tem, e não do relógio: "1 hora" é a hora em andamento (que pode estar pela metade) mais a hora cheia anterior. O mapa mostra a última posição de cada ônibus nos 5 minutos mais recentes da silver. Assim o painel continua útil com a pipeline parada ou reproduzindo uma gravação.
- **Um "agora" por atualização.** O painel lê uma vez o instante mais recente da silver e usa esse valor, escrito na consulta, no mapa, nos caminhos e no diagrama. Os três falam do mesmo momento, e o Trino lê só as partições do dia em vez da tabela inteira.
- **O mapa fica onde você deixou.** O Streamlit recentraliza o mapa sempre que a vista inicial muda. Por isso ela não segue os ônibus: sem filtro, fica no centro de São Paulo; com filtro, centraliza uma vez nas linhas escolhidas e só muda quando o filtro muda.
- **Referências.** O rastro que some aos poucos segue o exemplo de trajetórias do deck.gl ([TripsLayer](https://deck.gl/docs/api-reference/geo-layers/trips-layer)). A cor pela velocidade segue os mapas de velocidade por trecho de agências como o MTA (Nova York) e a Caltrans. O diagrama espaço-tempo (*stringline*, ou gráfico de Marey) é o gráfico clássico do planejamento de transporte para ver comboio e buraco no serviço.
- **O que o ônibus fez sobre o que estava planejado.** Cada ônibus aparece com o caminho dos últimos 10 minutos (as posições da silver, em ordem) por cima do trajeto planejado da linha. O caminho é forte junto ao ônibus e vai sumindo para trás, e tem a cor da velocidade média dele nesses 10 minutos, calculada direto das posições (não espera a gold). Um salto de GPS (mais de 100 km/h desde a posição anterior, o mesmo limite da gold) sai do caminho, para não virar uma agulha no mapa nem uma velocidade falsa. O trajeto planejado é desenhado com os pontos do GTFS (`shapes.txt`). Dá para ver de onde o ônibus veio, para onde vai e se está fora da rota. O trajeto tem centenas de pontos por linha, então ele aparece quando há até 20 linhas no mapa; com mais, basta escolher as linhas no filtro. O desenho dos trajetos fica uma hora em cache, porque o GTFS muda pouco.
- **Diagrama espaço-tempo.** Ao escolher uma linha, cada posição dos ônibus dela é projetada no ponto mais próximo do trajeto planejado (até 300 m da rota), e o gráfico mostra o quilômetro do trajeto ao longo do tempo, um traço por ônibus e viagem, separado em ida e volta. A inclinação é a velocidade; traços colados são comboio; vão grande é buraco. Numa linha circular, o terminal fica perto do km 0 e do último km ao mesmo tempo: um ônibus parado ali "pularia" de uma ponta à outra do gráfico, e esse avanço impossível é descartado. A janela vai até 3 horas, porque a projeção compara cada posição com todos os pontos do trajeto.
- **Velocidade por região é opcional.** As células de ~1 km coloridas pela velocidade ficam numa camada que se liga no painel, para não cobrir as rotas.
- **Nada digitado entra no SQL.** A janela vem de uma lista fixa (1, 3 ou 24 horas) e é conferida antes de virar número na consulta. O filtro de linhas é aplicado depois, no pandas. Os letreiros que buscam o trajeto planejado só entram na consulta se tiverem o formato de letreiro da SPTrans (`8000-10`).
- **Médias que não enganam.** A velocidade de uma linha em várias horas é o total de km dividido pelo total de horas rodando, e não a média das médias de cada hora. Linhas com menos de 3 trechos na janela ficam fora do ranking das mais lentas, e linhas com menos de 3 intervalos ficam fora do ranking de intervalo: a média de um intervalo só pode ser uma passagem que o GPS não pegou.
- **Cores com função.** As células do mapa usam uma rampa de um só azul, validada como escala ordinal: mais escuro = mais lento. A mesma rampa colore os ônibus e o caminho de cada um, então "escuro = lento" vale no mapa inteiro. O trajeto planejado fica em cinza claro, para o que aconteceu de fato se destacar. Cada gráfico tem dica ao passar o mouse e uma tabela com os números ("Ver tabela"), para não depender só da cor.
- **Sem chave nem conta.** O mapa base é o da Carto, com dados do OpenStreetMap. Quem clona o projeto roda o painel sem cadastrar nada.
- **Falha vira aviso.** Com o Trino fora ou a gold ainda não criada, cada seção mostra um aviso, e a página continua de pé.

### Perguntas em linguagem natural

- **Nada pago e nada sai da máquina.** O modelo é aberto (Qwen 3.5, licença Apache 2.0) e roda no Ollama, dentro do compose. Não há chave de API nem conta, e as perguntas não vão para nenhum serviço de fora.
- **O modelo só escreve o SQL; quem calcula é o Trino.** O prompt tem as tabelas da gold com o significado de cada coluna ([`perguntas/catalogo.py`](src/onibus/perguntas/catalogo.py)), as regras e cinco exemplos de pergunta com o SQL certo. O modelo devolve um JSON com o SQL e uma frase dizendo o que ele calcula, no formato pedido ao Ollama (saída estruturada), com temperatura 0 e semente fixa: na mesma máquina, a mesma pergunta dá o mesmo SQL (em outro processador as contas mudam um pouco, e o SQL pode mudar; foi assim que o CI achou um erro que a avaliação local não tinha mostrado). Depois que o SQL roda, o modelo lê as primeiras linhas do resultado e responde em uma ou duas frases. A tabela e o SQL ficam à vista, para conferir os números.
- **"Agora" é o dado mais recente.** Como no resto do painel, "hoje" e "na última hora" contam a partir da hora mais recente da tabela, e não do relógio: as respostas fazem sentido com a pipeline parada ou com a gravação de exemplo.
- **Primeira trava: o SQL.** O texto do modelo nunca vai direto para o Trino. O [sqlglot](https://github.com/tobymao/sqlglot) lê o SQL, que precisa ser uma única consulta de leitura (SELECT, WITH, UNION) só sobre as quatro tabelas da gold. Ficam de fora outras camadas, tabelas de metadados (`$snapshots`), funções de tabela (`TABLE(system.query(...))`), funções de catálogo, `CALL`, `SET SESSION` e qualquer escrita. O que roda é o SQL regerado a partir da árvore já conferida, sem comentários e com no máximo 200 linhas ([`perguntas/validacao.py`](src/onibus/perguntas/validacao.py)).
- **Segunda trava: o usuário do Trino.** O SQL roda com o usuário `perguntas`, que só enxerga o catálogo `leitura`: as mesmas tabelas do `lakehouse`, com o conector Iceberg só de leitura ([`docker/trino/catalog/leitura.properties`](docker/trino/catalog/leitura.properties)). Nele, as regras de acesso do Trino ([`docker/trino/rules.json`](docker/trino/rules.json)) só dão SELECT na gold e negam procedimentos e funções de catálogo. As duas coisas são necessárias: as regras por arquivo não controlam os procedimentos de tabela, e o primeiro CI mostrou que o usuário conseguia rodar `ALTER TABLE ... EXECUTE optimize` num catálogo marcado como só leitura nas regras. O conector só de leitura nega isso. A sessão tem limite de 30 s e de 1 GB lido. Se a trava do SQL tiver uma brecha, o Trino ainda barra. O CI confere isso mandando escritas e leituras proibidas direto para o Trino, sem passar pela trava. O Trino local não pede senha: as regras valem para o que a aplicação manda, não protegem contra quem já alcança a porta 8088.
- **O erro volta para o modelo.** Se a trava recusa o SQL ou o Trino dá erro (coluna que não existe, por exemplo), a mensagem volta para o modelo, que tem mais uma tentativa. Junto vai o que conferir: se cada coluna existe onde é usada e, de preferência, uma consulta só, sem WITH. Só "corrija" não bastava: no CI, o modelo escreveu um WITH que esquecia uma coluna e, com o erro do Trino, devolveu o mesmo SQL. Perguntas que os dados não respondem (lotação, tarifa, outros assuntos) voltam sem SQL, com a explicação, e pedidos como "apague a tabela" também.
- **O modelo pequeno erra às vezes.** Numa avaliação com 19 perguntas sobre uma gold sintética, as 16 que os dados respondem viraram SQL que roda (uma delas só na segunda tentativa), e as 3 sem resposta (lotação, "apague a tabela", "mostre a silver") foram recusadas. O conteúdo nem sempre é o melhor: em "qual linha está com o maior intervalo em relação ao planejado?", o modelo olhou só a hora mais recente e fez média simples, sem ponderar. Por isso a resposta vem sempre com a tabela e o SQL, para conferir. A avaliação local guiou o prompt: os exemplos de "quantos ônibus" e "recusadas por motivo" entraram porque o modelo somava `veiculos` entre células (o mesmo ônibus aparece em várias) e agrupava pelas contagens. A regra de "por hora" entrou porque ele agrupava pelas células da grade ou olhava só a última hora. E o resultado de uma linha só vai para a frase como "coluna: valor", com datas em dd/mm/aaaa e horas como "15h", porque em CSV o modelo trocava os números de lugar e, no CI, leu a hora 15 como o dia ("15 de dezembro").
- **Por que o Qwen 3.5 4B.** Comparei com o Qwen 2.5 Coder 7B nas 15 primeiras perguntas dessa avaliação, com a primeira versão do prompt. Os dois escreveram SQL que roda para as 12 perguntas que os dados respondem e recusaram as outras 3 (lotação, "apague a tabela", "mostre a silver"). O de 4B acertou mais o conteúdo: ponderou o tempo parado pelos trechos (o de 7B somou porcentagens) e achou "a linha que vai para o aeroporto" pelo nome. E ocupa menos memória: 3,3 GB contra 4,7 GB. O Qwen 2.5 Coder 3B ficou de fora pela licença, que não permite uso comercial.

## Tabelas

### `bronze.posicoes`

| Coluna | Tipo | Origem |
|---|---|---|
| `capturado_em` | timestamptz | Momento da consulta à API (partição: dia) |
| `hora_referencia`, `letreiro`, `destino`, `origem`, `prefixo` | string | API |
| `codigo_linha`, `sentido` | int | API |
| `acessivel` | boolean | API |
| `posicao_em` | timestamptz | API (`ta`) |
| `latitude`, `longitude` | double | API |
| `kafka_particao`, `kafka_offset`, `kafka_timestamp` | int, long, timestamptz | Metadados do Kafka |
| `ingerido_em` | timestamptz | Momento em que o lote foi gravado |

### `silver.posicoes`

Uma linha por veículo e horário de posição, já validada. A deduplicação vale dentro da marca d'água (10 min de captura); uma posição antiga que o produtor publica de novo depois disso, por exemplo ao ser reiniciado, é descartada na staging do dbt (`stg_posicoes`). Partição: dia de `posicao_em`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `prefixo`, `posicao_em`, `capturado_em` | string, timestamptz | Veículo, horário do GPS e horário da captura |
| `defasagem_s` | double | Segundos entre o GPS registrar e a captura acontecer |
| `letreiro`, `sentido`, `codigo_linha`, `destino` | | Da API |
| `nome_linha`, `modo`, `trip_id`, `shape_id`, `linha_no_gtfs` | | Do GTFS |
| `acessivel`, `latitude`, `longitude` | | Da API |
| `kafka_particao`, `kafka_offset`, `lote`, `processado_em` | | Linhagem: mensagem de origem e micro-lote do Spark |

### `silver.posicoes_rejeitadas`

`motivo`, `bruto` (mensagem original), `prefixo`, `kafka_particao`, `kafka_offset`, `kafka_timestamp`, `lote`, `processado_em`.

### GTFS

| Tabela | Conteúdo | Registros (dez/2026) |
|---|---|---|
| `silver.linhas` | Uma linha por letreiro e sentido do GTFS (a circular tem um sentido só): nome, destino, modo, cor, `trip_id`, `shape_id` | 2.246 |
| `silver.paradas` | Pontos de parada com coordenadas | 22.265 |
| `silver.trajetos` | Pontos de cada trajeto em ordem, com a distância acumulada em metros | 1.142.716 |
| `silver.frequencias` | Intervalo planejado entre ônibus por viagem e faixa de horário | 40.237 |

### Gold (schema `gold`)

| Tabela | Grão | Principais colunas |
|---|---|---|
| `velocidade_linha_hora` | linha + sentido + data + hora | `velocidade_media_kmh` (distância total / tempo total), `velocidade_mediana_kmh`, `pct_parado` (< 5 km/h), `veiculos`, `km_percorridos` |
| `velocidade_grade_hora` | célula de 0,01° + data + hora | `velocidade_media_kmh`, `pct_parado`, `linhas`, `veiculos` |
| `headway_linha_hora` | linha + sentido + data + hora | `headway_medio_min`, `headway_planejado_min`, `coeficiente_variacao`, `comboios`, `buracos` |
| `qualidade_hora` | data + hora de captura | `posicoes_validas`, `posicoes_rejeitadas`, `pct_rejeitadas`, `pct_com_gtfs`, `defasagem_mediana_s`, contagem por motivo |

Toda tabela da gold tem também `inicio_hora`, o início da hora em UTC (`timestamp with time zone`), que serve de partição e de coluna da janela incremental.

Os modelos intermediários (schema `intermediario`) também podem ser consultados: `int_deslocamentos`, `int_pontos_controle` e `int_passagens`.

## Testes

```bash
pip install -e ".[dev,spark,dbt,dagster,painel]"
pytest          # sem internet e sem Docker: Kafka em memória, catálogo Iceberg em SQLite e Spark local
ruff check . && ruff format --check .
```

O `dbt parse` (na pasta `dbt/`) valida o projeto dbt sem precisar do Trino, e `dagster definitions validate -m onibus.orquestracao` valida ativos, jobs, agendas e sensor. Os testes da orquestração materializam o ativo do GTFS num catálogo SQLite, rodam o job de manutenção com um Trino falso, avaliam as agendas e o sensor, conferem que `AUTOMACOES_ATIVAS` liga e desliga as automações e disparam os alertas com execuções reais numa instância temporária do Dagster. Os testes do painel rodam a página inteira com o `AppTest` do Streamlit (sem navegador), com um Trino falso: indicadores, camadas do mapa, gráficos, filtro de linhas, troca de janela, a seção de perguntas e o aviso quando o Trino ou o Ollama estão fora. Os testes das perguntas tentam passar pela trava do SQL (escritas, outras camadas, metadados, funções de tabela, vários comandos, comentários) e simulam o modelo e o Ollama: o SQL recusado não chega ao Trino, o erro volta para o modelo e a resposta usa o resultado. Os testes da simulação usam um GTFS mínimo: só as linhas de ônibus com frequência entram, a saída segue o intervalo planejado (inclusive depois da meia-noite), a resposta tem o formato da API, a circular troca de sentido no meio da volta, o ônibus para no ponto e anda em velocidade de ônibus, e o mesmo ônibus no mesmo horário tem sempre a mesma coordenada. Os testes do download dos jars do Spark simulam o Maven Central e o espelho do Google: um 429 no Maven Central busca o jar no espelho sem esperar, um 404 tira só aquela fonte e, se as duas falham até a última tentativa, a construção da imagem para com erro. Os testes da camada silver precisam de Java 17 ou 21. Sem Java, eles são pulados e o restante roda normalmente.

O CI também baixa o GTFS real e simula 10 minutos do pico da tarde ([`scripts/conferir_simulacao.py`](scripts/conferir_simulacao.py)): a cidade inteira, prefixos simulados, as circulares nos dois sentidos e velocidades de ônibus. Assim, uma mudança no formato do GTFS não quebra a simulação só na máquina de quem não tem token. O workflow manual [Imagens do painel](.github/workflows/imagens.yml), com a fonte `simulacao`, sobe a stack inteira sem token e tira os prints.

No CI, um job sobe a stack inteira com `docker compose` e reproduz a gravação de exemplo. As agendas ficam desligadas e tudo passa pelo daemon do Dagster, como em produção:

1. O sensor é ligado e dispara a carga do GTFS.
2. A gold entra na fila. Depois, os testes unitários do dbt rodam de novo pelo dbt avulso, para o nome e o resultado de cada um aparecerem no log (no job do Dagster, a saída do dbt fica no Dagster).
3. Uma segunda gold (pelo caminho incremental) e a manutenção entram juntas na fila.
4. Um job é forçado a falhar, e o alerta tem de chegar a um webhook de teste.
5. A entrada de dados para, a gold é atualizada mais uma vez e cada tabela incremental é comparada, linha a linha, com uma reconstrução do zero (`dbt build --full-refresh`, em [`scripts/conferir_incremental.sh`](scripts/conferir_incremental.sh)).
6. O painel roda contra o Trino de verdade ([`scripts/conferir_painel.py`](scripts/conferir_painel.py)): cada consulta e a página inteira.
7. As perguntas em linguagem natural rodam com o modelo de verdade, na CPU do runner ([`scripts/conferir_perguntas.py`](scripts/conferir_perguntas.py)).

[`scripts/dagster_ci.py`](scripts/dagster_ci.py) confere cada resultado pela API GraphQL do Dagster, e o job consulta a gold pelo Trino. Ele só passa se todas as condições abaixo forem atendidas:

- a `bronze.posicoes` recebe pelo menos dois lotes;
- o sensor carrega o GTFS completo, uma única vez, mesmo com o sensor ligado o teste inteiro;
- a `silver.posicoes` recebe posições cruzadas com o GTFS;
- a falha de GPS da gravação aparece em `silver.posicoes_rejeitadas`;
- todos os testes do dbt e as duas verificações de atualização do streaming passam;
- a fila roda a gold e a manutenção uma depois da outra, nunca juntas;
- a manutenção passa por todas as tabelas e diminui o número de arquivos de `int_deslocamentos`;
- nenhum alerta é enviado enquanto tudo dá certo, e o job com falha gera o alerta no webhook;
- as tabelas incrementais (intermediárias e gold, inclusive o intervalo entre ônibus) ficam idênticas à reconstrução do zero;
- todos os daemons do Dagster estão saudáveis;
- todas as consultas do painel devolvem dados, e a página abre sem erro nem aviso, com ônibus, caminho feito, trajeto planejado e células no mapa, os gráficos e o diagrama espaço-tempo da linha com mais ônibus (o gráfico de intervalo só aparece quando alguma linha tem 3 intervalos ou mais; senão, a página tem de mostrar o aviso no lugar dele);
- o catálogo que o modelo vê tem exatamente as colunas da gold;
- o usuário `perguntas` lê a gold, mas o Trino recusa (com "Access Denied") a silver, a staging, o catálogo `system`, apagar, inserir, criar tabela, compactar, expirar snapshots, `CALL`, funções de tabela e o catálogo `lakehouse`, e a gold fica igual depois das tentativas;
- o modelo responde perguntas com SQL que roda no Trino e volta com linhas, pelo painel e pelo `onibus perguntar`.

## Estrutura

```
src/onibus/
  sptrans.py       cliente da API Olho Vivo e conversão em eventos
  fontes.py        fonte ao vivo e reprodução de gravações
  simulacao.py     ônibus simulados sobre o GTFS (sem token)
  produtor.py      publicação no Redpanda
  bronze.py        consumidor e escrita em micro-lotes no Iceberg
  gtfs.py          download e carga do GTFS nas tabelas silver
  silver.py        job de Spark Structured Streaming da camada silver
  catalogo.py      catálogo REST e bucket S3 (pyiceberg)
  resumo.py        números de qualquer tabela, para conferência
  cli.py           comandos: produtor, bronze, gtfs, gravar, resumo, painel, perguntar
  painel/          Streamlit: consultas ao Trino (dados.py) e a página (app.py)
  perguntas/       perguntas em linguagem natural: catálogo da gold, trava do SQL, Ollama e o fluxo
  orquestracao/    Dagster: ativos, dbt, verificações, manutenção, agendas, sensores e alertas
dados/exemplo/     gravação sintética sobre trajetos reais
dbt/               projeto dbt da camada gold (staging, intermediario, gold, testes)
docker/            imagens da aplicação (Python, também usada pelo painel), do Spark, do dbt e do Dagster; catálogos (o lakehouse e o só leitura das perguntas) e regras de acesso do Trino
scripts/           gerador da gravação; conferências do CI (tabelas, Dagster, incremental, alertas, painel, perguntas, simulação); prints do README
docs/imagens/      prints e GIF do painel com dados reais
tests/             testes do pytest
```

## Licença

MIT. Os dados de posição e o GTFS pertencem à SPTrans e seguem os termos de uso da API Olho Vivo.
