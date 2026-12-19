# Ônibus de SP em tempo real: um lakehouse de streaming

[![CI](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml)

Lakehouse de streaming feito com ferramentas open source. Ele recebe a posição GPS dos ônibus da cidade de São Paulo, enviada pela API pública **Olho Vivo** da SPTrans:

1. Um produtor consulta a API a cada 30 segundos e publica um evento por veículo no **Redpanda** (compatível com Kafka).
2. Um consumidor grava os eventos como chegaram na camada **bronze**, em micro-lotes numa tabela **Apache Iceberg**.
3. Um job de **Spark Structured Streaming** lê o mesmo tópico e monta a camada **silver**. Ele remove duplicatas, separa as posições com problema e cruza cada posição com o **GTFS** da SPTrans (nome da linha, viagem e trajeto oficial).

As tabelas ficam num object storage S3 (**RustFS**) e são registradas num **catálogo Iceberg REST**, que o Python e o Spark compartilham.

O objetivo final é responder, quase em tempo real, perguntas como:

- Qual a velocidade média dos ônibus em cada corredor, por faixa de horário?
- Quais linhas acumulam mais atraso no pico?
- Onde os ônibus andam em comboio (vários da mesma linha colados) e onde há buracos de horário?

## Etapas do projeto

O projeto é construído em etapas, e cada uma vira um pull request.

| Etapa | Conteúdo | Situação |
|---|---|---|
| 1. Ingestão | Produtor da API, Redpanda, camada **bronze** em Iceberg, CI ponta a ponta | ✅ pronta |
| 2. Silver em streaming | Spark Structured Streaming: deduplicação com marca d'água, regras de qualidade com quarentena, enriquecimento com o GTFS (linhas, paradas, trajetos e frequências) | ✅ pronta |
| 3. Gold | dbt + Trino: velocidade por trecho, intervalo entre ônibus (*headway*) comparado ao planejado, atrasos; testes de qualidade | 🔜 |
| 4. Orquestração | Dagster: GTFS diário, compactação e expiração de snapshots do Iceberg, dbt | 🔜 |
| 5. Painel e consulta | Mapa ao vivo e perguntas em linguagem natural sobre a camada gold | 🔜 |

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
    G["onibus gtfs<br/>Python"]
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
```

| Peça | Ferramenta | Papel |
|---|---|---|
| Mensageria | [Redpanda](https://redpanda.com) 26.3 + Console | Broker compatível com Kafka, sem ZooKeeper nem JVM |
| Processamento em streaming | [Apache Spark](https://spark.apache.org) 4.1 (Structured Streaming) | Camada silver: marca d'água, `dropDuplicatesWithinWatermark`, `foreachBatch` idempotente |
| Formato de tabela | [Apache Iceberg](https://iceberg.apache.org) 1.12 | Tabelas com snapshots, particionamento oculto e metadados consultáveis |
| Catálogo | [Iceberg REST catalog](https://github.com/apache/iceberg/tree/main/docker/iceberg-rest-fixture) 1.10 | Implementação de referência da especificação REST. pyiceberg e Spark enxergam as mesmas tabelas |
| Armazenamento | [RustFS](https://github.com/rustfs/rustfs) 1.0.7 | Object storage compatível com S3 |
| Ingestão | Python: `httpx`, `confluent-kafka`, `pyiceberg`, `pyarrow` | Cliente da API, produtor idempotente, bronze e carga do GTFS |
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

## Como rodar

Você precisa do Docker com Compose.

```bash
cp .env.example .env
# Com token: coloque SPTRANS_TOKEN=... no .env
# Sem token: troque para FONTE=gravacao (usa a gravação de exemplo)
docker compose up -d --build
```

| Endereço | O que é |
|---|---|
| http://localhost:8080 | Redpanda Console: tópico, partições e mensagens chegando |
| http://localhost:4040 | Spark UI. A aba *Structured Streaming* mostra a vazão, a duração dos lotes e a marca d'água |
| http://localhost:9001 | Console do RustFS: arquivos Parquet e metadados do Iceberg no bucket `lakehouse` |
| http://localhost:8181/v1/namespaces | Catálogo Iceberg REST |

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
  linhas_de_onibus: 2380
  primeira_captura: 2026-12-20T14:00:02.113000+00:00
    ultima_captura: 2026-12-20T14:12:32.540000+00:00
          com_gtfs: 147511
```
*(números ilustrativos)*

### Sem token: a gravação de exemplo

`dados/exemplo/gravacao-sintetica.jsonl` tem 6 capturas no formato exato de `GET /Posicao`. As **linhas e os trajetos são reais**: 8000-10 nos dois sentidos, 875A-10 e 917H-10, tirados do GTFS. Os **11 ônibus, os horários e os códigos internos são inventados**. Cada ônibus anda cerca de 150 m por captura sobre o trajeto oficial. Um ônibus de cada linha com três ou mais veículos só transmite a cada duas capturas, para exercitar a deduplicação, e um deles manda uma vez a coordenada 0,0, uma falha de GPS. O arquivo é gerado por [`scripts/gerar_gravacao_sintetica.py`](scripts/gerar_gravacao_sintetica.py).

Com `FONTE=gravacao`, o produtor reproduz o arquivo em loop e traz os horários para o presente. É assim que o CI roda.

Para ter uma gravação **real** e reproduzi-la depois:

```bash
pip install -e .
SPTRANS_TOKEN=seu-token onibus gravar --minutos 15 --saida dados/gravacoes/posicoes.jsonl.gz
# depois, no .env: FONTE=gravacao e GRAVACAO=/app/dados/gravacoes/posicoes.jsonl.gz
```

## Decisões de projeto

### Ingestão e bronze

- **Chave da mensagem = prefixo do veículo.** Todas as posições de um ônibus caem na mesma partição e chegam em ordem.
- **Deduplicação na origem.** A API devolve a *última* posição de cada veículo. Quem não transmitiu desde a consulta anterior volta repetido. O produtor só publica quando o horário da posição (`ta`) muda.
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

Uma linha por veículo e horário de posição, já validada. Partição: dia de `posicao_em`.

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
| `silver.linhas` | Uma linha por letreiro e sentido: nome, destino, modo, cor, `trip_id`, `shape_id` | 2.246 |
| `silver.paradas` | Pontos de parada com coordenadas | 22.265 |
| `silver.trajetos` | Pontos de cada trajeto em ordem, com a distância acumulada em metros | 1.142.716 |
| `silver.frequencias` | Intervalo planejado entre ônibus por viagem e faixa de horário | 40.237 |

## Testes

```bash
pip install -e ".[dev,spark]"
pytest          # sem internet e sem Docker: Kafka em memória, catálogo Iceberg em SQLite e Spark local
ruff check . && ruff format --check .
```

Os testes da camada silver precisam de Java 17 ou 21. Sem Java, eles são pulados e o restante roda normalmente.

No CI, um job sobe a stack inteira com `docker compose` e reproduz a gravação de exemplo. Ele só passa se as quatro condições abaixo forem atendidas:

- a `bronze.posicoes` recebe pelo menos dois lotes;
- o GTFS completo é carregado;
- a `silver.posicoes` recebe posições cruzadas com o GTFS;
- a falha de GPS da gravação aparece em `silver.posicoes_rejeitadas`.

## Estrutura

```
src/onibus/
  sptrans.py       cliente da API Olho Vivo e conversão em eventos
  fontes.py        fonte ao vivo e reprodução de gravações
  produtor.py      publicação no Redpanda
  bronze.py        consumidor e escrita em micro-lotes no Iceberg
  gtfs.py          download e carga do GTFS nas tabelas silver
  silver.py        job de Spark Structured Streaming da camada silver
  catalogo.py      catálogo REST e bucket S3 (pyiceberg)
  resumo.py        números de qualquer tabela, para conferência
  cli.py           comandos: produtor, bronze, gtfs, gravar, resumo
dados/exemplo/     gravação sintética sobre trajetos reais
docker/            imagens da aplicação (Python) e do Spark
scripts/           gerador da gravação e espera de tabelas no CI
tests/             testes do pytest
```

## Licença

MIT. Os dados de posição e o GTFS pertencem à SPTrans e seguem os termos de uso da API Olho Vivo.
