# Ônibus de SP em tempo real: um lakehouse de streaming

[![CI](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/gbcode98/onibus-sp-lakehouse/actions/workflows/ci.yml)

Lakehouse de streaming feito com ferramentas open source. Ele recebe a posição GPS dos ônibus da cidade de São Paulo, enviada pela API pública **Olho Vivo** da SPTrans. Um produtor consulta a API a cada 30 segundos e publica um evento por veículo no **Redpanda** (compatível com Kafka). Um consumidor grava esses eventos em micro-lotes numa tabela **Apache Iceberg**, com o arquivo guardado num object storage S3 (**RustFS**) e registrado num **catálogo REST**.

O objetivo final é responder, quase em tempo real, perguntas como:

- Qual a velocidade média dos ônibus em cada corredor, por faixa de horário?
- Quais linhas acumulam mais atraso no pico?
- Onde os ônibus andam em comboio (vários da mesma linha colados) e onde há buracos de horário?

## Etapas do projeto

O projeto é construído em etapas, e cada uma vira um pull request.

| Etapa | Conteúdo | Situação |
|---|---|---|
| 1. Ingestão | Produtor da API, Redpanda, camada **bronze** em Iceberg, CI ponta a ponta | ✅ pronta |
| 2. Silver em streaming | Spark Structured Streaming: deduplicação, marca d'água para eventos atrasados, enriquecimento com o GTFS (linhas, paradas e trajetos) | 🔜 |
| 3. Gold | dbt + Trino: velocidade por trecho, intervalo entre ônibus (*headway*), atrasos; testes de qualidade | 🔜 |
| 4. Orquestração | Dagster para os jobs batch (GTFS, compactação do Iceberg, dbt) | 🔜 |
| 5. Painel e consulta | Mapa ao vivo e perguntas em linguagem natural sobre a camada gold | 🔜 |

## Arquitetura (etapa 1)

```mermaid
flowchart LR
    API["API Olho Vivo<br/>GET /Posicao<br/>(todos os ônibus)"]
    GRAV["Gravação .jsonl<br/>(reprodução sem token)"]
    P["Produtor Python<br/>1 evento por veículo<br/>chave = prefixo"]
    subgraph rp["Redpanda (Kafka)"]
        T[["tópico<br/>onibus.posicoes<br/>3 partições"]]
    end
    C["Consumidor bronze<br/>micro-lotes<br/>pelo menos uma vez"]
    subgraph lh["Lakehouse"]
        REST{{"Catálogo<br/>Iceberg REST"}}
        S3[("RustFS (S3)<br/>Parquet + metadados")]
    end
    API --> P
    GRAV -.-> P
    P --> T --> C
    C -- "append" --> REST
    C -- "Parquet zstd" --> S3
    REST --- S3
```

| Peça | Ferramenta | Papel |
|---|---|---|
| Mensageria | [Redpanda](https://redpanda.com) 26.3 + Console | Broker compatível com Kafka, sem ZooKeeper nem JVM |
| Formato de tabela | [Apache Iceberg](https://iceberg.apache.org) | Tabela com snapshots, evolução de schema e particionamento oculto |
| Catálogo | [Iceberg REST catalog](https://github.com/apache/iceberg/tree/main/docker/iceberg-rest-fixture) 1.10 | Implementação de referência da especificação REST. Spark, Trino e pyiceberg enxergam as mesmas tabelas |
| Armazenamento | [RustFS](https://github.com/rustfs/rustfs) 1.0.7 | Object storage compatível com S3 |
| Ingestão | Python: `httpx`, `confluent-kafka`, `pyiceberg` | Cliente da API, produtor idempotente e escrita no Iceberg |
| Qualidade | pytest, ruff, GitHub Actions | Testes sem internet e teste ponta a ponta com Docker a cada push |

## Fonte de dados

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
| http://localhost:9001 | Console do RustFS: arquivos Parquet e metadados do Iceberg no bucket `lakehouse` |
| http://localhost:8181/v1/namespaces | Catálogo Iceberg REST |

Para conferir a tabela bronze:

```bash
docker compose exec bronze onibus resumo
```
```
            tabela: bronze.posicoes
         registros: 152340
          veiculos: 11873
  linhas_de_onibus: 2391
  primeira_captura: 2026-12-20T14:00:02.113000+00:00
    ultima_captura: 2026-12-20T14:12:32.540000+00:00
         snapshots: 13
```
*(números ilustrativos)*

### Sem token: a gravação de exemplo

`dados/exemplo/gravacao-sintetica.jsonl` tem 6 capturas **sintéticas** no formato exato de `GET /Posicao`, com 4 linhas e 11 ônibus fictícios. Ela serve para os testes, para o CI e para quem quiser rodar o projeto sem criar conta. Com `FONTE=gravacao`, o produtor reproduz o arquivo em loop e traz os horários para o presente.

Para ter uma gravação **real** e reproduzi-la depois:

```bash
pip install -e .
SPTRANS_TOKEN=seu-token onibus gravar --minutos 15 --saida dados/gravacoes/posicoes.jsonl.gz
# depois, no .env: FONTE=gravacao e GRAVACAO=/app/dados/gravacoes/posicoes.jsonl.gz
```

## Decisões de projeto

- **Chave da mensagem = prefixo do veículo.** Todas as posições de um ônibus caem na mesma partição e chegam em ordem. A etapa 2 depende disso para calcular a velocidade entre duas posições seguidas.
- **Deduplicação na origem.** A API devolve a *última* posição de cada veículo. Quem não transmitiu desde a consulta anterior volta repetido. O produtor só publica quando o horário da posição (`ta`) muda, o que corta o volume sem perder informação.
- **Produtor idempotente** (`enable.idempotence`). Uma nova tentativa de envio do produtor não duplica a mensagem no tópico.
- **Pelo menos uma vez no bronze.** O consumidor só confirma o offset no Kafka *depois* do commit no Iceberg. Se ele cair entre os dois commits, o lote é regravado. Cada linha guarda `kafka_particao` e `kafka_offset`, e a camada silver remove as duplicatas por essa chave.
- **Micro-lotes por tamanho ou tempo.** Gravar mensagem a mensagem criaria milhares de arquivos minúsculos. O lote fecha com 50 mil mensagens ou 60 segundos, o que vier primeiro (configurável). A compactação dos arquivos pequenos entra na etapa 4.
- **Particionamento oculto por dia** (`day(capturado_em)`). Consultas filtradas por data leem só as partições do período, sem que a tabela precise de uma coluna `dia`.
- **Catálogo REST em vez de um catálogo preso a uma ferramenta.** Spark (etapa 2) e Trino (etapa 3) vão ler e escrever as mesmas tabelas pelo mesmo catálogo.

## Tabela `bronze.posicoes`

| Coluna | Tipo | Origem |
|---|---|---|
| `capturado_em` | timestamptz | Momento da consulta à API (partição: dia) |
| `hora_referencia`, `letreiro`, `destino`, `origem`, `prefixo` | string | API |
| `codigo_linha`, `sentido` | int | API |
| `acessivel` | boolean | API |
| `posicao_em` | timestamptz | API (`ta`) |
| `latitude`, `longitude` | double | API |
| `kafka_particao`, `kafka_offset`, `kafka_timestamp` | int, long, timestamptz | Metadados do Kafka, para deduplicação e auditoria |
| `ingerido_em` | timestamptz | Momento em que o lote foi gravado |

## Testes

```bash
pip install -e ".[dev]"
pytest          # sem internet e sem Docker: Kafka em memória e catálogo Iceberg em SQLite
ruff check . && ruff format --check .
```

No CI, além do lint e dos testes, um job sobe a stack inteira com `docker compose`, reproduz a gravação de exemplo e espera a tabela `bronze.posicoes` receber pelo menos dois lotes.

## Estrutura

```
src/onibus/
  sptrans.py    cliente da API Olho Vivo e conversão em eventos
  fontes.py     fonte ao vivo e reprodução de gravações
  produtor.py   publicação no Redpanda
  bronze.py     consumidor e escrita em micro-lotes no Iceberg
  catalogo.py   catálogo REST, bucket S3 e novas tentativas enquanto os serviços sobem
  cli.py        comandos: produtor, bronze, gravar, resumo
dados/exemplo/  gravação sintética para testes e demonstração
docker/         imagem da aplicação
tests/          testes do pytest
```

## Licença

MIT. Os dados de posição pertencem à SPTrans e seguem os termos de uso da API Olho Vivo.
