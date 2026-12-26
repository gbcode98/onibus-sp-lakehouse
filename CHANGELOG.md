# Histórico de versões

## 1.0.0 (2026-12-25)

Primeira versão completa: as seis etapas do projeto estão prontas e testadas, com dados reais da API Olho Vivo e sem token, com ônibus simulados.

### As seis etapas

1. **Ingestão.** Um produtor consulta a API a cada 30 s e publica um evento por veículo no Redpanda. Um consumidor grava a camada bronze em Iceberg, em micro-lotes. (versão inicial)
2. **Silver em streaming.** O Spark Structured Streaming remove duplicatas com marca d'água e separa as posições com problema numa quarentena. Também liga cada posição à linha, à viagem e ao trajeto do GTFS. ([#1](https://github.com/gbcode98/onibus-sp-lakehouse/pull/1))
3. **Gold.** Modelos dbt no Trino calculam a velocidade por linha e por região, o intervalo entre ônibus comparado ao planejado (com comboios e buracos) e a saúde dos dados. Tudo é incremental, por janela de reprocessamento. ([#2](https://github.com/gbcode98/onibus-sp-lakehouse/pull/2), [#4](https://github.com/gbcode98/onibus-sp-lakehouse/pull/4))
4. **Orquestração.** O Dagster carrega o GTFS todo dia, atualiza a gold a cada 15 min, avisa quando o streaming para ou um job falha e faz a manutenção das tabelas Iceberg. ([#3](https://github.com/gbcode98/onibus-sp-lakehouse/pull/3), [#4](https://github.com/gbcode98/onibus-sp-lakehouse/pull/4))
5. **Painel.** Em Streamlit, mostra:
   - o mapa ao vivo, com o caminho dos últimos 10 min de cada ônibus e o trajeto planejado;
   - o diagrama espaço-tempo da linha;
   - a velocidade por região e as linhas mais lentas;
   - o intervalo entre ônibus e a saúde dos dados.

   ([#5](https://github.com/gbcode98/onibus-sp-lakehouse/pull/5), [#6](https://github.com/gbcode98/onibus-sp-lakehouse/pull/6))
6. **Perguntas em linguagem natural.** Um modelo aberto, rodando localmente pelo Ollama, escreve o SQL sobre a gold. O sqlglot confere o SQL antes de ele rodar, e o usuário do Trino só pode ler a gold. ([#10](https://github.com/gbcode98/onibus-sp-lakehouse/pull/10))

### Revisão geral

- **Ingestão mais robusta.** O token não aparece no log. O produtor só marca uma posição como enviada quando o Kafka confirma a entrega. Uma mensagem com formato estranho não derruba o lote. ([#7](https://github.com/gbcode98/onibus-sp-lakehouse/pull/7))
- **Troca atômica da janela incremental.** A janela é trocada num `MERGE` só, com um commit no Iceberg, então o painel nunca lê a janela vazia. ([#8](https://github.com/gbcode98/onibus-sp-lakehouse/pull/8))
- **Custo que não cresce com o histórico.** Os testes de dados olham os últimos 2 dias, o `optimize` compacta só as partições recentes e a leitura é feita em lotes. ([#9](https://github.com/gbcode98/onibus-sp-lakehouse/pull/9))

### Correções que os dados reais mostraram

- **Ônibus fora de operação e espera no fim da linha** saem da velocidade. As "linhas mais lentas" eram ônibus parados a menos de 1 km/h. ([#11](https://github.com/gbcode98/onibus-sp-lakehouse/pull/11))
- **Passagem pelo ponto de controle**, que é a base do intervalo entre ônibus:
  - a passagem interpolada entre duas posições ([#8](https://github.com/gbcode98/onibus-sp-lakehouse/pull/8));
  - a linha circular, que a API divide em dois sentidos ([#12](https://github.com/gbcode98/onibus-sp-lakehouse/pull/12));
  - o salto de GPS para o terminal ([#12](https://github.com/gbcode98/onibus-sp-lakehouse/pull/12));
  - o GPS mudo com o ônibus parado no ponto ([#14](https://github.com/gbcode98/onibus-sp-lakehouse/pull/14)).
- **Painel no README** com prints e GIF tirados com dados reais. ([#11](https://github.com/gbcode98/onibus-sp-lakehouse/pull/11))

### Começo rápido sem token

- Sem token da API, o produtor gera ônibus simulados sobre o GTFS real da cidade inteira, e o painel avisa que os dados são simulados. Se não conseguir baixar o GTFS, ele usa a gravação de exemplo. ([#13](https://github.com/gbcode98/onibus-sp-lakehouse/pull/13))

### Testes

Cada PR passou pelo CI com a stack inteira: Docker, Redpanda, Spark, Iceberg, Trino, dbt, Dagster, Streamlit e Ollama. O CI roda:

- os testes do pytest;
- os testes unitários e de dados do dbt;
- a comparação do incremental com a reconstrução do zero;
- as conferências do painel, das perguntas e da simulação.
