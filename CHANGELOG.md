# Histórico de versões

## 1.0.2 (2026-12-28)

Só testes, CI e a construção da imagem do Spark: o pipeline em si não muda.

- **Testes unitários do dbt um a um no log do CI.** O job do Dagster já rodava todos dentro do `dbt build`, mas a saída do dbt ficava no Dagster e só aparecia no log do CI quando algo falhava. Uma etapa nova roda os testes pelo dbt avulso, logo depois da gold.
- **Testes que dependiam da hora.** O teste do produtor sem token simulava com o relógio de verdade, e o GTFS do teste só tem viagens das 4h às 26h: de madrugada em São Paulo a frota ficava vazia e o teste falhava. Agora a simulação roda ao meio-dia. O teste do sensor do GTFS aceita a hora de antes ou de depois da chamada, caso a hora vire no meio.
- **Jars do Spark também pelo espelho do Google.** O Maven Central limita os runners do CI com HTTP 429, e uma vez as 8 tentativas do mesmo jar esgotaram e derrubaram o CI. Agora, quando o Maven Central falha, o jar vem na mesma tentativa do espelho gratuito do Maven Central mantido pelo Google (os arquivos são os mesmos: o SHA-1 dos 6 jars confere com o do Maven Central). Só se as duas fontes falharem o script espera e tenta de novo; um 404 tira só aquela fonte. Testes novos cobrem cada caso.

## 1.0.1 (2026-12-26)

Correções de uma revisão final do projeto inteiro. Nenhuma é de segurança: são casos de borda que o CI não exercitava.

### Orquestração

- **Execução órfã não trava mais a gold.** Se o Docker parasse no meio de uma atualização, a execução ficava "rodando" para sempre: a agenda pulava todas as vezes seguintes e a manutenção esperava na fila, sem alerta. Agora o monitoramento de execuções do Dagster a marca como falha depois do tempo máximo (30 min para a gold, 2 h para os outros jobs), e o alerta sai.
- A URL do webhook de alertas, que é um segredo, não vai mais para o log quando o webhook dá erro.
- A saída das execuções (stdout/stderr do dbt) aparece na UI do Dagster: o webserver e o daemon dividem o mesmo volume.
- O README diz como rodar a gold na hora respeitando uma escrita por vez: o botão *Materialize* de um ativo não passa pelo limite.

### Passagens e intervalo entre ônibus

- **Passagem duplicada no incremental.** Um ônibus parado no ponto de controle por mais de umas 4 h ganhava uma segunda passagem. Agora as posições dele desde a passagem gravada mostram se ele saiu do raio.
- **Partida no incremental.** A passagem anterior do ônibus, já gravada antes da janela, limita a partida como na reconstrução do zero.
- Sem intervalo planejado na hora, comboio e buraco ficam sem dado, e não zero.
- Na linha circular, o mínimo de 500 m andando na hora é contado em cada sentido da API.
- Um `dbt build --full-refresh` não recria mais os pontos de controle, que guardam os trajetos que saíram do GTFS.

### Ingestão

- **Posição repetida.** O produtor compara a posição por prefixo e linha: dois ônibus de mesmo prefixo alternando na API não repetem mais a posição parada de um deles. A staging do dbt também descarta a posição repetida que passa da marca d'água da silver, por exemplo com o produtor reiniciado.
- Com o Redpanda fora do ar, a mensagem espera na fila até 1 h, e não 5 min.
- A posição sem horário é publicada e vai para a quarentena com o motivo, em vez de sumir.
- Erro do servidor no login da API é falha passageira: o produtor tenta de novo no intervalo normal, sem a espera longa do token recusado.
- `onibus resumo` chama de `linhas_e_sentidos` o que conta: o código da linha é por sentido.

### Perguntas em linguagem natural e painel

- Duas colunas de mesmo nome no resultado (`SELECT v.letreiro, h.letreiro`) não derrubam mais a resposta.
- O resultado cortado no limite de 200 linhas é avisado na tela e na frase da resposta.
- Horários com fuso (`inicio_hora`, em UTC) aparecem no horário de São Paulo.
- O ônibus sem letreiro ("?") não entra mais no filtro de linhas.

### Instalação

- `dados/gravacoes/` vem no repositório: no Linux, o Docker não a cria mais como root.
- O `.env.example` avisa que a senha do Postgres do Dagster só vale na primeira subida.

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

Cada PR passou pelo CI com a stack inteira daquele momento. Na 1.0, ela tem Docker, Redpanda, Spark, Iceberg, Trino, dbt, Dagster, Streamlit e Ollama, e o CI roda:

- os testes do pytest;
- os testes unitários e de dados do dbt;
- a comparação do incremental com a reconstrução do zero;
- as conferências do painel, das perguntas e da simulação.
