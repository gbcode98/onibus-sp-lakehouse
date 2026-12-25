"""Camada silver em streaming com Spark Structured Streaming.

Lê o tópico ``onibus.posicoes`` direto do Redpanda e, a cada micro-lote:

1. interpreta o JSON e tipa os campos;
2. descarta duplicatas (mesmo veículo, mesmo horário de posição) dentro da marca d'água;
3. separa o que é válido do que não é, com o motivo da rejeição;
4. cruza as posições válidas com as linhas do GTFS (``silver.linhas``);
5. grava em ``silver.posicoes`` e ``silver.posicoes_rejeitadas`` (Iceberg).

A gravação é idempotente: cada snapshot guarda o id da consulta e o número do lote. Se o
Spark reprocessar um lote depois de uma queda, o lote já gravado é pulado.

Roda na imagem do Spark (Python 3.10, sem pyiceberg): só depende do PySpark.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from onibus import config
from onibus.retentativas import com_retentativas

log = logging.getLogger("onibus.silver")

CATALOGO = "lakehouse"
TABELA_POSICOES = f"{CATALOGO}.silver.posicoes"
TABELA_REJEITADAS = f"{CATALOGO}.silver.posicoes_rejeitadas"
TABELA_LINHAS = f"{CATALOGO}.silver.linhas"

# Região Metropolitana de São Paulo, com folga. Fora disso é falha de GPS.
LATITUDE = (-24.1, -23.1)
LONGITUDE = (-47.2, -46.1)
# Posição registrada depois da captura (relógio do GPS adiantado) ou velha demais.
TOLERANCIA_FUTURO = "INTERVAL 2 MINUTES"
LIMITE_DEFASAGEM = "INTERVAL 60 MINUTES"

ESQUEMA_EVENTO = T.StructType(
    [
        T.StructField("capturado_em", T.StringType()),
        T.StructField("hora_referencia", T.StringType()),
        T.StructField("letreiro", T.StringType()),
        T.StructField("codigo_linha", T.LongType()),
        T.StructField("sentido", T.LongType()),
        T.StructField("destino", T.StringType()),
        T.StructField("origem", T.StringType()),
        T.StructField("prefixo", T.StringType()),
        T.StructField("acessivel", T.BooleanType()),
        T.StructField("posicao_em", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
    ]
)

ESQUEMA_LINHAS = T.StructType(
    [
        T.StructField("letreiro", T.StringType()),
        T.StructField("sentido", T.IntegerType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("nome", T.StringType()),
        T.StructField("modo", T.StringType()),
        T.StructField("shape_id", T.StringType()),
    ]
)

DDL_POSICOES = f"""
CREATE TABLE IF NOT EXISTS {TABELA_POSICOES} (
    prefixo        STRING    COMMENT 'Prefixo do veículo',
    posicao_em     TIMESTAMP COMMENT 'Horário da posição no GPS (ta)',
    capturado_em   TIMESTAMP COMMENT 'Quando o produtor consultou a API',
    defasagem_s    DOUBLE    COMMENT 'capturado_em - posicao_em, em segundos',
    letreiro       STRING,
    sentido        INT       COMMENT '1 = ida, 2 = volta',
    codigo_linha   INT,
    nome_linha     STRING    COMMENT 'route_long_name do GTFS',
    destino        STRING,
    modo           STRING    COMMENT 'onibus, metro, trem (GTFS)',
    trip_id        STRING    COMMENT 'Viagem no GTFS: <letreiro>-<sentido - 1>',
    shape_id       STRING    COMMENT 'Trajeto no GTFS',
    linha_no_gtfs  BOOLEAN,
    acessivel      BOOLEAN,
    latitude       DOUBLE,
    longitude      DOUBLE,
    kafka_particao INT,
    kafka_offset   BIGINT,
    lote           BIGINT    COMMENT 'Micro-lote do Spark que gravou a linha',
    processado_em  TIMESTAMP
) USING iceberg
PARTITIONED BY (days(posicao_em))
TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')
"""

DDL_REJEITADAS = f"""
CREATE TABLE IF NOT EXISTS {TABELA_REJEITADAS} (
    motivo          STRING,
    bruto           STRING COMMENT 'Mensagem original do Kafka',
    prefixo         STRING,
    kafka_particao  INT,
    kafka_offset    BIGINT,
    kafka_timestamp TIMESTAMP,
    lote            BIGINT,
    processado_em   TIMESTAMP
) USING iceberg
PARTITIONED BY (days(processado_em))
TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')
"""


# --------------------------------------------------------------- transformações


def interpretar(kafka: DataFrame) -> DataFrame:
    """Mensagens do Kafka (key, value, partition, offset, timestamp) → colunas tipadas."""
    evento = F.from_json(F.col("value").cast("string"), ESQUEMA_EVENTO)
    df = kafka.select(
        F.col("value").cast("string").alias("bruto"),
        evento.alias("e"),
        F.col("partition").cast("int").alias("kafka_particao"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    campos_essenciais = ("prefixo", "posicao_em", "latitude", "longitude", "letreiro")
    json_valido = (
        F.col("e").isNotNull()
        & F.coalesce(*[F.col(f"e.{c}").cast("string") for c in campos_essenciais]).isNotNull()
    )

    df = df.select(
        "bruto",
        json_valido.alias("json_valido"),
        F.col("e.prefixo").alias("prefixo"),
        F.try_to_timestamp(F.col("e.posicao_em")).alias("posicao_em"),
        F.try_to_timestamp(F.col("e.capturado_em")).alias("capturado_em"),
        F.col("e.letreiro").alias("letreiro"),
        # try_cast: com o ANSI do Spark 4, um número fora do int derrubaria o lote inteiro.
        F.col("e.sentido").try_cast("int").alias("sentido"),
        F.col("e.codigo_linha").try_cast("int").alias("codigo_linha"),
        F.col("e.destino").alias("destino"),
        F.col("e.acessivel").alias("acessivel"),
        F.col("e.latitude").alias("latitude"),
        F.col("e.longitude").alias("longitude"),
        "kafka_particao",
        "kafka_offset",
        "kafka_timestamp",
    )
    return df.withColumn("chave_dedup", _chave_dedup())


def _chave_dedup() -> Column:
    """Veículo + horário da posição. Mensagem sem esses campos não é duplicata de ninguém."""
    identificada = F.col("prefixo").isNotNull() & F.col("posicao_em").isNotNull()
    return F.when(
        identificada,
        F.concat_ws("|", F.col("prefixo"), F.date_format("posicao_em", "yyyy-MM-dd'T'HH:mm:ss")),
    ).otherwise(
        F.concat_ws(
            "|",
            F.lit("kafka"),
            F.col("kafka_particao").cast("string"),
            F.col("kafka_offset").cast("string"),
        )
    )


def deduplicar(df: DataFrame, atraso_maximo: str) -> DataFrame:
    """Marca d'água sobre o horário de captura (timestamp da mensagem no Kafka).

    A captura nunca é nula e é a mesma para uma mensagem reenviada, então a marca d'água
    limita o estado da deduplicação sem descartar posições antigas de GPS: essas são
    tratadas, com motivo, em :func:`classificar`.
    """
    return df.withWatermark("kafka_timestamp", atraso_maximo).dropDuplicatesWithinWatermark(
        ["chave_dedup"]
    )


def classificar(df: DataFrame) -> DataFrame:
    """Adiciona ``motivo``: nulo se a posição é válida; senão, o primeiro problema achado."""
    lat, lon = F.col("latitude"), F.col("longitude")
    fora_da_regiao = (
        lat.isNull() | lon.isNull() | ~lat.between(*LATITUDE) | ~lon.between(*LONGITUDE)
    )
    captura = F.col("capturado_em")
    posicao = F.col("posicao_em")
    motivo = (
        F.when(~F.col("json_valido"), "json_invalido")
        .when(F.col("prefixo").isNull(), "sem_prefixo")
        .when(posicao.isNull(), "sem_horario_da_posicao")
        .when(fora_da_regiao, "coordenada_fora_da_regiao")
        .when(
            captura.isNotNull() & (posicao > captura + F.expr(TOLERANCIA_FUTURO)),
            "posicao_no_futuro",
        )
        .when(
            captura.isNotNull() & (posicao < captura - F.expr(LIMITE_DEFASAGEM)),
            "posicao_desatualizada",
        )
    )
    return df.withColumn("motivo", motivo)


def enriquecer(validas: DataFrame, linhas: DataFrame) -> DataFrame:
    """Junta nome da linha, modo, viagem e trajeto do GTFS pelo letreiro + sentido.

    Linha circular: o GTFS tem uma viagem só, cujo traçado dá a volta inteira, mas a API
    divide a volta em ida (sentido 1, primeira metade) e volta (sentido 2, segunda). Os dois
    sentidos da API ligam à viagem única; sem isso, a segunda metade da volta ficaria sem
    traçado, e o ônibus sumiria bem perto do ponto de controle, no meio do traçado.
    """
    gtfs = linhas.select(
        F.col("letreiro").alias("_letreiro"),
        F.col("sentido").alias("_sentido"),
        F.count("*").over(Window.partitionBy("letreiro")).alias("_viagens"),
        F.col("nome").alias("nome_linha"),
        "modo",
        "trip_id",
        "shape_id",
    )
    condicao = (validas["letreiro"] == gtfs["_letreiro"]) & (
        (validas["sentido"] == gtfs["_sentido"]) | (gtfs["_viagens"] == 1)
    )
    return (
        validas.join(F.broadcast(gtfs), condicao, "left")
        .drop("_letreiro", "_sentido", "_viagens")
        .withColumn("linha_no_gtfs", F.col("trip_id").isNotNull())
    )


def para_silver(df: DataFrame, lote: int) -> DataFrame:
    defasagem = (F.unix_micros("capturado_em") - F.unix_micros("posicao_em")) / F.lit(1e6)
    return df.select(
        "prefixo",
        "posicao_em",
        "capturado_em",
        defasagem.alias("defasagem_s"),
        "letreiro",
        "sentido",
        "codigo_linha",
        "nome_linha",
        "destino",
        "modo",
        "trip_id",
        "shape_id",
        "linha_no_gtfs",
        "acessivel",
        "latitude",
        "longitude",
        "kafka_particao",
        "kafka_offset",
        F.lit(lote).cast("bigint").alias("lote"),
        F.current_timestamp().alias("processado_em"),
    )


def para_rejeitadas(df: DataFrame, lote: int) -> DataFrame:
    return df.select(
        "motivo",
        "bruto",
        "prefixo",
        "kafka_particao",
        "kafka_offset",
        "kafka_timestamp",
        F.lit(lote).cast("bigint").alias("lote"),
        F.current_timestamp().alias("processado_em"),
    )


# ------------------------------------------------------------------- gravação


def carregar_linhas(spark: SparkSession) -> DataFrame:
    """Linhas do GTFS; vazio se o GTFS ainda não foi carregado (posições seguem sem ele)."""
    try:
        return spark.table(TABELA_LINHAS).select(*ESQUEMA_LINHAS.fieldNames())
    except AnalysisException:
        log.warning("%s ainda não existe; gravando sem os dados do GTFS", TABELA_LINHAS)
        return spark.createDataFrame([], ESQUEMA_LINHAS)


def ultimo_lote_gravado(spark: SparkSession, tabela: str, consulta: str) -> int | None:
    linha = spark.sql(
        f"""SELECT max(CAST(summary['onibus.lote'] AS BIGINT)) AS ultimo
            FROM {tabela}.snapshots
            WHERE summary['onibus.consulta'] = '{consulta}'"""
    ).first()
    return None if linha is None else linha["ultimo"]


class ProcessadorDeLotes:
    """Função do ``foreachBatch``: classifica, enriquece e grava cada micro-lote."""

    def __init__(self, spark: SparkSession, checkpoint: str) -> None:
        self._spark = spark
        self._checkpoint = checkpoint
        self._consulta: str | None = None

    @property
    def consulta(self) -> str:
        # O Spark grava o id da consulta em <checkpoint>/metadata antes do primeiro lote;
        # ele se mantém enquanto o checkpoint existir.
        if self._consulta is None:
            metadata = Path(self._checkpoint) / "metadata"
            self._consulta = json.loads(metadata.read_text().splitlines()[0])["id"]
        return self._consulta

    def __call__(self, lote_df: DataFrame, lote: int) -> None:
        lote_df.persist()
        try:
            classificados = classificar(lote_df)
            validas = classificados.filter(F.col("motivo").isNull())
            rejeitadas = classificados.filter(F.col("motivo").isNotNull())
            gravadas = self._gravar(
                para_silver(enriquecer(validas, carregar_linhas(self._spark)), lote),
                TABELA_POSICOES,
                lote,
            )
            recusadas = self._gravar(para_rejeitadas(rejeitadas, lote), TABELA_REJEITADAS, lote)
            log.info("Lote %d: %d posições válidas, %d rejeitadas", lote, gravadas, recusadas)
        finally:
            lote_df.unpersist()

    def _gravar(self, df: DataFrame, tabela: str, lote: int) -> int:
        ultimo = ultimo_lote_gravado(self._spark, tabela, self.consulta)
        if ultimo is not None and ultimo >= lote:
            log.info("Lote %d já está em %s; pulando (reprocessamento)", lote, tabela)
            return 0
        total = df.count()
        if total:
            (
                df.writeTo(tabela)
                .option("snapshot-property.onibus.lote", str(lote))
                .option("snapshot-property.onibus.consulta", self.consulta)
                .append()
            )
        return total


# --------------------------------------------------------------------- sessão


def criar_sessao(nome: str = "onibus-silver") -> SparkSession:
    """Sessão com o catálogo Iceberg REST e o RustFS, configurados pelo ambiente."""
    catalogo = f"spark.sql.catalog.{CATALOGO}"
    s3_endpoint = config.texto("S3_ENDPOINT", "localhost:9000")
    construtor = (
        SparkSession.builder.appName(nome)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(catalogo, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{catalogo}.type", "rest")
        .config(f"{catalogo}.uri", config.texto("ICEBERG_REST_URI", "http://localhost:8181"))
        # Sem cache: cada lote enxerga a carga mais recente do GTFS.
        .config(f"{catalogo}.cache-enabled", "false")
        .config(f"{catalogo}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{catalogo}.s3.endpoint", f"http://{s3_endpoint}")
        .config(f"{catalogo}.s3.path-style-access", "true")
        .config(f"{catalogo}.s3.access-key-id", config.texto("S3_ACCESS_KEY"))
        .config(f"{catalogo}.s3.secret-access-key", config.texto("S3_SECRET_KEY"))
        .config(f"{catalogo}.client.region", config.texto("S3_REGION", "us-east-1"))
    )
    return construtor.getOrCreate()


def garantir_tabelas(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGO}.silver")
    spark.sql(DDL_POSICOES)
    spark.sql(DDL_REJEITADAS)


def rodar() -> None:
    logging.basicConfig(
        level=config.texto("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    spark = criar_sessao()
    spark.sparkContext.setLogLevel("WARN")
    com_retentativas(lambda: garantir_tabelas(spark), "Catálogo Iceberg e RustFS")

    checkpoint = config.texto("CHECKPOINT_SILVER", "/checkpoints/silver-posicoes")
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_brokers())
        .option("subscribe", config.topico())
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", config.inteiro("SILVER_MAX_OFFSETS", 200_000))
        .option("failOnDataLoss", "false")
        .load()
    )
    fluxo = deduplicar(interpretar(kafka), config.texto("SILVER_ATRASO_MAXIMO", "10 minutes"))
    consulta = (
        fluxo.writeStream.queryName("silver_posicoes")
        .foreachBatch(ProcessadorDeLotes(spark, checkpoint))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=f"{config.inteiro('SILVER_INTERVALO_SEGUNDOS', 30)} seconds")
        .start()
    )
    log.info("Streaming silver iniciado (checkpoint em %s)", checkpoint)
    consulta.awaitTermination()


if __name__ == "__main__":
    rodar()
