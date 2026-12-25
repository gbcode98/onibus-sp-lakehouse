"""Transformações da camada silver. Precisam de Java; sem ele, os testes são pulados."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from conftest import GRAVACAO_EXEMPLO

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from onibus import silver  # noqa: E402
from onibus.fontes import FonteGravacao  # noqa: E402
from onibus.produtor import Produtor  # noqa: E402

AGORA = datetime(2026, 12, 20, 15, 0, tzinfo=UTC)
ESQUEMA_KAFKA = "key binary, value binary, partition int, offset long, timestamp timestamp"


@pytest.fixture(scope="module")
def spark():
    try:
        sessao = (
            SparkSession.builder.master("local[1]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as erro:  # Java ausente ou incompatível
        pytest.skip(f"Spark indisponível: {erro}")
    yield sessao
    sessao.stop()


def _kafka(spark: SparkSession, valores: list[bytes], timestamp: datetime = AGORA) -> DataFrame:
    linhas = [(None, valor, 0, offset, timestamp) for offset, valor in enumerate(valores)]
    return spark.createDataFrame(linhas, ESQUEMA_KAFKA)


def _deduplicado_em_streaming(spark: SparkSession, pasta: Path, valores: list[bytes]) -> DataFrame:
    """Passa as mensagens por um streaming de verdade (a deduplicação só existe em streaming).

    As mensagens viram arquivos Parquet; o Spark lê a pasta como fonte de streaming, processa
    tudo o que há (availableNow) e grava num sink em memória.
    """
    origem = pasta / "origem"
    _kafka(spark, valores).write.parquet(str(origem))
    fluxo = spark.readStream.schema(ESQUEMA_KAFKA).parquet(str(origem))
    nome = f"dedup_{uuid.uuid4().hex}"
    consulta = (
        silver.deduplicar(silver.interpretar(fluxo), "10 minutes")
        .writeStream.format("memory")
        .queryName(nome)
        .option("checkpointLocation", str(pasta / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    consulta.awaitTermination()
    return spark.table(nome)


def _evento(**campos) -> bytes:
    evento = {
        "capturado_em": AGORA.isoformat(),
        "hora_referencia": "12:00",
        "letreiro": "8000-10",
        "codigo_linha": 90001,
        "sentido": 1,
        "destino": "PÇA. RAMOS DE AZEVEDO",
        "origem": "TERM. LAPA",
        "prefixo": "90101",
        "acessivel": True,
        "posicao_em": (AGORA - timedelta(seconds=20)).isoformat(),
        "latitude": -23.52,
        "longitude": -46.70,
    }
    evento.update(campos)
    return json.dumps(evento).encode()


def _linhas(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            ("8000-10", 1, "8000-10-0", "Term. Lapa - Pça. Ramos De Azevedo", "onibus", "70236"),
            ("8000-10", 2, "8000-10-1", "Term. Lapa - Pça. Ramos De Azevedo", "onibus", "70237"),
            # Circular: uma viagem só no GTFS, com o traçado da volta inteira.
            ("3725-10", 1, "3725-10-0", "Vl. Dalila - Metrô Carrão", "onibus", "70077"),
        ],
        silver.ESQUEMA_LINHAS,
    )


def test_interpretar_tipa_os_campos(spark):
    [linha] = silver.interpretar(_kafka(spark, [_evento()])).collect()

    assert linha.json_valido is True
    assert linha.prefixo == "90101"
    assert (linha.sentido, linha.codigo_linha) == (1, 90001)
    assert linha.chave_dedup == "90101|2026-12-20T14:59:40"


def test_numero_fora_do_int_nao_derruba_o_lote(spark):
    # Com o ANSI do Spark 4, um cast comum de 2**40 para int lança erro e derruba o lote todo.
    eventos = [_evento(sentido=2**40, codigo_linha=2**40), _evento(prefixo="90102")]
    linhas = silver.interpretar(_kafka(spark, eventos)).orderBy("prefixo").collect()

    assert [(linha.sentido, linha.codigo_linha) for linha in linhas] == [(None, None), (1, 90001)]
    assert all(linha.json_valido for linha in linhas)


def test_json_invalido_nao_vira_duplicata_de_outro(spark, tmp_path):
    valores = [b"{quebrado", b"[1, 2]", _evento(), _evento()]
    linhas = _deduplicado_em_streaming(spark, tmp_path, valores).collect()

    validos = [linha for linha in linhas if linha.json_valido]
    invalidos = [linha for linha in linhas if not linha.json_valido]
    assert len(validos) == 1  # a mesma posição duas vezes vira uma
    assert sorted(linha.chave_dedup for linha in invalidos) == ["kafka|0|0", "kafka|0|1"]


@pytest.mark.parametrize(
    ("campos", "motivo"),
    [
        ({}, None),
        ({"prefixo": None}, "sem_prefixo"),
        ({"posicao_em": "ontem"}, "sem_horario_da_posicao"),
        ({"latitude": 0.0, "longitude": 0.0}, "coordenada_fora_da_regiao"),
        ({"longitude": None}, "coordenada_fora_da_regiao"),
        ({"posicao_em": (AGORA + timedelta(minutes=5)).isoformat()}, "posicao_no_futuro"),
        ({"posicao_em": (AGORA - timedelta(hours=3)).isoformat()}, "posicao_desatualizada"),
    ],
)
def test_classificar(spark, campos, motivo):
    df = silver.classificar(silver.interpretar(_kafka(spark, [_evento(**campos)])))
    assert df.first().motivo == motivo


def test_json_invalido_e_classificado(spark):
    df = silver.classificar(silver.interpretar(_kafka(spark, [b"nao e json"])))
    assert df.first().motivo == "json_invalido"


def test_enriquecer_com_o_gtfs(spark):
    eventos = [
        _evento(),
        _evento(prefixo="2", sentido=2),
        _evento(prefixo="3", letreiro="XXXX"),
        _evento(prefixo="4", letreiro="3725-10", sentido=1),
        _evento(prefixo="5", letreiro="3725-10", sentido=2),
    ]
    df = silver.classificar(silver.interpretar(_kafka(spark, eventos)))
    resultado = silver.para_silver(silver.enriquecer(df, _linhas(spark)), lote=7).collect()
    assert len(resultado) == 5  # a junção não duplica nenhuma posição
    linhas = {linha.prefixo: linha for linha in resultado}

    assert linhas["90101"].nome_linha == "Term. Lapa - Pça. Ramos De Azevedo"
    assert (linhas["90101"].trip_id, linhas["90101"].shape_id) == ("8000-10-0", "70236")
    assert linhas["90101"].linha_no_gtfs is True
    assert linhas["90101"].defasagem_s == 20.0
    assert linhas["90101"].lote == 7
    assert (linhas["2"].trip_id, linhas["2"].shape_id) == ("8000-10-1", "70237")
    assert linhas["3"].linha_no_gtfs is False
    # Linha circular: a API divide a volta em dois sentidos, e os dois são a viagem única.
    circular = [(linhas[p].sentido, linhas[p].trip_id, linhas[p].shape_id) for p in "45"]
    assert circular == [(1, "3725-10-0", "70077"), (2, "3725-10-0", "70077")]


def test_gravacao_de_exemplo_inteira(spark, kafka, tmp_path):
    """Seis capturas da gravação: 60 eventos novos, um deles com falha de GPS (0, 0)."""
    produtor = Produtor(FonteGravacao(GRAVACAO_EXEMPLO, relogio=lambda: AGORA), kafka, "t")
    for _ in range(6):
        produtor.ciclo()
    valores = [mensagem["valor"] for mensagem in kafka.enviadas]

    df = silver.classificar(_deduplicado_em_streaming(spark, tmp_path, valores))
    motivos = {linha.motivo: linha["count"] for linha in df.groupBy("motivo").count().collect()}
    assert motivos == {None: 59, "coordenada_fora_da_regiao": 1}

    validas = df.filter("motivo IS NULL")
    enriquecidas = silver.enriquecer(validas, _linhas(spark)).filter("linha_no_gtfs").count()
    # 8000-10 sentido 1: dois ônibus em todas as 6 capturas + um que só transmite em 3;
    # sentido 2: dois ônibus nas 6 capturas.
    assert enriquecidas == 15 + 12
