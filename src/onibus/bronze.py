"""Camada bronze: consome o tópico de posições e grava em micro-lotes numa tabela Iceberg.

Garantia: pelo menos uma vez (at-least-once). O offset só é confirmado no Kafka depois
que o lote foi commitado no Iceberg. Se o processo cair entre os dois commits, o lote é
regravado. Por isso cada linha guarda partição e offset de origem, e a camada silver
remove as duplicatas.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any, Protocol

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from onibus.sptrans import instante_utc

log = logging.getLogger(__name__)

NAMESPACE = "bronze"
TABELA = f"{NAMESPACE}.posicoes"

ESQUEMA = Schema(
    NestedField(
        1,
        "capturado_em",
        TimestamptzType(),
        required=False,
        doc="Quando o produtor consultou a API",
    ),
    NestedField(
        2,
        "hora_referencia",
        StringType(),
        required=False,
        doc="Campo hr da API (HH:MM, horário de SP)",
    ),
    NestedField(3, "letreiro", StringType(), required=False, doc="Letreiro completo da linha (c)"),
    NestedField(
        4, "codigo_linha", IntegerType(), required=False, doc="Código da linha por sentido (cl)"
    ),
    NestedField(5, "sentido", IntegerType(), required=False, doc="1 = ida, 2 = volta (sl)"),
    NestedField(6, "destino", StringType(), required=False, doc="Letreiro de destino (lt0)"),
    NestedField(7, "origem", StringType(), required=False, doc="Letreiro de origem (lt1)"),
    NestedField(8, "prefixo", StringType(), required=False, doc="Prefixo do veículo (p)"),
    NestedField(9, "acessivel", BooleanType(), required=False, doc="Acessível a cadeirantes (a)"),
    NestedField(10, "posicao_em", TimestamptzType(), required=False, doc="Horário da posição (ta)"),
    NestedField(11, "latitude", DoubleType(), required=False, doc="py"),
    NestedField(12, "longitude", DoubleType(), required=False, doc="px"),
    NestedField(13, "kafka_particao", IntegerType(), required=False),
    NestedField(14, "kafka_offset", LongType(), required=False),
    NestedField(15, "kafka_timestamp", TimestamptzType(), required=False),
    NestedField(
        16, "ingerido_em", TimestamptzType(), required=False, doc="Quando o lote foi gravado"
    ),
)

PARTICIONAMENTO = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=DayTransform(), name="capturado_dia")
)

_CAMPOS_TEXTO = ("hora_referencia", "letreiro", "destino", "origem", "prefixo")
_CAMPOS_INTEIROS = ("codigo_linha", "sentido")
_CAMPOS_REAIS = ("latitude", "longitude")


class Mensagem(Protocol):
    def error(self) -> Any: ...
    def value(self) -> bytes | None: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...
    def timestamp(self) -> tuple[int, int]: ...


class Consumidor(Protocol):
    def consume(self, num_messages: int, timeout: float) -> list[Mensagem]: ...
    def commit(self, asynchronous: bool) -> Any: ...


def garantir_tabela(catalogo: Catalog) -> Table:
    catalogo.create_namespace_if_not_exists(NAMESPACE)
    return catalogo.create_table_if_not_exists(
        TABELA,
        schema=ESQUEMA,
        partition_spec=PARTICIONAMENTO,
        properties={"write.parquet.compression-codec": "zstd"},
    )


def _converter(valor: Any, tipo: type) -> Any:
    if valor is None:
        return None
    try:
        return tipo(valor)
    except (TypeError, ValueError):
        return None


def mensagens_para_linhas(
    mensagens: Iterable[Mensagem], ingerido_em: datetime
) -> tuple[list[dict[str, Any]], int]:
    """Converte mensagens do Kafka em linhas da tabela. Devolve (linhas, inválidas)."""
    linhas: list[dict[str, Any]] = []
    invalidas = 0
    for mensagem in mensagens:
        try:
            evento = json.loads(mensagem.value() or b"")
            if not isinstance(evento, dict):
                raise ValueError("evento não é um objeto JSON")
        except ValueError:
            invalidas += 1
            log.warning("Mensagem inválida em %d/%d", mensagem.partition(), mensagem.offset())
            continue
        _, timestamp_ms = mensagem.timestamp()
        linha: dict[str, Any] = {
            "capturado_em": instante_utc(evento.get("capturado_em")),
            "acessivel": evento.get("acessivel")
            if isinstance(evento.get("acessivel"), bool)
            else None,
            "posicao_em": instante_utc(evento.get("posicao_em")),
            "kafka_particao": mensagem.partition(),
            "kafka_offset": mensagem.offset(),
            "kafka_timestamp": (
                datetime.fromtimestamp(timestamp_ms / 1000, UTC) if timestamp_ms > 0 else None
            ),
            "ingerido_em": ingerido_em,
        }
        linha |= {campo: _converter(evento.get(campo), str) for campo in _CAMPOS_TEXTO}
        linha |= {campo: _converter(evento.get(campo), int) for campo in _CAMPOS_INTEIROS}
        linha |= {campo: _converter(evento.get(campo), float) for campo in _CAMPOS_REAIS}
        linhas.append(linha)
    return linhas, invalidas


def gravar_linhas(tabela: Table, linhas: list[dict[str, Any]]) -> None:
    tabela.append(pa.Table.from_pylist(linhas, schema=tabela.schema().as_arrow()))


class GravadorBronze:
    """Acumula mensagens e descarrega no Iceberg por tamanho ou por tempo, o que vier primeiro."""

    def __init__(
        self,
        consumidor: Consumidor,
        tabela: Table,
        *,
        max_mensagens: int = 50_000,
        max_segundos: float = 60.0,
        relogio: Callable[[], float] = time.monotonic,
    ) -> None:
        self._consumidor = consumidor
        self._tabela = tabela
        self._max_mensagens = max_mensagens
        self._max_segundos = max_segundos
        self._relogio = relogio
        self.linhas_gravadas = 0

    def rodar(self, parar: Callable[[], bool]) -> None:
        lote: list[Mensagem] = []
        inicio_lote = self._relogio()
        while not parar():
            for mensagem in self._consumidor.consume(num_messages=5_000, timeout=1.0):
                if mensagem.error():
                    log.error("Erro do consumidor: %s", mensagem.error())
                    continue
                if not lote:
                    inicio_lote = self._relogio()
                lote.append(mensagem)
            cheio = len(lote) >= self._max_mensagens
            venceu = bool(lote) and self._relogio() - inicio_lote >= self._max_segundos
            if cheio or venceu:
                self.descarregar(lote)
                lote = []
        if lote:
            self.descarregar(lote)

    def descarregar(self, lote: list[Mensagem]) -> None:
        linhas, invalidas = mensagens_para_linhas(lote, datetime.now(UTC))
        if linhas:
            gravar_linhas(self._tabela, linhas)
            self.linhas_gravadas += len(linhas)
        self._consumidor.commit(asynchronous=False)
        log.info(
            "Lote gravado em %s: %d linhas, %d inválidas (total %d)",
            TABELA,
            len(linhas),
            invalidas,
            self.linhas_gravadas,
        )


def resumo(tabela: Table) -> dict[str, Any]:
    """Números da tabela bronze, para conferência manual e no CI."""
    import pyarrow.compute as pc

    dados = tabela.scan(selected_fields=("capturado_em", "prefixo", "codigo_linha")).to_arrow()
    vazia = dados.num_rows == 0

    def _extremo(funcao: Callable[[Any], Any]) -> str | None:
        return None if vazia else funcao(dados["capturado_em"]).as_py().isoformat()

    return {
        "tabela": TABELA,
        "registros": dados.num_rows,
        "veiculos": 0 if vazia else pc.count_distinct(dados["prefixo"]).as_py(),
        "linhas_de_onibus": 0 if vazia else pc.count_distinct(dados["codigo_linha"]).as_py(),
        "primeira_captura": _extremo(pc.min),
        "ultima_captura": _extremo(pc.max),
        "snapshots": len(tabela.snapshots()),
    }
