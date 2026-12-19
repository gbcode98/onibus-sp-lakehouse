from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

GRAVACAO_EXEMPLO = Path(__file__).parents[1] / "dados" / "exemplo" / "gravacao-sintetica.jsonl"


@dataclass
class MensagemFalsa:
    """Imita ``confluent_kafka.Message``."""

    _valor: bytes | None
    _particao: int = 0
    _offset: int = 0
    _timestamp_ms: int = 0
    _erro: Any = None

    def error(self) -> Any:
        return self._erro

    def value(self) -> bytes | None:
        return self._valor

    def partition(self) -> int:
        return self._particao

    def offset(self) -> int:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return (1, self._timestamp_ms)


@dataclass
class KafkaFalso:
    """Produtor e consumidor em memória: o que é produzido fica disponível para consumo."""

    enviadas: list[dict[str, Any]] = field(default_factory=list)
    commits: int = 0
    por_consumo: int = 10
    _cursor: int = 0

    # --- lado produtor
    def produce(
        self, topic: str, value: bytes, key: bytes, timestamp: int, on_delivery: Any
    ) -> None:
        self.enviadas.append(
            {"topico": topic, "valor": value, "chave": key, "timestamp": timestamp}
        )

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0

    # --- lado consumidor
    def consume(self, num_messages: int, timeout: float) -> list[MensagemFalsa]:
        fatia = self.enviadas[self._cursor : self._cursor + min(num_messages, self.por_consumo)]
        inicio = self._cursor
        self._cursor += len(fatia)
        return [
            MensagemFalsa(m["valor"], _offset=inicio + i, _timestamp_ms=m["timestamp"])
            for i, m in enumerate(fatia)
        ]

    def commit(self, asynchronous: bool) -> None:
        self.commits += 1

    def eventos(self) -> list[dict[str, Any]]:
        return [json.loads(m["valor"]) for m in self.enviadas]


@pytest.fixture
def kafka() -> KafkaFalso:
    return KafkaFalso()


@pytest.fixture
def catalogo(tmp_path: Path):
    """Catálogo Iceberg local (SQLite + arquivos), no lugar do REST + RustFS."""
    from pyiceberg.catalog.sql import SqlCatalog

    armazem = tmp_path / "armazem"
    armazem.mkdir()
    propriedades = {}
    if sys.platform == "win32":
        # O FileIO do PyArrow transforma file:///C:/... em /C:/... no Windows; o do fsspec não.
        propriedades["py-io-impl"] = "pyiceberg.io.fsspec.FsspecFileIO"
    return SqlCatalog(
        "teste",
        uri=f"sqlite:///{tmp_path / 'catalogo.db'}",
        warehouse=armazem.as_uri(),
        **propriedades,
    )
