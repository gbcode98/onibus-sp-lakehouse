"""Números de qualquer tabela do lakehouse, para conferência manual e no CI."""

from __future__ import annotations

from collections import Counter
from typing import Any

import pyarrow.compute as pc
from pyiceberg.table import Table

# Colunas que, quando existem na tabela, rendem um número a mais no resumo.
_COLUNAS = ("capturado_em", "prefixo", "codigo_linha", "linha_no_gtfs", "motivo")


def resumo(tabela: Table) -> dict[str, Any]:
    nomes = {campo.name for campo in tabela.schema().fields}
    colunas = tuple(c for c in _COLUNAS if c in nomes)
    numeros: dict[str, Any] = {
        "tabela": ".".join(tabela.name()[-2:]),
        "registros": tabela.scan().count(),
        "snapshots": len(tabela.snapshots()),
    }
    if not colunas:
        return numeros

    # Em lotes: a tabela pode ter bilhões de linhas. O que se acumula é pequeno (os
    # conjuntos de veículos e de linhas têm milhares de itens).
    veiculos: set[Any] = set()
    linhas: set[Any] = set()
    primeira = ultima = None
    com_gtfs = 0
    motivos: Counter[str] = Counter()
    for lote in tabela.scan(selected_fields=colunas).to_arrow_batch_reader():
        if lote.num_rows == 0:
            continue
        if "prefixo" in colunas:
            veiculos.update(pc.unique(lote["prefixo"]).to_pylist())
        if "codigo_linha" in colunas:
            linhas.update(pc.unique(lote["codigo_linha"]).to_pylist())
        if "capturado_em" in colunas:
            menor, maior = pc.min_max(lote["capturado_em"]).values()
            if menor.is_valid:
                primeira = min(primeira or menor.as_py(), menor.as_py())
                ultima = max(ultima or maior.as_py(), maior.as_py())
        if "linha_no_gtfs" in colunas:
            com_gtfs += pc.sum(lote["linha_no_gtfs"].cast("int8")).as_py() or 0
        if "motivo" in colunas:
            for item in pc.value_counts(lote["motivo"]).to_pylist():
                motivos[item["values"]] += item["counts"]

    if "prefixo" in colunas:
        numeros["veiculos"] = len(veiculos - {None})
    if "codigo_linha" in colunas:
        # O código da linha é por sentido (o sentido 2 soma 32768): conta linha e sentido.
        numeros["linhas_e_sentidos"] = len(linhas - {None})
    if "capturado_em" in colunas:
        numeros["primeira_captura"] = primeira.isoformat() if primeira else None
        numeros["ultima_captura"] = ultima.isoformat() if ultima else None
    if "linha_no_gtfs" in colunas:
        numeros["com_gtfs"] = com_gtfs
    if "motivo" in colunas:
        numeros["motivos"] = dict(motivos)
    return numeros
