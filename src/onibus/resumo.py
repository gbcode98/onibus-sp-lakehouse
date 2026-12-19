"""Números de qualquer tabela do lakehouse, para conferência manual e no CI."""

from __future__ import annotations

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

    dados = tabela.scan(selected_fields=colunas).to_arrow()
    vazia = dados.num_rows == 0
    if "prefixo" in colunas:
        numeros["veiculos"] = 0 if vazia else pc.count_distinct(dados["prefixo"]).as_py()
    if "codigo_linha" in colunas:
        numeros["linhas_de_onibus"] = (
            0 if vazia else pc.count_distinct(dados["codigo_linha"]).as_py()
        )
    if "capturado_em" in colunas:
        for chave, funcao in (("primeira_captura", pc.min), ("ultima_captura", pc.max)):
            valor = None if vazia else funcao(dados["capturado_em"]).as_py()
            numeros[chave] = valor.isoformat() if valor else None
    if "linha_no_gtfs" in colunas:
        numeros["com_gtfs"] = 0 if vazia else pc.sum(dados["linha_no_gtfs"].cast("int8")).as_py()
    if "motivo" in colunas:
        numeros["motivos"] = {
            item["values"]: item["counts"] for item in pc.value_counts(dados["motivo"]).to_pylist()
        }
    return numeros
