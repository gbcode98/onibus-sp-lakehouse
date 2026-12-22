"""GTFS da SPTrans: linhas, paradas, trajetos e frequências como tabelas Iceberg.

O GTFS oficial só pode ser baixado com login na área de desenvolvedores da SPTrans. Por
isso o padrão é o espelho público da Mobility Database (feed ``mdb-8``), que copia o arquivo
oficial uma vez por dia.

Ligação com a API Olho Vivo: o ``route_id`` do GTFS é o letreiro (``c``) e o ``trip_id`` é
``<letreiro>-<direction_id>``, em que ``direction_id`` 0/1 corresponde ao sentido (``sl``) 1/2.
"""

from __future__ import annotations

import csv
import hashlib
import io
import logging
import re
import zipfile
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import csv as pacsv
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from onibus.catalogo import evoluir_esquema

log = logging.getLogger(__name__)

URL_PADRAO = "https://files.mobilitydatabase.org/mdb-8/latest.zip"
NAMESPACE = "silver"
PROPRIEDADE_SHA = "gtfs.sha256"

# route_type do GTFS. O arquivo da SPTrans traz ônibus, metrô e trens da CPTM.
MODOS = {"0": "bonde", "1": "metro", "2": "trem", "3": "onibus"}

ESQUEMAS = {
    "linhas": pa.schema(
        [
            ("letreiro", pa.string()),
            ("sentido", pa.int32()),
            ("trip_id", pa.string()),
            ("nome", pa.string()),
            ("destino", pa.string()),
            ("modo", pa.string()),
            ("cor", pa.string()),
            ("shape_id", pa.string()),
            ("servico", pa.string()),
        ]
    ),
    "paradas": pa.schema(
        [
            ("parada_id", pa.string()),
            ("nome", pa.string()),
            ("latitude", pa.float64()),
            ("longitude", pa.float64()),
        ]
    ),
    "trajetos": pa.schema(
        [
            ("shape_id", pa.string()),
            ("sequencia", pa.int32()),
            ("latitude", pa.float64()),
            ("longitude", pa.float64()),
            ("distancia_m", pa.float64()),
        ]
    ),
    "frequencias": pa.schema(
        [
            ("trip_id", pa.string()),
            ("inicio", pa.string()),
            ("fim", pa.string()),
            ("intervalo_s", pa.int32()),
        ]
    ),
}


def baixar(url: str = URL_PADRAO, *, transporte: httpx.BaseTransport | None = None) -> bytes:
    with httpx.Client(follow_redirects=True, timeout=180, transport=transporte) as http:
        resposta = http.get(url)
        resposta.raise_for_status()
    log.info("GTFS baixado: %.1f MB", len(resposta.content) / 1e6)
    return resposta.content


def ler_arquivo(arquivo_zip: zipfile.ZipFile, nome: str) -> pa.Table:
    """Lê um .txt do GTFS com todas as colunas como texto; a tipagem vem depois."""
    dados = arquivo_zip.read(nome)
    cabecalho = dados.decode("utf-8-sig").splitlines()[0]
    colunas = next(csv.reader([cabecalho]))
    return pacsv.read_csv(
        io.BytesIO(dados),
        read_options=pacsv.ReadOptions(column_names=colunas, skip_rows=1),
        convert_options=pacsv.ConvertOptions(
            column_types={c: pa.string() for c in colunas}, strings_can_be_null=True
        ),
    )


def _numero(coluna: pa.ChunkedArray, tipo: pa.DataType) -> pa.ChunkedArray:
    """Converte texto em número; vazio vira nulo."""
    vazio = pc.equal(pc.utf8_trim_whitespace(coluna), "")
    return pc.if_else(vazio, pa.scalar(None, pa.string()), coluna).cast(tipo)


# No GTFS da SPTrans, palavra que começa com letra acentuada vem com as duas primeiras letras
# trocadas de caixa ("Jd. âNgela", "Pça. Da áRvore", "Term. áGua Espraiada").
_CAIXA_TROCADA = re.compile(r"(?<!\w)([à-þ])([A-Z])")


def corrigir_caixa(texto: str | None) -> str | None:
    """Desfaz a caixa trocada do GTFS: "Jd. âNgela" vira "Jd. Ângela"."""
    if texto is None:
        return None
    return _CAIXA_TROCADA.sub(lambda m: m[1].upper() + m[2].lower(), texto)


def montar_linhas(rotas: pa.Table, viagens: pa.Table) -> pa.Table:
    por_rota = {r["route_id"]: r for r in rotas.to_pylist()}
    registros: list[dict[str, Any]] = []
    for viagem in viagens.to_pylist():
        rota = por_rota.get(viagem["route_id"], {})
        cor = rota.get("route_color")
        registros.append(
            {
                "letreiro": viagem["route_id"],
                "sentido": int(viagem["direction_id"]) + 1,
                "trip_id": viagem["trip_id"],
                "nome": corrigir_caixa(rota.get("route_long_name")),
                "destino": corrigir_caixa(viagem.get("trip_headsign")),
                "modo": MODOS.get(rota.get("route_type") or "", "outro"),
                "cor": f"#{cor}" if cor else None,
                "shape_id": viagem.get("shape_id"),
                "servico": viagem.get("service_id"),
            }
        )
    return pa.Table.from_pylist(registros, schema=ESQUEMAS["linhas"])


def montar_tabelas(conteudo: bytes) -> dict[str, pa.Table]:
    with zipfile.ZipFile(io.BytesIO(conteudo)) as arquivo:
        rotas = ler_arquivo(arquivo, "routes.txt")
        viagens = ler_arquivo(arquivo, "trips.txt")
        paradas = ler_arquivo(arquivo, "stops.txt")
        trajetos = ler_arquivo(arquivo, "shapes.txt")
        frequencias = ler_arquivo(arquivo, "frequencies.txt")

    return {
        "linhas": montar_linhas(rotas, viagens),
        "paradas": pa.table(
            [
                paradas["stop_id"],
                paradas["stop_name"],
                _numero(paradas["stop_lat"], pa.float64()),
                _numero(paradas["stop_lon"], pa.float64()),
            ],
            schema=ESQUEMAS["paradas"],
        ),
        "trajetos": pa.table(
            [
                trajetos["shape_id"],
                _numero(trajetos["shape_pt_sequence"], pa.int32()),
                _numero(trajetos["shape_pt_lat"], pa.float64()),
                _numero(trajetos["shape_pt_lon"], pa.float64()),
                _numero(trajetos["shape_dist_traveled"], pa.float64()),
            ],
            schema=ESQUEMAS["trajetos"],
        ),
        "frequencias": pa.table(
            [
                frequencias["trip_id"],
                frequencias["start_time"],
                frequencias["end_time"],
                _numero(frequencias["headway_secs"], pa.int32()),
            ],
            schema=ESQUEMAS["frequencias"],
        ),
    }


def sha_carregado(catalogo: Catalog) -> str | None:
    try:
        return catalogo.load_table(f"{NAMESPACE}.linhas").properties.get(PROPRIEDADE_SHA)
    except NoSuchTableError:
        return None


def carregar(catalogo: Catalog, conteudo: bytes, *, forcar: bool = False) -> dict[str, int]:
    """Grava as quatro tabelas, substituindo o conteúdo anterior.

    ``silver.linhas`` é a última a ser gravada e guarda o sha256 do arquivo: se ele não
    mudou desde a última carga, nada é regravado.
    """
    sha = hashlib.sha256(conteudo).hexdigest()
    if not forcar and sha_carregado(catalogo) == sha:
        log.info("GTFS sem mudanças (sha256 %s…); nada a fazer", sha[:12])
        return {}

    catalogo.create_namespace_if_not_exists(NAMESPACE)
    tabelas = montar_tabelas(conteudo)
    contagem: dict[str, int] = {}
    for nome in ("paradas", "trajetos", "frequencias", "linhas"):
        dados = tabelas[nome]
        tabela = evoluir_esquema(
            catalogo.create_table_if_not_exists(f"{NAMESPACE}.{nome}", schema=dados.schema),
            dados.schema,
        )
        with tabela.transaction() as transacao:
            # Na primeira carga não há o que substituir.
            if tabela.current_snapshot() is None:
                transacao.append(dados)
            else:
                transacao.overwrite(dados)
            if nome == "linhas":
                transacao.set_properties({PROPRIEDADE_SHA: sha})
        contagem[nome] = dados.num_rows
        log.info("%s.%s: %d registros", NAMESPACE, nome, dados.num_rows)
    return contagem
