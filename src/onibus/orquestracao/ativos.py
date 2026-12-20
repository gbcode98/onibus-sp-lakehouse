"""Ativos do lakehouse no Dagster.

- **Externos** (só aparecem no grafo de linhagem): o tópico do Redpanda e as tabelas que
  os serviços de streaming gravam o tempo todo (bronze em Python, silver no Spark).
- **GTFS**: carga das quatro tabelas de dimensão da silver.
- **dbt**: cada modelo vira um ativo e cada teste do dbt vira uma verificação (asset check).
- **Atualização**: verificações que avisam quando o streaming para de gravar.
"""

import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from onibus import gtfs
from onibus.orquestracao.recursos import CatalogoIceberg, Trino

# ------------------------------------------------------------------ externos

TOPICO = dg.AssetKey(["redpanda", "onibus_posicoes"])
BRONZE = dg.AssetKey(["bronze", "posicoes"])
SILVER_POSICOES = dg.AssetKey(["silver", "posicoes"])
SILVER_REJEITADAS = dg.AssetKey(["silver", "posicoes_rejeitadas"])

ativos_externos = [
    dg.AssetSpec(
        TOPICO,
        description="Tópico Kafka com um evento por ônibus, publicado pelo produtor da API.",
        group_name="streaming",
        kinds={"kafka"},
    ),
    dg.AssetSpec(
        BRONZE,
        description="Eventos como chegaram, gravados em micro-lotes pelo consumidor Python.",
        deps=[TOPICO],
        group_name="streaming",
        kinds={"iceberg", "python"},
    ),
    dg.AssetSpec(
        SILVER_POSICOES,
        description="Posições válidas, sem duplicatas e cruzadas com o GTFS (Spark).",
        deps=[TOPICO, dg.AssetKey(["silver", "linhas"])],
        group_name="streaming",
        kinds={"iceberg", "spark"},
    ),
    dg.AssetSpec(
        SILVER_REJEITADAS,
        description="Posições recusadas pelas regras de qualidade, com o motivo (Spark).",
        deps=[TOPICO],
        group_name="streaming",
        kinds={"iceberg", "spark"},
    ),
]

# ---------------------------------------------------------------------- GTFS

TABELAS_GTFS = ("linhas", "paradas", "trajetos", "frequencias")
DESCRICOES_GTFS = {
    "linhas": "Uma linha por letreiro e sentido (GTFS trips + routes).",
    "paradas": "Pontos de parada com coordenadas (GTFS stops).",
    "trajetos": "Pontos de cada trajeto com distância acumulada (GTFS shapes).",
    "frequencias": "Intervalo planejado por viagem e hora (GTFS frequencies).",
}


class ConfigGtfs(dg.Config):
    url: str = ""
    forcar: bool = False


@dg.multi_asset(
    name="gtfs_sptrans",
    specs=[
        dg.AssetSpec(
            ["silver", nome],
            description=DESCRICOES_GTFS[nome],
            group_name="gtfs",
            kinds={"iceberg", "python"},
        )
        for nome in TABELAS_GTFS
    ],
)
def gtfs_sptrans(
    context: dg.AssetExecutionContext, config: ConfigGtfs, catalogo: CatalogoIceberg
) -> Iterator[dg.MaterializeResult]:
    """Baixa o GTFS da SPTrans e regrava as tabelas se o arquivo mudou."""
    url = config.url or os.environ.get("GTFS_URL") or gtfs.URL_PADRAO
    conteudo = gtfs.baixar(url)
    contagem = gtfs.carregar(catalogo.carregar(), conteudo, forcar=config.forcar)
    if not contagem:
        context.log.info("GTFS sem mudanças desde a última carga")
    for nome in TABELAS_GTFS:
        metadados: dict[str, Any] = {"mudou": nome in contagem, "url": url}
        if nome in contagem:
            metadados["registros"] = contagem[nome]
        yield dg.MaterializeResult(asset_key=["silver", nome], metadata=metadados)


# ----------------------------------------------------------------------- dbt

DIRETORIO_DBT = Path(os.environ.get("DBT_PROJECT_DIR", Path(__file__).parents[3] / "dbt"))
projeto_dbt = DbtProject(project_dir=DIRETORIO_DBT, profiles_dir=DIRETORIO_DBT)
if not projeto_dbt.manifest_path.exists():
    # Fora da imagem Docker (que já traz o manifest), gera com `dbt parse`.
    projeto_dbt.preparer.prepare(projeto_dbt)


class TradutorDbt(DagsterDbtTranslator):
    """Chave = [schema, nome], igual às tabelas no Trino (gold/velocidade_linha_hora)."""

    def get_asset_key(self, dbt_resource_props: dict[str, Any]) -> dg.AssetKey:
        return dg.AssetKey([dbt_resource_props["schema"], dbt_resource_props["name"]])

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str | None:
        return dbt_resource_props["schema"]


@dbt_assets(
    manifest=projeto_dbt.manifest_path,
    project=projeto_dbt,
    dagster_dbt_translator=TradutorDbt(),
)
def modelos_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """`dbt build`: testes unitários, modelos e testes de dados, na ordem do grafo."""
    yield from dbt.cli(["build"], context=context).stream()


# ---------------------------------------------------------------- atualização


def avaliar_atualizacao(
    ultimo: datetime | None, agora: datetime, limite: timedelta
) -> tuple[bool, float | None]:
    """(passou, atraso em segundos). Tabela vazia não passa."""
    if ultimo is None:
        return False, None
    atraso = (agora - ultimo).total_seconds()
    return atraso <= limite.total_seconds(), atraso


def verificacao_de_atualizacao(
    chave: dg.AssetKey, coluna: str, limite_min: int
) -> dg.AssetChecksDefinition:
    tabela = ".".join(chave.path)

    @dg.asset_check(
        asset=chave,
        name="recebendo_dados",
        description=f"A última gravação ({coluna}) tem no máximo {limite_min} min.",
    )
    def _verificar(trino: Trino) -> dg.AssetCheckResult:
        [(ultimo,)] = trino.consultar(f"SELECT max({coluna}) FROM {tabela}")
        passou, atraso = avaliar_atualizacao(
            ultimo, datetime.now(UTC), timedelta(minutes=limite_min)
        )
        return dg.AssetCheckResult(
            passed=passou,
            metadata={
                "ultima_gravacao": str(ultimo),
                "atraso_s": round(atraso, 1) if atraso is not None else None,
                "limite_min": limite_min,
            },
        )

    return _verificar


verificacoes_atualizacao = [
    verificacao_de_atualizacao(BRONZE, "ingerido_em", limite_min=10),
    verificacao_de_atualizacao(SILVER_POSICOES, "processado_em", limite_min=10),
]
