"""Orquestração com Dagster: ``dagster dev -m onibus.orquestracao``."""

from __future__ import annotations

import os
from datetime import UTC, datetime

import dagster as dg
from dagster_dbt import DbtCliResource

from onibus.orquestracao.alertas import criar_sensores
from onibus.orquestracao.ativos import (
    TABELAS_GTFS,
    ativos_externos,
    gtfs_sptrans,
    modelos_dbt,
    projeto_dbt,
    verificacoes_atualizacao,
)
from onibus.orquestracao.manutencao import manutencao_iceberg
from onibus.orquestracao.recursos import CatalogoIceberg, Trino

FUSO = "America/Sao_Paulo"
# No CI as automações ficam desligadas e os jobs são disparados explicitamente.
STATUS = (
    dg.DefaultScheduleStatus.RUNNING
    if os.environ.get("AUTOMACOES_ATIVAS", "true").lower() == "true"
    else dg.DefaultScheduleStatus.STOPPED
)
STATUS_SENSOR = (
    dg.DefaultSensorStatus.RUNNING
    if STATUS == dg.DefaultScheduleStatus.RUNNING
    else dg.DefaultSensorStatus.STOPPED
)
# Jobs que escrevem pelo Trino não rodam ao mesmo tempo (ver dagster.yaml).
TAG_ESCRITA = {"lakehouse/escrita": "trino"}

carregar_gtfs = dg.define_asset_job(
    "carregar_gtfs",
    selection=dg.AssetSelection.assets(gtfs_sptrans),
    description="Baixa o GTFS da SPTrans e atualiza as tabelas de dimensão da silver.",
)

atualizar_gold = dg.define_asset_job(
    "atualizar_gold",
    selection=dg.AssetSelection.assets(modelos_dbt)
    | dg.AssetSelection.checks(*verificacoes_atualizacao),
    description="dbt build das camadas staging, intermediário e gold, mais as verificações.",
    # Roda a cada 15 min e leva poucos minutos: presa por mais de 30 min, é execução órfã.
    tags={**TAG_ESCRITA, "dagster/max_runtime": str(30 * 60)},
)

EM_ANDAMENTO = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
]


def em_andamento(instancia: dg.DagsterInstance, job: str) -> bool:
    filtro = dg.RunsFilter(job_name=job, statuses=EM_ANDAMENTO)
    return bool(instancia.get_runs(filters=filtro, limit=1))


@dg.schedule(
    name="gold_a_cada_15_min",
    job=atualizar_gold,
    cron_schedule="*/15 * * * *",
    execution_timezone=FUSO,
    default_status=STATUS,
)
def gold_a_cada_15_min(context: dg.ScheduleEvaluationContext):
    # Com uma gold ainda na fila ou rodando (manutenção longa, dbt demorado), a próxima
    # não entra: senão a fila acumula execuções que só repetem o mesmo trabalho.
    if em_andamento(context.instance, atualizar_gold.name):
        return dg.SkipReason("a atualização anterior da gold ainda não terminou")
    return dg.RunRequest()


agendas = [
    gold_a_cada_15_min,
    dg.ScheduleDefinition(
        name="gtfs_diario",
        job=carregar_gtfs,
        cron_schedule="0 4 * * *",
        execution_timezone=FUSO,
        default_status=STATUS,
    ),
    dg.ScheduleDefinition(
        name="manutencao_diaria",
        job=manutencao_iceberg,
        cron_schedule="30 3 * * *",
        execution_timezone=FUSO,
        default_status=STATUS,
    ),
]


@dg.sensor(
    job=carregar_gtfs,
    minimum_interval_seconds=60,
    default_status=STATUS_SENSOR,
    description="Na primeira subida da stack, carrega o GTFS sem esperar a agenda das 4h.",
)
def gtfs_carga_inicial(context: dg.SensorEvaluationContext, catalogo: CatalogoIceberg):
    from pyiceberg.exceptions import NoSuchTableError

    try:
        catalogo.carregar().load_table(f"silver.{TABELAS_GTFS[0]}")
    except NoSuchTableError:
        if em_andamento(context.instance, carregar_gtfs.name):
            return dg.SkipReason("carga do GTFS em andamento")
        # A chave muda a cada hora: se o download falhar (rede, espelho fora do ar), uma
        # nova tentativa sai na hora seguinte, em vez de esperar a agenda das 4h.
        return dg.RunRequest(run_key=f"carga-inicial-{datetime.now(UTC):%Y%m%d%H}")
    except Exception as erro:  # catálogo ainda subindo
        return dg.SkipReason(f"Catálogo indisponível: {erro}")
    return dg.SkipReason("GTFS já carregado")


defs = dg.Definitions(
    assets=[*ativos_externos, gtfs_sptrans, modelos_dbt],
    asset_checks=verificacoes_atualizacao,
    jobs=[carregar_gtfs, atualizar_gold, manutencao_iceberg],
    schedules=agendas,
    sensors=[gtfs_carga_inicial, *criar_sensores(atualizar_gold)],
    resources={
        "dbt": DbtCliResource(project_dir=projeto_dbt, profiles_dir=projeto_dbt.project_dir),
        "trino": Trino(
            host=dg.EnvVar("TRINO_HOST").get_value("localhost"),
            porta=int(os.environ.get("TRINO_PORT", "8088")),
        ),
        "catalogo": CatalogoIceberg(),
    },
)
