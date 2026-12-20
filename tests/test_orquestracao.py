from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import pytest

dg = pytest.importorskip("dagster")
pytest.importorskip("dagster_dbt")

from test_gtfs import _zip  # noqa: E402

from onibus.orquestracao import defs, gtfs_carga_inicial  # noqa: E402
from onibus.orquestracao.ativos import avaliar_atualizacao, gtfs_sptrans  # noqa: E402
from onibus.orquestracao.manutencao import TABELAS, manutencao_iceberg  # noqa: E402
from onibus.orquestracao.recursos import CatalogoIceberg, Trino  # noqa: E402


@pytest.fixture
def catalogo_local(catalogo, monkeypatch):
    """CatalogoIceberg devolvendo o catálogo SQLite dos testes, no lugar do REST."""
    monkeypatch.setattr(CatalogoIceberg, "carregar", lambda self: catalogo)
    return catalogo


def test_definicoes_carregam():
    dg.Definitions.validate_loadable(defs)
    jobs = {job.name for job in defs.resolve_all_job_defs()}
    assert {"carregar_gtfs", "atualizar_gold", "manutencao_iceberg"} <= jobs


def test_agendas_no_fuso_de_sao_paulo():
    agendas = {agenda.name: agenda for agenda in defs.schedules}
    assert {nome: agenda.cron_schedule for nome, agenda in agendas.items()} == {
        "gtfs_diario": "0 4 * * *",
        "gold_a_cada_15_min": "*/15 * * * *",
        "manutencao_diaria": "30 3 * * *",
    }
    assert {agenda.execution_timezone for agenda in agendas.values()} == {"America/Sao_Paulo"}


def test_agendas_pedem_o_job_certo():
    esperado = {
        "gtfs_diario": "carregar_gtfs",
        "gold_a_cada_15_min": "atualizar_gold",
        "manutencao_diaria": "manutencao_iceberg",
    }
    for agenda in defs.schedules:
        contexto = dg.build_schedule_context(
            scheduled_execution_time=datetime(2026, 12, 21, 4, 0, tzinfo=UTC)
        )
        resultado = agenda.evaluate_tick(contexto)
        assert len(resultado.run_requests) == 1
        assert agenda.job_name == esperado[agenda.name]


@pytest.mark.parametrize(
    ("valor", "esperado"), [(None, "RUNNING"), ("true", "RUNNING"), ("false", "STOPPED")]
)
def test_automacoes_ligadas_por_variavel_de_ambiente(valor, esperado):
    """O status padrão é lido na importação: cada caso roda num processo novo."""
    ambiente = {k: v for k, v in os.environ.items() if k != "AUTOMACOES_ATIVAS"}
    if valor is not None:
        ambiente["AUTOMACOES_ATIVAS"] = valor
    codigo = (
        "from onibus.orquestracao import defs\n"
        "print(sorted({a.default_status.value for a in defs.schedules}"
        " | {s.default_status.value for s in defs.sensors}))"
    )
    saida = subprocess.run(
        [sys.executable, "-c", codigo], env=ambiente, capture_output=True, text=True, check=True
    ).stdout
    assert saida.strip().splitlines()[-1] == str([esperado])


def test_linhagem_liga_gtfs_streaming_e_dbt():
    grafo = defs.resolve_asset_graph()
    chave = dg.AssetKey

    # Cada modelo do dbt vira um ativo [schema, nome].
    assert grafo.has(chave(["gold", "velocidade_linha_hora"]))
    assert grafo.has(chave(["intermediario", "int_deslocamentos"]))
    # As fontes do dbt apontam para os ativos produzidos fora do dbt.
    assert chave(["silver", "linhas"]) in grafo.get(chave(["staging", "stg_linhas"])).parent_keys
    assert (
        chave(["silver", "posicoes"]) in grafo.get(chave(["staging", "stg_posicoes"])).parent_keys
    )
    assert (
        chave(["redpanda", "onibus_posicoes"])
        in grafo.get(chave(["bronze", "posicoes"])).parent_keys
    )
    # Testes do dbt e verificações de atualização viram asset checks.
    assert (
        dg.AssetCheckKey(chave(["bronze", "posicoes"]), "recebendo_dados") in grafo.asset_check_keys
    )


def test_ativo_gtfs_carrega_e_depois_nao_regrava(catalogo_local, monkeypatch):
    from onibus import gtfs

    conteudo = _zip()  # o zip guarda a hora: gerado uma vez para o sha256 não mudar
    monkeypatch.setattr(gtfs, "baixar", lambda url: conteudo)
    recursos = {"catalogo": CatalogoIceberg()}

    primeira = dg.materialize([gtfs_sptrans], resources=recursos)
    assert primeira.success
    metadados = {
        e.materialization.asset_key.path[-1]: e.materialization.metadata
        for e in primeira.get_asset_materialization_events()
    }
    assert metadados["linhas"]["registros"].value == 3
    assert metadados["linhas"]["mudou"].value is True

    segunda = dg.materialize([gtfs_sptrans], resources=recursos)
    mudou = {
        e.materialization.metadata["mudou"].value
        for e in segunda.get_asset_materialization_events()
    }
    assert mudou == {False}


def test_sensor_pede_a_carga_inicial_so_uma_vez(catalogo_local):
    from onibus import gtfs

    contexto = dg.build_sensor_context(resources={"catalogo": CatalogoIceberg()})
    pedido = gtfs_carga_inicial(contexto)
    assert isinstance(pedido, dg.RunRequest)
    assert pedido.run_key == "carga-inicial"

    gtfs.carregar(catalogo_local, _zip())
    assert isinstance(gtfs_carga_inicial(contexto), dg.SkipReason)


class TrinoFalso(Trino):
    """Registra o SQL; só bronze.posicoes e silver.posicoes existem."""

    def consultar(self, sql):
        COMANDOS.append(sql)
        if "information_schema" in sql:
            return [(1,)] if "'posicoes'" in sql else []
        if "$files" in sql:
            return [(4 if sum("$files" in c for c in COMANDOS) % 2 else 1,)]
        return [(True,)]


COMANDOS: list[str] = []


def test_manutencao_compacta_e_expira_so_tabelas_existentes():
    COMANDOS.clear()
    resultado = manutencao_iceberg.execute_in_process(
        resources={"trino": TrinoFalso()},
        run_config={"ops": {"manter_tabelas": {"config": {"retencao": "7d"}}}},
    )
    assert resultado.success
    esperado = {
        "bronze.posicoes": {"arquivos_antes": 4, "arquivos_depois": 1},
        "silver.posicoes": {"arquivos_antes": 4, "arquivos_depois": 1},
    }
    assert resultado.output_for_node("manter_tabelas") == esperado
    [saida] = [e for e in resultado.all_node_events if e.event_type_value == "STEP_OUTPUT"]
    # O teste ponta a ponta lê estes números pela API do Dagster (scripts/dagster_ci.py).
    metadados = saida.event_specific_data.metadata
    assert metadados["arquivos"].value == esperado
    alteracoes = [c for c in COMANDOS if c.startswith("ALTER TABLE")]
    assert len(alteracoes) == 6
    assert (
        "ALTER TABLE bronze.posicoes EXECUTE optimize(file_size_threshold => '128MB')" in COMANDOS
    )
    assert (
        "ALTER TABLE silver.posicoes EXECUTE expire_snapshots(retention_threshold => '7d')"
        in COMANDOS
    )
    assert not any("posicoes_rejeitadas" in c or "int_deslocamentos" in c for c in alteracoes)
    assert len(TABELAS) == 4


@pytest.mark.parametrize(
    ("minutos_atras", "esperado"),
    [(None, (False, None)), (2, (True, 120.0)), (11, (False, 660.0))],
)
def test_avaliar_atualizacao(minutos_atras, esperado):
    agora = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    ultimo = None if minutos_atras is None else agora - timedelta(minutes=minutos_atras)
    assert avaliar_atualizacao(ultimo, agora, timedelta(minutes=10)) == esperado
