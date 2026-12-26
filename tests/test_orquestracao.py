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
    with dg.instance_for_test() as instancia:
        for agenda in defs.schedules:
            with dg.build_schedule_context(
                instance=instancia,
                scheduled_execution_time=datetime(2026, 12, 21, 4, 0, tzinfo=UTC),
            ) as contexto:
                resultado = agenda.evaluate_tick(contexto)
            assert len(resultado.run_requests) == 1
            assert agenda.job_name == esperado[agenda.name]


def test_gold_nao_acumula_na_fila():
    from onibus.orquestracao import gold_a_cada_15_min

    with dg.instance_for_test() as instancia:
        instancia.add_run(
            dg.DagsterRun(
                job_name="atualizar_gold", run_id="anterior", status=dg.DagsterRunStatus.STARTED
            )
        )
        with dg.build_schedule_context(instance=instancia) as contexto:
            resultado = gold_a_cada_15_min.evaluate_tick(contexto)

    assert resultado.run_requests in (None, [])
    assert "ainda não terminou" in resultado.skip_message


@pytest.mark.parametrize(
    ("valor", "esperado"), [(None, "RUNNING"), ("true", "RUNNING"), ("false", "STOPPED")]
)
def test_automacoes_ligadas_por_variavel_de_ambiente(valor, esperado):
    """O status padrão é lido na importação: cada caso roda num processo novo."""
    ambiente = {k: v for k, v in os.environ.items() if k != "AUTOMACOES_ATIVAS"}
    if valor is not None:
        ambiente["AUTOMACOES_ATIVAS"] = valor
    # Os sensores de alerta ficam sempre ligados; a variável liga e desliga o resto.
    codigo = (
        "from onibus.orquestracao import defs\n"
        "print(sorted({a.default_status.value for a in defs.schedules}"
        " | {s.default_status.value for s in defs.sensors if not s.name.startswith('alerta')}))"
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

    with (
        dg.instance_for_test() as instancia,
        dg.build_sensor_context(
            instance=instancia, resources={"catalogo": CatalogoIceberg()}
        ) as contexto,
    ):
        antes = datetime.now(UTC)
        pedido = gtfs_carga_inicial(contexto)
        depois = datetime.now(UTC)
        assert isinstance(pedido, dg.RunRequest)
        # Muda a cada hora: se a primeira carga falhar, tenta de novo na hora seguinte. (A hora
        # pode virar durante a chamada: vale a de antes ou a de depois.)
        assert pedido.run_key in {f"carga-inicial-{m:%Y%m%d%H}" for m in (antes, depois)}

        # Com uma carga em andamento, não pede outra.
        instancia.add_run(
            dg.DagsterRun(
                job_name="carregar_gtfs", run_id="rodando", status=dg.DagsterRunStatus.STARTED
            )
        )
        assert isinstance(gtfs_carga_inicial(contexto), dg.SkipReason)

        gtfs.carregar(catalogo_local, _zip())
        assert "já carregado" in gtfs_carga_inicial(contexto).skip_message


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
    [otimizar] = [c for c in COMANDOS if c.startswith("ALTER TABLE bronze.posicoes")][:1]
    assert otimizar.startswith(
        "ALTER TABLE bronze.posicoes EXECUTE optimize(file_size_threshold => '128MB')"
        " WHERE capturado_em >= TIMESTAMP '"
    )
    assert (
        "ALTER TABLE silver.posicoes EXECUTE expire_snapshots(retention_threshold => '7d')"
        in COMANDOS
    )
    assert not any("posicoes_rejeitadas" in c or "int_deslocamentos" in c for c in alteracoes)
    assert {"intermediario.int_deslocamentos", "gold.velocidade_linha_hora"} <= set(TABELAS)


def test_compactacao_so_nos_dias_recentes():
    from datetime import date

    from onibus.orquestracao.manutencao import PARTICAO, ConfigManutencao, comandos

    hoje = date(2026, 12, 21)
    [otimizar, *_] = comandos("gold.headway_linha_hora", ConfigManutencao(), hoje)
    # Hoje e os dois dias anteriores, a partir da meia-noite UTC (o início da partição).
    assert otimizar.endswith("WHERE inicio_hora >= TIMESTAMP '2026-12-19 00:00:00 UTC'")
    [otimizar, *_] = comandos(
        "silver.posicoes_rejeitadas", ConfigManutencao(dias_compactados=1), hoje
    )
    assert otimizar.endswith("WHERE processado_em >= TIMESTAMP '2026-12-21 00:00:00 UTC'")
    # A virada do ano também.
    [otimizar, *_] = comandos("bronze.posicoes", ConfigManutencao(), date(2027, 1, 1))
    assert otimizar.endswith("WHERE capturado_em >= TIMESTAMP '2026-12-30 00:00:00 UTC'")
    # Toda tabela da manutenção tem a coluna da partição.
    assert set(PARTICAO) == set(TABELAS)


@pytest.mark.parametrize(
    ("minutos_atras", "esperado"),
    [(None, (False, None)), (2, (True, 120.0)), (11, (False, 660.0))],
)
def test_avaliar_atualizacao(minutos_atras, esperado):
    agora = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    ultimo = None if minutos_atras is None else agora - timedelta(minutes=minutos_atras)
    assert avaliar_atualizacao(ultimo, agora, timedelta(minutes=10)) == esperado


# ------------------------------------------------------------------- alertas


@pytest.fixture
def alertas_enviados(monkeypatch):
    from onibus.orquestracao import alertas

    enviados: list[tuple[str, str]] = []
    monkeypatch.setenv("ALERTA_WEBHOOK_URL", "http://alertas.teste/webhook")
    monkeypatch.setattr(alertas, "enviar", lambda url, msg: enviados.append((url, msg)))
    return enviados


def test_alerta_de_job_com_falha(alertas_enviados):
    from onibus.orquestracao.alertas import criar_sensores

    @dg.op
    def quebra():
        raise RuntimeError("API fora do ar")

    @dg.job
    def job_que_falha():
        quebra()

    instancia = dg.DagsterInstance.ephemeral()
    resultado = job_que_falha.execute_in_process(instance=instancia, raise_on_error=False)
    assert not resultado.success

    alerta_falha, _ = criar_sensores(job_que_falha)
    contexto = dg.build_run_status_sensor_context(
        sensor_name="alerta_falha",
        dagster_event=resultado.get_run_failure_event(),
        dagster_instance=instancia,
        dagster_run=resultado.dagster_run,
    ).for_run_failure()
    alerta_falha(contexto)

    [(url, mensagem)] = alertas_enviados
    assert url == "http://alertas.teste/webhook"
    assert "o job job_que_falha falhou" in mensagem
    assert resultado.run_id in mensagem

    # Falhou de novo logo depois: o aviso já foi dado, não repete a cada execução.
    segunda = job_que_falha.execute_in_process(instance=instancia, raise_on_error=False)
    contexto = dg.build_run_status_sensor_context(
        sensor_name="alerta_falha",
        dagster_event=segunda.get_run_failure_event(),
        dagster_instance=instancia,
        dagster_run=segunda.dagster_run,
    ).for_run_failure()
    assert "já vinha falhando" in alerta_falha(contexto).skip_message
    assert len(alertas_enviados) == 1


def test_alerta_de_verificacao_sem_passar(alertas_enviados):
    from onibus.orquestracao.alertas import criar_sensores
    from onibus.orquestracao.ativos import BRONZE, verificacao_de_atualizacao

    class TrinoParado(Trino):
        def consultar(self, sql):
            return [(datetime(2026, 12, 1, tzinfo=UTC),)]  # última gravação há semanas

    verificacao = verificacao_de_atualizacao(BRONZE, "ingerido_em", limite_min=10)
    job = dg.define_asset_job("verificar", selection=dg.AssetSelection.checks(verificacao))
    definicoes = dg.Definitions(
        assets=[dg.AssetSpec(BRONZE)],
        asset_checks=[verificacao],
        jobs=[job],
        resources={"trino": TrinoParado()},
    )
    instancia = dg.DagsterInstance.ephemeral()
    resultado = definicoes.resolve_job_def("verificar").execute_in_process(instance=instancia)
    assert resultado.success  # verificação que não passa não derruba a execução

    _, alerta_verificacoes = criar_sensores(job)
    contexto = dg.build_run_status_sensor_context(
        sensor_name="alerta_verificacoes",
        dagster_event=resultado.get_run_success_event(),
        dagster_instance=instancia,
        dagster_run=resultado.dagster_run,
    )
    assert alerta_verificacoes(contexto) is None

    [(_, mensagem)] = alertas_enviados
    assert "1 verificação(ões) sem passar em verificar" in mensagem
    assert "bronze/posicoes: recebendo_dados (ERROR)" in mensagem

    def avaliar_de_novo(trino):
        definicoes = dg.Definitions(
            assets=[dg.AssetSpec(BRONZE)],
            asset_checks=[verificacao],
            jobs=[job],
            resources={"trino": trino},
        )
        nova = definicoes.resolve_job_def("verificar").execute_in_process(instance=instancia)
        return alerta_verificacoes(
            dg.build_run_status_sensor_context(
                sensor_name="alerta_verificacoes",
                dagster_event=nova.get_run_success_event(),
                dagster_instance=instancia,
                dagster_run=nova.dagster_run,
            )
        )

    # A mesma falha na execução seguinte não gera outro aviso...
    assert "aviso já enviado" in avaliar_de_novo(TrinoParado()).skip_message
    assert len(alertas_enviados) == 1

    # ...e quando os dados voltam, avisa que normalizou.
    class TrinoEmDia(Trino):
        def consultar(self, sql):
            return [(datetime.now(UTC),)]

    assert avaliar_de_novo(TrinoEmDia()) is None
    assert "voltaram a passar" in alertas_enviados[-1][1]


def test_webhook_com_erro_nao_derruba_o_sensor(monkeypatch):
    import httpx

    from onibus.orquestracao import alertas

    monkeypatch.setenv("ALERTA_WEBHOOK_URL", "http://alertas.teste/errado")
    transporte = httpx.MockTransport(lambda r: httpx.Response(404))
    monkeypatch.setattr(
        alertas.httpx, "post", lambda *a, **k: httpx.Client(transport=transporte).post(*a, **k)
    )
    registrados = []

    class Log:
        def error(self, mensagem):
            registrados.append(mensagem)

    alertas.notificar("teste", ["detalhe"], Log())
    assert "não consegui enviar o alerta" in registrados[-1]
    assert "HTTP 404" in registrados[-1]
    # A URL do webhook é segredo: não vai para o log.
    assert not any("alertas.teste" in r for r in registrados)


def test_sem_webhook_o_alerta_so_vai_para_o_log(monkeypatch):
    from onibus.orquestracao import alertas

    monkeypatch.delenv("ALERTA_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(alertas, "enviar", lambda *_: pytest.fail("não devia enviar"))
    registrados = []

    class Log:
        def error(self, mensagem):
            registrados.append(mensagem)

    alertas.notificar("teste", ["detalhe"], Log())
    assert registrados == ["[onibus-sp-lakehouse] teste\ndetalhe"]
