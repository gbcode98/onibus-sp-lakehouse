"""Alertas: avisa quando um job falha ou quando uma verificação não passa.

O alerta sempre vai para o log do daemon. Com ``ALERTA_WEBHOOK_URL`` definida, também é
enviado por POST em JSON, com o texto em ``text`` (webhook do Slack) e em ``content``
(webhook do Discord).

Os sensores de alerta ficam sempre ligados: eles só leem o histórico do Dagster.

Para não repetir o mesmo aviso a cada 15 minutos, cada sensor compara a execução com a
anterior do mesmo job: avisa quando algo passa a falhar (ou muda o que falha) e quando
volta ao normal.
"""

import os
from typing import Any

import dagster as dg
import httpx

PREFIXO = "[onibus-sp-lakehouse]"
TERMINADAS = [dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE]


def enviar(url: str, mensagem: str) -> None:
    resposta = httpx.post(url, json={"text": mensagem, "content": mensagem}, timeout=10)
    resposta.raise_for_status()


def notificar(titulo: str, detalhes: list[str], log: Any) -> str:
    mensagem = "\n".join([f"{PREFIXO} {titulo}", *detalhes])
    log.error(mensagem)
    if url := os.environ.get("ALERTA_WEBHOOK_URL", "").strip():
        try:
            enviar(url, mensagem)
        except httpx.HTTPError as erro:
            # Webhook errado não pode travar o sensor reenviando o mesmo evento. Sem o texto
            # do erro: o do httpx traz a URL, e a URL do webhook é um segredo.
            if isinstance(erro, httpx.HTTPStatusError):
                motivo = f"HTTP {erro.response.status_code}"
            else:
                motivo = type(erro).__name__
            log.error(f"{PREFIXO} não consegui enviar o alerta ao webhook ({motivo})")
    return mensagem


def execucao_anterior(instancia: dg.DagsterInstance, execucao: dg.DagsterRun) -> Any:
    """A última execução terminada do mesmo job antes desta (ou None)."""
    for anterior in instancia.get_runs(
        filters=dg.RunsFilter(job_name=execucao.job_name, statuses=TERMINADAS), limit=10
    ):
        if anterior.run_id != execucao.run_id:
            return anterior
    return None


def verificacoes_com_falha(instancia: dg.DagsterInstance, run_id: str) -> list[str]:
    registros = instancia.get_records_for_run(
        run_id=run_id, of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION
    ).records
    falhas = []
    for registro in registros:
        avaliacao = registro.event_log_entry.dagster_event.event_specific_data
        if not avaliacao.passed:
            ativo = "/".join(avaliacao.asset_key.path)
            falhas.append(f"{ativo}: {avaliacao.check_name} ({avaliacao.severity.value})")
    return sorted(falhas)


def criar_sensores(job_gold: Any) -> list[dg.SensorDefinition]:
    @dg.run_failure_sensor(
        name="alerta_falha",
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="Avisa quando qualquer job termina com falha.",
    )
    def alerta_falha(context: dg.RunFailureSensorContext) -> dg.SkipReason | None:
        execucao = context.dagster_run
        anterior = execucao_anterior(context.instance, execucao)
        if anterior is not None and anterior.status == dg.DagsterRunStatus.FAILURE:
            return dg.SkipReason(f"{execucao.job_name} já vinha falhando; aviso já enviado")
        # Um teste do dbt com severidade error derruba o dbt build: diz qual foi.
        falhas = verificacoes_com_falha(context.instance, execucao.run_id)
        notificar(
            f"o job {execucao.job_name} falhou",
            [f"execução {execucao.run_id}", context.failure_event.message or "", *falhas],
            context.log,
        )
        return None

    @dg.run_status_sensor(
        name="alerta_verificacoes",
        run_status=dg.DagsterRunStatus.SUCCESS,
        monitored_jobs=[job_gold],
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="Avisa quando uma verificação (testes do dbt, atualização) não passa.",
    )
    def alerta_verificacoes(context: dg.RunStatusSensorContext) -> dg.SkipReason | None:
        execucao = context.dagster_run
        falhas = verificacoes_com_falha(context.instance, execucao.run_id)
        anterior = execucao_anterior(context.instance, execucao)
        antes = (
            verificacoes_com_falha(context.instance, anterior.run_id)
            if anterior is not None and anterior.status == dg.DagsterRunStatus.SUCCESS
            else []
        )
        if falhas == antes:
            return dg.SkipReason(
                "mesmas falhas da execução anterior; aviso já enviado"
                if falhas
                else "todas as verificações passaram"
            )
        if not falhas:
            notificar(
                f"as verificações de {execucao.job_name} voltaram a passar",
                [f"execução {execucao.run_id}"],
                context.log,
            )
            return None
        notificar(
            f"{len(falhas)} verificação(ões) sem passar em {execucao.job_name}",
            [f"execução {execucao.run_id}", *falhas],
            context.log,
        )
        return None

    return [alerta_falha, alerta_verificacoes]
