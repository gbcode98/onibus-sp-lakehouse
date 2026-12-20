"""Alertas: avisa quando um job falha ou quando uma verificação não passa.

O alerta sempre vai para o log do daemon. Com ``ALERTA_WEBHOOK_URL`` definida, também é
enviado por POST em JSON, com o texto em ``text`` (webhook do Slack) e em ``content``
(webhook do Discord).

Os sensores de alerta ficam sempre ligados: eles só leem o histórico do Dagster.
"""

import os
from typing import Any

import dagster as dg
import httpx

PREFIXO = "[onibus-sp-lakehouse]"


def enviar(url: str, mensagem: str) -> None:
    resposta = httpx.post(url, json={"text": mensagem, "content": mensagem}, timeout=10)
    resposta.raise_for_status()


def notificar(titulo: str, detalhes: list[str], log: Any) -> str:
    mensagem = "\n".join([f"{PREFIXO} {titulo}", *detalhes])
    log.error(mensagem)
    if url := os.environ.get("ALERTA_WEBHOOK_URL", "").strip():
        enviar(url, mensagem)
    return mensagem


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
    def alerta_falha(context: dg.RunFailureSensorContext) -> None:
        execucao = context.dagster_run
        notificar(
            f"o job {execucao.job_name} falhou",
            [f"execução {execucao.run_id}", context.failure_event.message or ""],
            context.log,
        )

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
        if not falhas:
            return dg.SkipReason("todas as verificações passaram")
        notificar(
            f"{len(falhas)} verificação(ões) sem passar em {execucao.job_name}",
            [f"execução {execucao.run_id}", *falhas],
            context.log,
        )
        return None

    return [alerta_falha, alerta_verificacoes]
