"""Conferências do Dagster no teste ponta a ponta, pela API GraphQL do webserver.

Roda dentro do container do webserver, que já tem o ``dagster-graphql``:

    docker compose exec -T dagster-webserver python - <comando> [args] < scripts/dagster_ci.py

Comandos:
    lancar JOB [...] [--config J] envia as execuções para a fila (quem executa é o daemon)
    esperar RUN_ID [...]          espera terminarem com --status (padrão SUCCESS)
    esperar-job JOB [--tag k=v]   espera uma execução do job (por exemplo, criada pelo sensor)
    em-sequencia RUN_ID [...]     confere que as execuções não se sobrepuseram (fila com limite 1)
    verificacoes RUN_ID [...]     confere que todas as verificações da execução passaram
    manutencao RUN_ID             confere os arquivos antes e depois da compactação
    contar JOB N [--tag k=v]      confere que o job teve exatamente N execuções
    daemon                        confere que todos os daemons estão saudáveis
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from typing import Any

PORTA = int(os.environ.get("DAGSTER_PORTA", "3000"))
URL = f"http://localhost:{PORTA}/graphql"
LOCAL = os.environ.get("DAGSTER_LOCAL", "onibus.orquestracao")
REPOSITORIO = "__repository__"
TERMINAIS = {"SUCCESS", "FAILURE", "CANCELED"}
TABELAS_MANUTENCAO = {
    "bronze.posicoes",
    "silver.posicoes",
    "silver.posicoes_rejeitadas",
    "intermediario.int_deslocamentos",
    "intermediario.int_passagens",
    "gold.velocidade_linha_hora",
    "gold.velocidade_grade_hora",
    "gold.headway_linha_hora",
    "gold.qualidade_hora",
}


def consultar(query: str, variaveis: dict[str, Any] | None = None) -> dict[str, Any]:
    pedido = urllib.request.Request(
        URL,
        json.dumps({"query": query, "variables": variaveis or {}}).encode(),
        {"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(pedido, timeout=60) as resposta:
        corpo = json.load(resposta)
    if corpo.get("errors"):
        raise RuntimeError(json.dumps(corpo["errors"], ensure_ascii=False))
    return corpo["data"]


def falhar(mensagem: str) -> None:
    print(f"FALHOU: {mensagem}", file=sys.stderr)
    sys.exit(1)


def execucao(run_id: str) -> dict[str, Any]:
    dados = consultar(
        """query($id: ID!) { runOrError(runId: $id) {
             __typename
             ... on Run { runId jobName status startTime endTime tags { key value } }
           } }""",
        {"id": run_id},
    )["runOrError"]
    if dados["__typename"] != "Run":
        falhar(f"execução {run_id} não encontrada")
    return dados


def eventos(run_id: str) -> list[dict[str, Any]]:
    dados = consultar(
        """query($id: ID!) { runOrError(runId: $id) { ... on Run { eventConnection {
             events {
               __typename
               ... on AssetCheckEvaluationEvent {
                 evaluation { checkName success assetKey { path } }
               }
               ... on ExecutionStepOutputEvent {
                 metadataEntries { label ... on JsonMetadataEntry { jsonString } }
               }
             }
           } } } }""",
        {"id": run_id},
    )
    return dados["runOrError"]["eventConnection"]["events"]


def execucoes_do_job(job: str) -> list[dict[str, Any]]:
    dados = consultar(
        """query($job: String!) { runsOrError(filter: {pipelineName: $job}) {
             ... on Runs { results { runId status startTime endTime tags { key value } } }
           } }""",
        {"job": job},
    )
    return dados["runsOrError"]["results"]


def descrever(run: dict[str, Any]) -> str:
    duracao = (run["endTime"] or time.time()) - (run["startTime"] or time.time())
    return f"{run.get('jobName', '')} {run['runId'][:8]} {run['status']} ({duracao:.0f}s)"


# ------------------------------------------------------------------ comandos


def lancar(jobs: list[str], config: dict[str, Any] | None) -> None:
    from dagster_graphql import DagsterGraphQLClient

    cliente = DagsterGraphQLClient("localhost", port_number=PORTA)
    ids = [
        cliente.submit_job_execution(
            job, repository_location_name=LOCAL, repository_name=REPOSITORIO, run_config=config
        )
        for job in jobs
    ]
    print(" ".join(ids))


def esperar(run_ids: list[str], limite_s: int, status: str = "SUCCESS") -> None:
    fim = time.monotonic() + limite_s
    pendentes = set(run_ids)
    while pendentes:
        for run_id in sorted(pendentes):
            run = execucao(run_id)
            if run["status"] in TERMINAIS:
                pendentes.discard(run_id)
                print(descrever(run), file=sys.stderr)
                if run["status"] != status:
                    falhar(f"execução {run_id} terminou com {run['status']}, esperado {status}")
        if pendentes and time.monotonic() > fim:
            falhar(f"execuções sem terminar em {limite_s}s: {sorted(pendentes)}")
        time.sleep(3)


def esperar_job(job: str, tag: str | None, limite_s: int) -> None:
    chave, _, valor = (tag or "").partition("=")
    fim = time.monotonic() + limite_s
    while time.monotonic() < fim:
        for run in execucoes_do_job(job):
            tags = {t["key"]: t["value"] for t in run["tags"]}
            if tag and tags.get(chave) != valor:
                continue
            esperar([run["runId"]], int(fim - time.monotonic()))
            print(run["runId"])
            return
        time.sleep(5)
    falhar(f"nenhuma execução de {job} ({tag}) em {limite_s}s")


def em_sequencia(run_ids: list[str]) -> None:
    runs = sorted((execucao(r) for r in run_ids), key=lambda r: r["startTime"])
    for anterior, seguinte in zip(runs, runs[1:], strict=False):
        print(
            f"{anterior['jobName']} terminou {anterior['endTime']:.1f}; "
            f"{seguinte['jobName']} começou {seguinte['startTime']:.1f}",
            file=sys.stderr,
        )
        if seguinte["startTime"] < anterior["endTime"]:
            falhar(f"{seguinte['jobName']} começou antes de {anterior['jobName']} terminar")


def verificacoes(run_ids: list[str], obrigatorias: list[str]) -> None:
    avaliacoes = [
        e["evaluation"]
        for run_id in run_ids
        for e in eventos(run_id)
        if e["__typename"] == "AssetCheckEvaluationEvent"
    ]
    nomes = {"/".join(a["assetKey"]["path"]) + ":" + a["checkName"] for a in avaliacoes}
    falhas = sorted(
        "/".join(a["assetKey"]["path"]) + ":" + a["checkName"]
        for a in avaliacoes
        if not a["success"]
    )
    print(f"{len(avaliacoes)} verificações, {len(falhas)} com falha", file=sys.stderr)
    if not avaliacoes:
        falhar("nenhuma verificação avaliada")
    if falhas:
        falhar(f"verificações com falha: {falhas}")
    if faltando := sorted(set(obrigatorias) - nomes):
        falhar(f"verificações que não rodaram: {faltando}")


def manutencao(run_id: str) -> None:
    arquivos = next(
        json.loads(m["jsonString"])
        for e in eventos(run_id)
        if e["__typename"] == "ExecutionStepOutputEvent"
        for m in e["metadataEntries"]
        if m["label"] == "arquivos"
    )
    for tabela, n in sorted(arquivos.items()):
        print(
            f"{tabela}: {n['arquivos_antes']} -> {n['arquivos_depois']} arquivos", file=sys.stderr
        )
    if faltando := sorted(TABELAS_MANUTENCAO - set(arquivos)):
        falhar(f"tabelas sem manutenção: {faltando}")
    incremental = arquivos["intermediario.int_deslocamentos"]
    if incremental["arquivos_depois"] >= incremental["arquivos_antes"]:
        falhar("a compactação não diminuiu os arquivos de int_deslocamentos")


def contar(job: str, esperado: int, tag: str | None) -> None:
    chave, _, valor = (tag or "").partition("=")
    runs = [
        run
        for run in execucoes_do_job(job)
        if not tag or {t["key"]: t["value"] for t in run["tags"]}.get(chave) == valor
    ]
    print(f"{job} ({tag or 'todas'}): {len(runs)} execução(ões)", file=sys.stderr)
    if len(runs) != esperado:
        falhar(f"{job} teve {len(runs)} execuções, esperado {esperado}")


def daemon() -> None:
    status = consultar(
        "{ instance { daemonHealth { allDaemonStatuses { daemonType healthy required } } } }"
    )["instance"]["daemonHealth"]["allDaemonStatuses"]
    for s in status:
        print(f"{s['daemonType']}: {'saudável' if s['healthy'] else 'PARADO'}", file=sys.stderr)
    if doentes := [s["daemonType"] for s in status if s["required"] and not s["healthy"]]:
        falhar(f"daemons parados: {doentes}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="comando", required=True)
    p = sub.add_parser("lancar")
    p.add_argument("jobs", nargs="+")
    p.add_argument("--config", type=json.loads)
    p = sub.add_parser("esperar")
    p.add_argument("run_ids", nargs="+")
    p.add_argument("--limite", type=int, default=900)
    p.add_argument("--status", default="SUCCESS", choices=sorted(TERMINAIS))
    p = sub.add_parser("esperar-job")
    p.add_argument("job")
    p.add_argument("--tag")
    p.add_argument("--limite", type=int, default=600)
    sub.add_parser("em-sequencia").add_argument("run_ids", nargs="+")
    p = sub.add_parser("verificacoes")
    p.add_argument("run_ids", nargs="+")
    p.add_argument("--obrigatoria", action="append", default=[])
    sub.add_parser("manutencao").add_argument("run_id")
    p = sub.add_parser("contar")
    p.add_argument("job")
    p.add_argument("esperado", type=int)
    p.add_argument("--tag")
    sub.add_parser("daemon")
    args = parser.parse_args()

    match args.comando:
        case "lancar":
            lancar(args.jobs, args.config)
        case "esperar":
            esperar(args.run_ids, args.limite, args.status)
        case "esperar-job":
            esperar_job(args.job, args.tag, args.limite)
        case "em-sequencia":
            em_sequencia(args.run_ids)
        case "verificacoes":
            verificacoes(args.run_ids, args.obrigatoria)
        case "manutencao":
            manutencao(args.run_id)
        case "contar":
            contar(args.job, args.esperado, args.tag)
        case "daemon":
            daemon()


if __name__ == "__main__":
    main()
