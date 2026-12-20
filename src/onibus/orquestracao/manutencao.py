"""Manutenção das tabelas Iceberg que mais recebem gravações.

Streaming e merges incrementais deixam muitos arquivos pequenos e muitos snapshots.
Uma vez por dia, para cada tabela:

1. ``optimize``: reescreve os arquivos pequenos em arquivos maiores (e aplica os deletes
   pendentes dos merges);
2. ``expire_snapshots``: apaga snapshots mais velhos que a retenção;
3. ``remove_orphan_files``: apaga arquivos que nenhum snapshot referencia mais.

A retenção padrão (3 dias) precisa ser maior que o tempo de um reprocessamento do Spark:
a gravação idempotente da silver consulta os snapshots recentes para saber qual foi o
último lote gravado.
"""

import dagster as dg

from onibus.orquestracao.recursos import Trino

# Todas recebem escrita contínua: o streaming a cada micro-lote, o dbt a cada 15 min.
TABELAS = (
    "bronze.posicoes",
    "silver.posicoes",
    "silver.posicoes_rejeitadas",
    "intermediario.int_deslocamentos",
    "intermediario.int_passagens",
    "gold.velocidade_linha_hora",
    "gold.velocidade_grade_hora",
    "gold.headway_linha_hora",
    "gold.qualidade_hora",
)


class ConfigManutencao(dg.Config):
    retencao: str = "3d"
    tamanho_minimo: str = "128MB"


def comandos(tabela: str, config: ConfigManutencao) -> list[str]:
    executar = f"ALTER TABLE {tabela} EXECUTE"
    return [
        f"{executar} optimize(file_size_threshold => '{config.tamanho_minimo}')",
        f"{executar} expire_snapshots(retention_threshold => '{config.retencao}')",
        f"{executar} remove_orphan_files(retention_threshold => '{config.retencao}')",
    ]


def contar_arquivos(trino: Trino, tabela: str) -> int:
    schema, nome = tabela.split(".")
    [(total,)] = trino.consultar(f'SELECT count(*) FROM {schema}."{nome}$files"')
    return int(total)


@dg.op(description="optimize, expire_snapshots e remove_orphan_files nas tabelas quentes.")
def manter_tabelas(
    context: dg.OpExecutionContext, config: ConfigManutencao, trino: Trino
) -> dg.Output[dict[str, dict[str, int]]]:
    resultado: dict[str, dict[str, int]] = {}
    for tabela in TABELAS:
        if not trino.tabela_existe(tabela):
            context.log.warning(f"{tabela} ainda não existe; pulando")
            continue
        antes = contar_arquivos(trino, tabela)
        for sql in comandos(tabela, config):
            trino.consultar(sql)
        depois = contar_arquivos(trino, tabela)
        resultado[tabela] = {"arquivos_antes": antes, "arquivos_depois": depois}
        context.log.info(f"{tabela}: {antes} -> {depois} arquivos")
    return dg.Output(
        resultado,
        metadata={
            "arquivos": dg.MetadataValue.json(resultado),
            **{
                tabela: f"{n['arquivos_antes']} -> {n['arquivos_depois']} arquivos"
                for tabela, n in resultado.items()
            },
        },
    )


@dg.job(
    description="Compacta arquivos e limpa snapshots das tabelas Iceberg.",
    tags={"lakehouse/escrita": "trino"},
)
def manutencao_iceberg() -> None:
    manter_tabelas()
