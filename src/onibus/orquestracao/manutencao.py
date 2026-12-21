"""Manutenção das tabelas Iceberg que mais recebem gravações.

Streaming e merges incrementais deixam muitos arquivos pequenos e muitos snapshots.
Uma vez por dia, para cada tabela:

1. ``optimize``: reescreve os arquivos pequenos em arquivos maiores (e aplica os deletes
   pendentes dos merges). Só nas partições dos últimos dias: um dia inteiro de uma tabela
   média continua abaixo do tamanho mínimo mesmo compactado, e sem o filtro a tabela
   inteira seria reescrita toda noite. Os dias mais antigos não recebem gravação nova;
   as atrasadas (a silver aceita até 60 min de atraso) caem nos dias recentes;
2. ``expire_snapshots``: apaga snapshots mais velhos que a retenção;
3. ``remove_orphan_files``: apaga arquivos que nenhum snapshot referencia mais.

A retenção padrão (3 dias) precisa ser maior que o tempo de um reprocessamento do Spark:
a gravação idempotente da silver consulta os snapshots recentes para saber qual foi o
último lote gravado.
"""

from datetime import UTC, date, datetime, timedelta

import dagster as dg

from onibus.orquestracao.recursos import Trino

# Todas recebem escrita contínua: o streaming a cada micro-lote, o dbt a cada 15 min.
# Cada uma com a coluna da partição por dia, que limita o optimize aos dias recentes.
PARTICAO = {
    "bronze.posicoes": "capturado_em",
    "silver.posicoes": "posicao_em",
    "silver.posicoes_rejeitadas": "processado_em",
    "intermediario.int_deslocamentos": "posicao_em",
    "intermediario.int_passagens": "passagem_em",
    "gold.velocidade_linha_hora": "inicio_hora",
    "gold.velocidade_grade_hora": "inicio_hora",
    "gold.headway_linha_hora": "inicio_hora",
    "gold.qualidade_hora": "inicio_hora",
}
TABELAS = tuple(PARTICAO)


class ConfigManutencao(dg.Config):
    retencao: str = "3d"
    tamanho_minimo: str = "128MB"
    # Hoje e os dois dias anteriores (em UTC, o dia da partição).
    dias_compactados: int = 3


def inicio_da_compactacao(hoje: date, dias: int) -> str:
    """Meia-noite UTC do primeiro dia compactado. Alinhada ao início da partição por dia,
    o Trino aplica o filtro partição a partição."""
    primeiro = hoje - timedelta(days=max(dias, 1) - 1)
    return f"TIMESTAMP '{primeiro.isoformat()} 00:00:00 UTC'"


def comandos(tabela: str, config: ConfigManutencao, hoje: date | None = None) -> list[str]:
    executar = f"ALTER TABLE {tabela} EXECUTE"
    hoje = hoje or datetime.now(UTC).date()
    desde = inicio_da_compactacao(hoje, config.dias_compactados)
    return [
        f"{executar} optimize(file_size_threshold => '{config.tamanho_minimo}')"
        f" WHERE {PARTICAO[tabela]} >= {desde}",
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
