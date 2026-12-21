"""Confere as perguntas em linguagem natural na stack de pé (roda no container do painel).

1. O catálogo que o modelo vê tem exatamente as colunas da gold no Trino.
2. O usuário ``perguntas`` do Trino só lê a gold, mesmo sem passar pela trava do SQL: no
   catálogo ``leitura``, só de leitura, e sem acesso ao ``lakehouse``.
3. O modelo de verdade (Ollama) responde perguntas com SQL que roda no Trino.

Uso: docker compose exec -T painel python - < scripts/conferir_perguntas.py
"""

from __future__ import annotations

import os
import sys
import time

from onibus.painel.dados import Trino
from onibus.perguntas import catalogo
from onibus.perguntas.responder import (
    ConsultaInvalida,
    TrinoPerguntas,
    cliente_padrao,
    conexao_padrao,
    perguntar,
)

HOST, PORTA = os.environ["TRINO_HOST"], int(os.environ["TRINO_PORT"])
falhas: list[str] = []


def conferir(condicao: bool, mensagem: str) -> None:
    print(("ok    " if condicao else "FALHA ") + mensagem, flush=True)
    if not condicao:
        falhas.append(mensagem)


def colunas_da_gold() -> None:
    df = Trino(HOST, PORTA).consultar(
        "SELECT table_name, column_name FROM lakehouse.information_schema.columns "
        "WHERE table_schema = 'gold'"
    )
    reais = {t: set(df.loc[df.table_name == t, "column_name"]) for t in set(df.table_name)}
    for tabela in catalogo.TABELAS.values():
        vistas = {c.nome for c in tabela.colunas}
        conferir(
            vistas == reais.get(tabela.nome, set()),
            f"catálogo de gold.{tabela.nome} igual ao Trino "
            f"(só no catálogo: {sorted(vistas - reais.get(tabela.nome, set()))}; "
            f"só no Trino: {sorted(reais.get(tabela.nome, set()) - vistas)})",
        )
    conferir(
        set(reais) == set(catalogo.TABELAS),
        f"todas as tabelas da gold no catálogo: {sorted(reais)}",
    )


def usuario_so_leitura() -> None:
    # Direto no Trino, sem a trava: quem segura aqui são as regras de docker/trino/rules.json
    # e o conector só de leitura do catálogo "leitura".
    con = TrinoPerguntas(HOST, PORTA)
    n = con.consultar("SELECT count(*) AS n FROM leitura.gold.qualidade_hora").iloc[0, 0]
    conferir(n > 0, f"perguntas lê a gold ({n} linhas em qualidade_hora)")
    proibidos = {
        "usar o catálogo lakehouse": "SELECT count(*) FROM lakehouse.gold.qualidade_hora",
        "ler a silver": "SELECT count(*) FROM leitura.silver.posicoes",
        "ler a staging": "SELECT count(*) FROM leitura.staging.stg_posicoes",
        "ler o catálogo system": "SELECT count(*) FROM system.runtime.queries",
        "apagar tabela": "DROP TABLE leitura.gold.qualidade_hora",
        "apagar linhas": "DELETE FROM leitura.gold.qualidade_hora",
        "inserir": "INSERT INTO leitura.gold.qualidade_hora "
        "SELECT * FROM leitura.gold.qualidade_hora LIMIT 1",
        "criar tabela": "CREATE TABLE leitura.gold.invasora AS SELECT 1 AS x",
        # As regras por arquivo não controlam procedimentos de tabela: quem nega é o conector.
        "compactar": "ALTER TABLE leitura.gold.qualidade_hora EXECUTE optimize",
        "expirar snapshots": "ALTER TABLE leitura.gold.qualidade_hora "
        "EXECUTE expire_snapshots(retention_threshold => '30d')",
        # Se as regras falhassem, daria erro de local inexistente (nada é registrado).
        "chamar procedimento": "CALL leitura.system.register_table("
        "'gold', 'invasora', 's3://lakehouse/nao-existe')",
        "função de tabela": "SELECT * FROM TABLE(leitura.system.table_changes("
        "'gold', 'qualidade_hora', 0, 1))",
    }
    for nome, sql in proibidos.items():
        try:
            con.consultar(sql)
        except ConsultaInvalida as erro:
            # Só vale a recusa das regras de acesso (um erro qualquer não prova nada).
            mensagem = str(erro).splitlines()[0][:150]
            conferir("Access Denied" in mensagem, f"perguntas não pode {nome}: {mensagem}")
        else:
            conferir(False, f"perguntas não pode {nome} (o Trino aceitou: {sql})")
    depois = con.consultar("SELECT count(*) AS n FROM leitura.gold.qualidade_hora").iloc[0, 0]
    conferir(depois == n, "a gold ficou igual depois das tentativas")


def modelo_de_verdade() -> None:
    modelo, conexao = cliente_padrao(), conexao_padrao()
    print(f"modelo: {modelo.modelo}", flush=True)
    # (pergunta, precisa voltar com linhas?)
    # Diferentes dos exemplos do prompt: o modelo não pode só copiar.
    perguntas = [
        ("Qual a velocidade média de cada linha nas últimas 3 horas?", True),
        ("Qual a porcentagem de posições recusadas em cada hora?", True),
        ("Quais linhas tiveram mais buracos de horário?", False),
    ]
    for pergunta, com_linhas in perguntas:
        inicio = time.monotonic()
        r = perguntar(pergunta, modelo, conexao)
        print(
            f"\n{pergunta} ({time.monotonic() - inicio:.0f} s, {r.tentativas} tentativa(s))\n"
            f"  sql: {r.sql}\n  resposta: {r.resposta}\n  erro: {r.erro}",
            flush=True,
        )
        if r.dados is not None:
            print(r.dados.head(10).to_string(index=False), flush=True)
        conferir(r.respondida, f"SQL do modelo rodou no Trino: {pergunta}")
        if com_linhas:
            conferir(r.dados is not None and not r.dados.empty, f"com resultado: {pergunta}")
    modelo.fechar()


etapas = sys.argv[1:] or ["colunas", "acesso", "modelo"]
if "colunas" in etapas:
    colunas_da_gold()
if "acesso" in etapas:
    usuario_so_leitura()
if "modelo" in etapas:
    modelo_de_verdade()
if falhas:
    sys.exit(f"\n{len(falhas)} conferência(s) falharam")
print("\nperguntas OK")
