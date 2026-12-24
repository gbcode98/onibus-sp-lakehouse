"""Trava do SQL gerado pelo modelo: só uma consulta, só leitura, só as tabelas da gold.

O texto do modelo nunca vai direto para o Trino. Ele é lido pelo sqlglot e precisa ser uma
única consulta (SELECT, com ou sem WITH, UNION...) que só leia as tabelas do catálogo das
perguntas. O que roda é o SQL regerado a partir dessa árvore já conferida (sem comentários),
com um LIMIT. Do lado do Trino, o usuário ``perguntas`` só enxerga o catálogo ``leitura``
(as mesmas tabelas, com o conector só de leitura) e nele só a gold
(``docker/trino/rules.json``): mesmo que algo passe por aqui, não escreve nem lê o resto.
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from onibus.perguntas.catalogo import ESQUEMA, TABELAS

# Catálogo do usuário "perguntas" no Trino (docker/trino/catalog/leitura.properties).
CATALOGO_TRINO = "leitura"
LIMITE_DE_LINHAS = 200


class SqlRecusado(ValueError):
    """O SQL não passou na trava; a mensagem diz o motivo (volta para o modelo corrigir)."""


def validar(sql: str, limite: int = LIMITE_DE_LINHAS) -> str:
    """O SQL que pode ir para o Trino, ou ``SqlRecusado``."""
    texto = sql.strip().rstrip(";").strip()
    if not texto:
        raise SqlRecusado("o SQL está vazio")
    try:
        comandos = [c for c in sqlglot.parse(texto, read="trino") if c is not None]
    except ParseError as erro:
        raise SqlRecusado(f"o SQL não é válido: {_primeira_linha(erro)}") from erro
    if len(comandos) != 1:
        raise SqlRecusado("mande uma única consulta, sem ';' separando comandos")
    consulta = comandos[0]
    if not isinstance(consulta, exp.Query):
        raise SqlRecusado("só é permitido SELECT")

    # Os nomes dos WITH valem como tabelas, só sem esquema.
    ctes = {_nome(cte.alias) for cte in consulta.find_all(exp.CTE)}
    for no in consulta.walk():
        if isinstance(no, exp.Table):
            _conferir_tabela(no, ctes)
        elif isinstance(no, exp.Dot) and isinstance(no.expression, exp.Func):
            # system.query(...), lakehouse.system.alguma_coisa(...): só funções nativas.
            raise SqlRecusado(f"função não permitida: {no.sql(dialect='trino')}")
        elif isinstance(no, exp.DML | exp.DDL | exp.Command | exp.Set):
            raise SqlRecusado("só é permitido SELECT")

    consulta = consulta.limit(min(_limite_atual(consulta) or limite, limite))
    return consulta.sql(dialect="trino", comments=False)


def formatar(sql: str) -> str:
    """O SQL em várias linhas, para ler na tela (o modelo costuma escrever numa linha só)."""
    try:
        return sqlglot.transpile(sql, read="trino", write="trino", pretty=True)[0]
    except (ParseError, IndexError):
        return sql


def _conferir_tabela(tabela: exp.Table, ctes: set[str]) -> None:
    if not isinstance(tabela.this, exp.Identifier):
        # TABLE(system.query(...)) e outras funções de tabela.
        raise SqlRecusado(f"origem não permitida: {tabela.sql(dialect='trino')}")
    nome, esquema, catalogo = _nome(tabela.name), _nome(tabela.db), _nome(tabela.catalog)
    if not esquema and not catalogo and nome in ctes:
        return
    if nome in TABELAS and esquema in ("", ESQUEMA) and catalogo in ("", CATALOGO_TRINO):
        # Sem esquema, o Trino procuraria no esquema da sessão: completa com gold.
        tabela.set("db", exp.to_identifier(ESQUEMA))
        return
    permitidas = ", ".join(f"{ESQUEMA}.{t}" for t in TABELAS)
    raise SqlRecusado(f"tabela não permitida: {tabela.sql(dialect='trino')} (use só {permitidas})")


def _limite_atual(consulta: exp.Query) -> int | None:
    """O LIMIT (ou FETCH FIRST) que o modelo já pôs, se for um número."""
    atual = consulta.args.get("limit")
    if atual is None:
        return None
    valor = atual.args.get("expression") or atual.args.get("count")
    if isinstance(valor, exp.Literal) and valor.is_int:
        return max(int(valor.this), 1)
    return None


def _nome(identificador: str | None) -> str:
    # O Trino não diferencia maiúsculas nos nomes de tabela.
    return (identificador or "").lower()


def _primeira_linha(erro: Exception) -> str:
    return str(erro).splitlines()[0][:200]
