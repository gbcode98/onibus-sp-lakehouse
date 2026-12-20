"""Recursos do Dagster: Trino (consultas e manutenção) e catálogo Iceberg (pyiceberg)."""

from __future__ import annotations

from contextlib import closing
from typing import Any

import dagster as dg
from pyiceberg.catalog import Catalog


class Trino(dg.ConfigurableResource):
    """Executa SQL no Trino, no catálogo ``lakehouse``."""

    host: str = "localhost"
    porta: int = 8088
    usuario: str = "dagster"
    catalogo: str = "lakehouse"

    def consultar(self, sql: str) -> list[tuple[Any, ...]]:
        import trino

        conexao = trino.dbapi.connect(
            host=self.host, port=self.porta, user=self.usuario, catalog=self.catalogo
        )
        with closing(conexao):
            cursor = conexao.cursor()
            cursor.execute(sql)
            return cursor.fetchall()

    def tabela_existe(self, tabela: str) -> bool:
        # information_schema não falha quando o schema ainda não existe (SHOW TABLES falha).
        schema, nome = tabela.split(".")
        return bool(
            self.consultar(
                "SELECT 1 FROM information_schema.tables "
                f"WHERE table_schema = '{schema}' AND table_name = '{nome}'"
            )
        )


class CatalogoIceberg(dg.ConfigurableResource):
    """Catálogo REST + RustFS, configurado pelas mesmas variáveis do resto da aplicação."""

    def carregar(self) -> Catalog:
        from onibus.catalogo import carregar_catalogo, garantir_bucket

        garantir_bucket()
        return carregar_catalogo()
