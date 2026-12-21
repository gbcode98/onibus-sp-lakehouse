"""Acesso ao catálogo Iceberg (REST) e ao armazenamento S3 (RustFS)."""

from __future__ import annotations

import logging

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table

from onibus import config

log = logging.getLogger(__name__)


def propriedades_do_ambiente() -> dict[str, str]:
    """Monta a configuração do pyiceberg a partir das variáveis de ambiente."""
    propriedades = {
        "type": "rest",
        "uri": config.texto("ICEBERG_REST_URI", "http://localhost:8181"),
    }
    if endpoint := config.texto("S3_ENDPOINT"):
        propriedades |= {
            "s3.endpoint": f"http://{endpoint}",
            "s3.access-key-id": config.texto("S3_ACCESS_KEY"),
            "s3.secret-access-key": config.texto("S3_SECRET_KEY"),
            "s3.region": config.texto("S3_REGION", "us-east-1"),
        }
    return propriedades


def evoluir_esquema(tabela: Table, esquema: Schema | pa.Schema) -> Table:
    """Acrescenta à tabela que já existe as colunas novas do esquema do código.

    ``create_table_if_not_exists`` devolve a tabela com o esquema antigo: sem isto, uma
    coluna nova seria descartada em silêncio (bronze) ou quebraria a carga (GTFS).
    """
    nomes = esquema.names if isinstance(esquema, pa.Schema) else [c.name for c in esquema.fields]
    if set(nomes) - {campo.name for campo in tabela.schema().fields}:
        with tabela.update_schema() as mudanca:
            mudanca.union_by_name(esquema)
        log.info("Esquema de %s atualizado", ".".join(tabela.name()))
    return tabela


def carregar_catalogo(propriedades: dict[str, str] | None = None) -> Catalog:
    return load_catalog("lakehouse", **(propriedades or propriedades_do_ambiente()))


def garantir_bucket() -> None:
    """Cria o bucket do lakehouse no RustFS se ele ainda não existir."""
    endpoint = config.texto("S3_ENDPOINT")
    if not endpoint:
        return
    from pyarrow import fs

    bucket = config.texto("S3_BUCKET", "lakehouse")
    s3 = fs.S3FileSystem(
        endpoint_override=endpoint,
        scheme="http",
        access_key=config.texto("S3_ACCESS_KEY"),
        secret_key=config.texto("S3_SECRET_KEY"),
        region=config.texto("S3_REGION", "us-east-1"),
        allow_bucket_creation=True,
    )
    if s3.get_file_info(bucket).type == fs.FileType.NotFound:
        s3.create_dir(bucket)
        log.info("Bucket %s criado", bucket)
