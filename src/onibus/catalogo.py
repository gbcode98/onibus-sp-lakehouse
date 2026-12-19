"""Acesso ao catálogo Iceberg (REST) e ao armazenamento S3 (RustFS)."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

from pyiceberg.catalog import Catalog, load_catalog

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


def com_retentativas[T](
    funcao: Callable[[], T],
    descricao: str,
    *,
    tentativas: int = 30,
    espera: float = 2.0,
    dormir: Callable[[float], Any] = time.sleep,
) -> T:
    """Repete ``funcao`` enquanto os serviços sobem (RustFS, catálogo, Redpanda)."""
    for tentativa in range(1, tentativas + 1):
        try:
            return funcao()
        except Exception as erro:
            if tentativa == tentativas:
                raise
            log.info(
                "%s ainda indisponível (%s); tentativa %d/%d",
                descricao,
                erro,
                tentativa,
                tentativas,
            )
            dormir(espera)
    raise AssertionError("inalcançável")
