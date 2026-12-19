"""Novas tentativas enquanto os serviços sobem (RustFS, catálogo, Redpanda).

Sem dependências e compatível com Python 3.10: também roda na imagem do Spark.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

log = logging.getLogger(__name__)


def com_retentativas(
    funcao: Callable[[], Any],
    descricao: str,
    *,
    tentativas: int = 30,
    espera: float = 2.0,
    dormir: Callable[[float], Any] = time.sleep,
) -> Any:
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
