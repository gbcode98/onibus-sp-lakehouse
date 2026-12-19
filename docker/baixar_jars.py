"""Baixa jars do Maven Central um de cada vez, com novas tentativas.

O Maven Central limita requisições (HTTP 429), principalmente vindas de runners de CI.
Uso: python3 baixar_jars.py <pasta de destino> <url> [<url> ...]
"""

import os
import sys
import time
import urllib.error
import urllib.request

TENTATIVAS = 8


def baixar(url: str, destino: str) -> None:
    caminho = os.path.join(destino, url.rsplit("/", 1)[1])
    for tentativa in range(1, TENTATIVAS + 1):
        try:
            with urllib.request.urlopen(url, timeout=120) as resposta, open(caminho, "wb") as f:
                f.write(resposta.read())
            os.chmod(caminho, 0o644)
            print(f"ok {os.path.basename(caminho)}", flush=True)
            return
        except (urllib.error.URLError, TimeoutError) as erro:
            codigo = getattr(erro, "code", None)
            if tentativa == TENTATIVAS or (codigo is not None and codigo != 429 and codigo < 500):
                raise
            espera = min(5 * 2 ** (tentativa - 1), 120)
            retry_after = getattr(erro, "headers", None) and erro.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                espera = max(espera, int(retry_after))
            print(f"{url}: {erro}; nova tentativa em {espera}s", flush=True)
            time.sleep(espera)


if __name__ == "__main__":
    for endereco in sys.argv[2:]:
        baixar(endereco, sys.argv[1])
