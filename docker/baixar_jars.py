"""Baixa jars do Maven Central um de cada vez, com novas tentativas.

O Maven Central limita requisições (HTTP 429), principalmente vindas de runners de CI. Quando ele
falha, o mesmo arquivo vem do espelho gratuito do Maven Central mantido pelo Google, na mesma
tentativa; só se as duas fontes falharem é que o script espera e tenta de novo.
Uso: python3 baixar_jars.py <pasta de destino> <url> [<url> ...]
"""

import os
import sys
import time
import urllib.error
import urllib.request

TENTATIVAS = 8
MAVEN_CENTRAL = "https://repo1.maven.org/maven2/"
ESPELHO = "https://maven-central.storage-download.googleapis.com/maven2/"


def fontes(url: str) -> list[str]:
    """O endereço pedido e, se for do Maven Central, o mesmo arquivo no espelho."""
    if url.startswith(MAVEN_CENTRAL):
        return [url, ESPELHO + url.removeprefix(MAVEN_CENTRAL)]
    return [url]


def _definitivo(erro: Exception) -> bool:
    """Erro HTTP que não melhora tentando de novo (404, 403...): só 429 e 5xx são passageiros."""
    codigo = getattr(erro, "code", None)
    return codigo is not None and codigo != 429 and codigo < 500


def baixar(url: str, destino: str, dormir=time.sleep) -> None:
    caminho = os.path.join(destino, url.rsplit("/", 1)[1])
    restantes = fontes(url)
    for tentativa in range(1, TENTATIVAS + 1):
        espera = min(5 * 2 ** (tentativa - 1), 120)
        for fonte in list(restantes):
            try:
                with urllib.request.urlopen(fonte, timeout=120) as resposta:
                    conteudo = resposta.read()
                with open(caminho, "wb") as f:
                    f.write(conteudo)
                os.chmod(caminho, 0o644)
                print(f"ok {os.path.basename(caminho)} ({fonte.split('/')[2]})", flush=True)
                return
            except (urllib.error.URLError, TimeoutError) as erro:
                print(f"{fonte}: {erro}", flush=True)
                ultimo_erro = erro
                if _definitivo(erro):
                    restantes.remove(fonte)
                    if not restantes:
                        raise
                    continue
                retry_after = getattr(erro, "headers", None) and erro.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    espera = max(espera, int(retry_after))
        if tentativa == TENTATIVAS:
            raise ultimo_erro
        print(f"nova tentativa em {espera}s", flush=True)
        dormir(espera)


if __name__ == "__main__":
    for endereco in sys.argv[2:]:
        baixar(endereco, sys.argv[1])
