"""Cliente do Ollama: o modelo de linguagem aberto que roda na própria máquina (nada pago).

A resposta vem em JSON no formato pedido (saída estruturada do Ollama), com temperatura 0 e
semente fixa: a mesma pergunta dá o mesmo SQL.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

MODELO_PADRAO = "qwen3.5:4b"
URL_PADRAO = "http://localhost:11434"
# Em CPU, um modelo de 4B leva de 20 s a 1 min para ler o prompt e escrever o SQL.
TIMEOUT_PADRAO_S = 180.0
# O prompt com as tabelas tem uns 2 mil tokens; o padrão do Ollama (4096) fica apertado
# quando a resposta volta com o erro da tentativa anterior.
CONTEXTO_TOKENS = 8192


class ModeloIndisponivel(RuntimeError):
    """O Ollama não respondeu, não tem o modelo ou devolveu algo fora do formato."""


class ClienteOllama:
    def __init__(
        self,
        url: str = URL_PADRAO,
        modelo: str = MODELO_PADRAO,
        timeout_s: float = TIMEOUT_PADRAO_S,
        transporte: httpx.BaseTransport | None = None,
    ) -> None:
        self.modelo = modelo
        self._http = httpx.Client(base_url=url.rstrip("/"), timeout=timeout_s, transport=transporte)

    def conversar(self, mensagens: list[dict[str, str]], formato: dict[str, Any]) -> dict:
        """Manda a conversa e devolve o JSON da resposta, já no ``formato`` (JSON Schema)."""
        corpo = {
            "model": self.modelo,
            "messages": mensagens,
            "format": formato,
            "stream": False,
            # Modelos com raciocínio (como o Qwen 3.5) pensariam antes de cada resposta:
            # em CPU, isso multiplica o tempo sem melhorar um SQL curto.
            "think": False,
            "options": {"temperature": 0, "seed": 42, "num_ctx": CONTEXTO_TOKENS},
            "keep_alive": "30m",
        }
        try:
            resposta = self._http.post("/api/chat", json=corpo)
        except httpx.HTTPError as erro:
            raise ModeloIndisponivel(f"o Ollama não respondeu: {erro}") from erro
        if resposta.status_code == 404:
            raise ModeloIndisponivel(
                f"o Ollama não tem o modelo {self.modelo} (baixe com: ollama pull {self.modelo})"
            )
        if resposta.is_error:
            raise ModeloIndisponivel(
                f"o Ollama recusou o pedido ({resposta.status_code}): {resposta.text[:300]}"
            )
        try:
            conteudo = resposta.json()["message"]["content"]
            dados = json.loads(conteudo)
        except (ValueError, KeyError, TypeError) as erro:
            raise ModeloIndisponivel(f"resposta fora do formato: {resposta.text[:300]}") from erro
        if not isinstance(dados, dict):
            raise ModeloIndisponivel(f"resposta fora do formato: {conteudo[:300]}")
        return dados

    def fechar(self) -> None:
        self._http.close()
