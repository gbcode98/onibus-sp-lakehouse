"""Cliente da API Olho Vivo (SPTrans) e conversão da resposta em eventos por veículo.

Documentação: https://www.sptrans.com.br/desenvolvedores/api-do-olho-vivo-guia-de-referencia/
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

import httpx

URL_PADRAO = "https://api.olhovivo.sptrans.com.br/v2.1"

log = logging.getLogger(__name__)


class ErroAutenticacao(RuntimeError):
    """O token está vazio ou foi recusado pela API."""


class RespostaSemPosicoes(RuntimeError):
    """Falha passageira: a API respondeu sem o objeto de posições (às vezes vem ``null``)
    ou deu erro no login."""


class ClienteOlhoVivo:
    """Autentica com o token e consulta as posições de todos os veículos.

    A sessão é mantida por cookie; o ``httpx.Client`` guarda o cookie entre as chamadas.
    """

    def __init__(
        self,
        token: str,
        url_base: str = URL_PADRAO,
        *,
        transporte: httpx.BaseTransport | None = None,
        timeout: float = 30.0,
    ) -> None:
        if not token:
            raise ErroAutenticacao(
                "SPTRANS_TOKEN está vazio. Gere um token em "
                "https://www.sptrans.com.br/desenvolvedores/ ou use FONTE=simulacao."
            )
        self._token = token
        self._http = httpx.Client(base_url=url_base, timeout=timeout, transport=transporte)
        self._autenticado = False

    def autenticar(self) -> None:
        resposta = self._http.post("/Login/Autenticar", params={"token": self._token})
        if resposta.is_error:
            # Sem raise_for_status: a mensagem dele traz a URL, e a URL traz o token. Erro do
            # servidor é passageiro, e não token recusado: nova tentativa no intervalo normal.
            raise RespostaSemPosicoes(f"A API Olho Vivo respondeu {resposta.status_code} ao login.")
        if resposta.json() is not True:
            raise ErroAutenticacao(
                "A API Olho Vivo recusou o token (SPTRANS_TOKEN). Confira o aplicativo em "
                "https://www.sptrans.com.br/desenvolvedores/ ou use FONTE=simulacao."
            )
        self._autenticado = True
        log.info("Autenticado na API Olho Vivo")

    def posicoes(self) -> dict[str, Any]:
        """``GET /Posicao``: última posição conhecida de todos os veículos em operação."""
        if not self._autenticado:
            self.autenticar()
        resposta = self._http.get("/Posicao")
        if resposta.status_code == 401:
            # A sessão expirou: autentica de novo e tenta mais uma vez.
            self.autenticar()
            resposta = self._http.get("/Posicao")
        resposta.raise_for_status()
        try:
            dados = resposta.json()
        except ValueError:  # corpo vazio ou cortado
            dados = None
        if not isinstance(dados, dict):
            # Visto ao vivo: um ``null`` isolado entre capturas normais. Por garantia, a
            # próxima chamada faz o login de novo.
            self._autenticado = False
            raise RespostaSemPosicoes(
                f"A API Olho Vivo respondeu sem posições ({resposta.text[:40]!r})."
            )
        return dados

    def fechar(self) -> None:
        self._http.close()


def instante_utc(texto: str | None) -> datetime | None:
    """Converte o ISO 8601 da API (``2026-12-19T14:30:31Z``) em datetime com fuso."""
    if not texto:
        return None
    try:
        return datetime.fromisoformat(texto)
    except (TypeError, ValueError):
        log.warning("Horário inválido ignorado: %r", texto)
        return None


def achatar(resposta: dict[str, Any], capturado_em: datetime) -> list[dict[str, Any]]:
    """Transforma a resposta de ``/Posicao`` (linhas → veículos) em um evento por veículo.

    Os nomes curtos da API viram nomes legíveis. O prefixo vira texto porque a própria
    documentação o mostra ora como número, ora como texto.
    """
    eventos: list[dict[str, Any]] = []
    for linha in resposta.get("l") or []:
        for veiculo in linha.get("vs") or []:
            prefixo = veiculo.get("p")
            posicao_em = instante_utc(veiculo.get("ta"))
            eventos.append(
                {
                    "capturado_em": capturado_em.isoformat(),
                    "hora_referencia": resposta.get("hr"),
                    "letreiro": linha.get("c"),
                    "codigo_linha": linha.get("cl"),
                    "sentido": linha.get("sl"),
                    "destino": linha.get("lt0"),
                    "origem": linha.get("lt1"),
                    "prefixo": None if prefixo is None else str(prefixo),
                    "acessivel": veiculo.get("a"),
                    "posicao_em": posicao_em.isoformat() if posicao_em else None,
                    "latitude": veiculo.get("py"),
                    "longitude": veiculo.get("px"),
                }
            )
    return eventos
