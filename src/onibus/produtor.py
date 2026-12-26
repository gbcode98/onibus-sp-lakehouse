"""Produtor: captura as posições e publica um evento por veículo no Redpanda (Kafka).

A chave da mensagem é o prefixo do veículo. Assim, todas as posições de um mesmo ônibus
caem na mesma partição e chegam em ordem.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from typing import Any, Protocol

from onibus.fontes import Fonte
from onibus.sptrans import ErroAutenticacao, RespostaSemPosicoes, achatar

log = logging.getLogger(__name__)

# Nenhuma posição publicada ainda (diferente de uma posição sem horário, ``None``).
_NENHUMA = object()


class ProdutorKafka(Protocol):
    def produce(
        self, topic: str, value: bytes, key: bytes, timestamp: int, on_delivery: Any
    ) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self, timeout: float) -> int: ...


class Produtor:
    """Um ciclo = uma captura da fonte, publicada no tópico.

    A API devolve a *última* posição de cada veículo; quem não transmitiu desde a consulta
    anterior volta repetido. Com ``deduplicar`` ligado, só sai evento quando o horário da
    posição (``posicao_em``) muda. A comparação é por prefixo e linha: a API às vezes mostra
    dois ônibus de mesmo prefixo, em linhas diferentes, um em cada consulta, e comparar só
    pelo prefixo publicaria de novo a posição parada de um deles a cada alternância.
    """

    def __init__(
        self, fonte: Fonte, kafka: ProdutorKafka, topico: str, *, deduplicar: bool = True
    ) -> None:
        self._fonte = fonte
        self._kafka = kafka
        self._topico = topico
        self._deduplicar = deduplicar
        self._ultima_posicao: dict[tuple[str, str | None], str | None] = {}
        self.falhas_entrega = 0

    def _ao_entregar(
        self, erro: Any, veiculo: tuple[str, str | None], posicao_em: str | None
    ) -> None:
        if erro is not None:
            self.falhas_entrega += 1
            log.error("Falha ao entregar mensagem: %s", erro)
            # Esquece a posição desse ônibus (se ainda for a última publicada): se a API ainda
            # a devolver, ela é enviada de novo na próxima captura.
            if self._ultima_posicao.get(veiculo, _NENHUMA) == posicao_em:
                del self._ultima_posicao[veiculo]

    def ciclo(self) -> int:
        capturado_em, resposta = self._fonte.capturar()
        eventos = achatar(resposta, capturado_em)
        timestamp_ms = int(capturado_em.timestamp() * 1000)
        enviados = 0
        for evento in eventos:
            prefixo = evento["prefixo"]
            if prefixo is None:
                continue
            veiculo = (prefixo, evento["letreiro"])
            posicao_em = evento["posicao_em"]
            if self._deduplicar and self._ultima_posicao.get(veiculo, _NENHUMA) == posicao_em:
                continue
            # Se o produce falhar (fila local cheia com o Redpanda fora), a posição não fica
            # marcada como enviada; se a entrega falhar depois, _ao_entregar desmarca.
            self._kafka.produce(
                self._topico,
                value=json.dumps(evento, ensure_ascii=False).encode(),
                key=prefixo.encode(),
                timestamp=timestamp_ms,
                on_delivery=lambda erro, _mensagem, v=veiculo, p=posicao_em: self._ao_entregar(
                    erro, v, p
                ),
            )
            self._ultima_posicao[veiculo] = posicao_em
            self._kafka.poll(0)
            enviados += 1
        pendentes = self._kafka.flush(30)
        if pendentes:
            log.warning("%d mensagens ainda na fila após o flush", pendentes)
        log.info(
            "Captura %s: %d veículos, %d eventos novos publicados (%d falhas de entrega até agora)",
            capturado_em.isoformat(timespec="seconds"),
            len(eventos),
            enviados,
            self.falhas_entrega,
        )
        return enviados


ESPERA_MAXIMA_S = 600


def rodar(
    produtor: Produtor,
    intervalo_segundos: float,
    parar: Callable[[], bool],
    dormir: Callable[[float], None] = time.sleep,
) -> None:
    """Roda ciclos a cada ``intervalo_segundos``. Uma falha na captura não derruba o produtor.

    Token recusado não se resolve sozinho em 30 s: a espera dobra a cada recusa seguida, até
    10 min, e o log traz só a mensagem, sem o traceback.
    """
    recusas = 0
    while not parar():
        inicio = time.monotonic()
        espera = intervalo_segundos
        try:
            produtor.ciclo()
            recusas = 0
        except ErroAutenticacao as erro:
            recusas += 1
            espera = min(max(intervalo_segundos, 1) * 2**recusas, ESPERA_MAXIMA_S)
            log.error("%s Nova tentativa em %.0f s.", erro, espera)
        except RespostaSemPosicoes as erro:  # falha passageira da API: aviso, sem traceback
            log.warning("%s Tento de novo no próximo intervalo.", erro)
        except Exception:
            log.exception("Falha no ciclo de captura; tento de novo no próximo intervalo")
        restante = espera - (time.monotonic() - inicio)
        if restante > 0 and not parar():
            dormir(restante)
