"""De onde vêm as capturas: a API ao vivo ou uma gravação reproduzida em loop.

Uma gravação é um arquivo JSON Lines (opcionalmente .gz) com uma captura por linha:
``{"capturado_em": "<ISO 8601>", "resposta": <JSON cru de GET /Posicao>}``.
"""

from __future__ import annotations

import copy
import gzip
import json
import logging
from collections.abc import Callable, Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import IO, Any, Protocol

from onibus.sptrans import ClienteOlhoVivo, instante_utc

Captura = tuple[datetime, dict[str, Any]]

log = logging.getLogger(__name__)


def agora() -> datetime:
    return datetime.now(UTC)


class Fonte(Protocol):
    def capturar(self) -> Captura: ...


class FonteApi:
    """Captura ao vivo pela API Olho Vivo."""

    def __init__(self, cliente: ClienteOlhoVivo, relogio: Callable[[], datetime] = agora) -> None:
        self._cliente = cliente
        self._relogio = relogio

    def capturar(self) -> Captura:
        capturado_em = self._relogio()
        return capturado_em, self._cliente.posicoes()


class FonteGravacao:
    """Reproduz uma gravação em loop, trazendo os horários para o presente.

    A cada volta, todos os horários são deslocados para que a primeira captura
    aconteça "agora". Assim o restante do pipeline enxerga dados recentes.

    Uma volta nunca começa antes de a anterior terminar no tempo da gravação. Se as
    capturas são pedidas mais depressa do que foram gravadas (``INTERVALO_SEGUNDOS``
    menor), a reprodução fica acelerada e os horários andam à frente do relógio: sem
    isso, a captura i de uma volta teria o mesmo horário da captura i+1 da anterior,
    com outra coordenada, e a deduplicação por veículo + horário deixaria os ônibus
    parados.

    O arquivo é lido uma captura por vez, a cada volta: uma gravação de um dia (milhares de
    capturas com milhares de ônibus cada) não precisa caber na memória.
    """

    def __init__(self, caminho: Path | str, relogio: Callable[[], datetime] = agora) -> None:
        self._caminho = caminho
        # Primeira passada: só os horários (e os avisos de linha inválida, uma vez).
        momentos = [capturado_em for capturado_em, _ in ler_gravacao(caminho)]
        if not momentos:
            raise ValueError(f"Gravação vazia: {caminho}")
        self._total = len(momentos)
        self._primeira = momentos[0]
        passo = momentos[1] - momentos[0] if len(momentos) > 1 else timedelta(0)
        # Tempo de gravação que uma volta ocupa: da primeira captura até a vez da seguinte.
        self._duracao_volta = momentos[-1] - momentos[0] + passo
        self._relogio = relogio
        self._indice = 0
        self._delta = timedelta(0)
        self._proxima_volta: datetime | None = None
        self._leitura: Generator[Captura, None, None] | None = None

    def capturar(self) -> Captura:
        if self._indice == 0:
            inicio = self._relogio()
            if self._proxima_volta is not None:
                inicio = max(inicio, self._proxima_volta)
            self._delta = inicio - self._primeira
            self._proxima_volta = inicio + self._duracao_volta
            self._leitura = ler_gravacao(self._caminho, avisar=False)
        assert self._leitura is not None
        try:
            capturado_em, resposta = next(self._leitura)
        except StopIteration:
            raise RuntimeError(f"A gravação {self._caminho} mudou durante a reprodução") from None
        self._indice = (self._indice + 1) % self._total
        if self._indice == 0:
            self._leitura.close()  # fecha o arquivo antes da próxima volta
        return capturado_em + self._delta, deslocar(resposta, self._delta)


def deslocar(resposta: dict[str, Any], delta: timedelta) -> dict[str, Any]:
    """Copia a resposta somando ``delta`` aos horários dos veículos e à hora de referência."""
    nova = copy.deepcopy(resposta)
    if hr := nova.get("hr"):
        base = datetime.strptime(hr, "%H:%M")
        nova["hr"] = (base + delta).strftime("%H:%M")
    for linha in nova.get("l") or []:
        for veiculo in linha.get("vs") or []:
            if (ta := instante_utc(veiculo.get("ta"))) is not None:
                veiculo["ta"] = (ta + delta).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return nova


def _abrir(caminho: Path, modo: str) -> IO[str]:
    if caminho.suffix == ".gz":
        return gzip.open(caminho, modo + "t", encoding="utf-8")
    return caminho.open(modo, encoding="utf-8")


def ler_gravacao(caminho: Path | str, avisar: bool = True) -> Generator[Captura, None, None]:
    """Lê as capturas, uma por vez. Uma gravação interrompida (``.gz`` sem o final, última
    linha pela metade) não se perde: fica o que foi lido até ali, com um aviso."""
    with _abrir(Path(caminho), "r") as arquivo:
        numero = 0
        try:
            for numero, linha in enumerate(arquivo, start=1):
                if not linha.strip():
                    continue
                try:
                    registro = json.loads(linha)
                    captura = datetime.fromisoformat(registro["capturado_em"])
                    resposta = registro["resposta"]
                except (ValueError, KeyError, TypeError):
                    if avisar:
                        log.warning(
                            "%s: linha %d incompleta ou inválida, ignorada", caminho, numero
                        )
                    continue
                yield captura, resposta
        except EOFError:
            if avisar:
                log.warning(
                    "%s termina no meio (gravação interrompida?): uso o que foi lido", caminho
                )


def anexar_captura(arquivo: IO[str], capturado_em: datetime, resposta: dict[str, Any]) -> None:
    registro = {"capturado_em": capturado_em.isoformat(), "resposta": resposta}
    arquivo.write(json.dumps(registro, ensure_ascii=False) + "\n")


def abrir_para_gravar(caminho: Path | str) -> IO[str]:
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    return _abrir(caminho, "w")
