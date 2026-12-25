"""Confere a simulação sobre o GTFS real da SPTrans (o CI roda a cada PR).

Baixa o GTFS (``GTFS_URL`` ou o espelho da Mobility Database), simula 10 minutos às 18h de
São Paulo e confere o que o pipeline espera da resposta: a cidade inteira, no formato da
API, com prefixos simulados, as circulares nos dois sentidos e velocidades de ônibus. Pega
também uma mudança de formato no GTFS, que quebraria a simulação só na máquina de quem não
tem token.

    python scripts/conferir_simulacao.py
"""

from __future__ import annotations

import math
import os
import sys
import time
from collections import defaultdict
from datetime import UTC, datetime, timedelta

from onibus import gtfs
from onibus.simulacao import FUSO, FonteSimulacao
from onibus.sptrans import achatar

# 18h em São Paulo, num dia útil: pico da tarde, a frota quase toda na rua.
INICIO = datetime(2027, 3, 3, 21, 0, tzinfo=UTC)
CAPTURAS = 20


def main() -> None:
    inicio = time.monotonic()
    conteudo = gtfs.baixar(os.environ.get("GTFS_URL") or gtfs.URL_PADRAO)
    instantes = iter(INICIO + timedelta(seconds=30 * i) for i in range(CAPTURAS))
    fonte = FonteSimulacao.do_gtfs(conteudo, relogio=lambda: next(instantes))
    print(f"GTFS lido em {time.monotonic() - inicio:.0f} s")

    circulares = {v.letreiro for v in fonte._viagens if v.circular}
    serie: dict[str, list[tuple[datetime, float, float]]] = defaultdict(list)
    sentidos: dict[str, set[int]] = defaultdict(set)
    por_captura = []
    for _ in range(CAPTURAS):
        momento, resposta = fonte.capturar()
        eventos = achatar(resposta, momento)
        por_captura.append(len(eventos))
        prefixos = [e["prefixo"] for e in eventos]
        assert len(prefixos) == len(set(prefixos)), "prefixo repetido na mesma captura"
        assert all(p.startswith("S") for p in prefixos), "prefixo sem o S da simulação"
        assert resposta["hr"] == momento.astimezone(FUSO).strftime("%H:%M")
        for e in eventos:
            assert e["letreiro"] and e["sentido"] in (1, 2) and e["posicao_em"]
            if e["letreiro"] in circulares:
                sentidos[e["letreiro"]].add(e["sentido"])
            instante = datetime.fromisoformat(e["posicao_em"])
            if not serie[e["prefixo"]] or serie[e["prefixo"]][-1][0] != instante:
                serie[e["prefixo"]].append((instante, e["latitude"], e["longitude"]))

    velocidades = sorted(
        math.hypot((a[1] - b[1]) * 110_574, (a[2] - b[2]) * 101_950)
        / (b[0] - a[0]).total_seconds()
        * 3.6
        for pontos in serie.values()
        for a, b in zip(pontos, pontos[1:], strict=False)
        if 0.0 not in (a[1], b[1])
    )
    mediana = velocidades[len(velocidades) // 2]
    saltos = sum(v > 100 for v in velocidades) / len(velocidades)
    nos_dois = sum(len(s) == 2 for s in sentidos.values())
    print(
        f"ônibus por captura: {min(por_captura)} a {max(por_captura)}; "
        f"velocidade mediana dos trechos: {mediana:.1f} km/h; saltos: {saltos:.2%}; "
        f"circulares nos dois sentidos: {nos_dois} de {len(sentidos)}"
    )
    assert min(por_captura) > 5000, "frota pequena demais para o pico da tarde"
    assert 5 < mediana < 25, "velocidade fora do que um ônibus faz na cidade"
    assert saltos < 0.01
    assert nos_dois > len(sentidos) * 0.8, "a circular deveria aparecer nos dois sentidos"
    print("simulação OK")


if __name__ == "__main__":
    sys.exit(main())
