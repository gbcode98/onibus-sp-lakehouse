"""Gera dados/exemplo/gravacao-sintetica.jsonl, no formato de GET /Posicao da API Olho Vivo.

Os letreiros, sentidos e trajetos são reais (GTFS da SPTrans). Os veículos, os horários
e o código interno das linhas (cl) são inventados: cada ônibus anda ~150 m por captura
sobre o trajeto oficial. Um veículo de cada linha com 3+ ônibus só transmite a cada duas
capturas (testa a deduplicação), e um deles manda uma vez a coordenada 0,0 (falha de GPS).
Os dois ônibus da 917H-10 passam, um depois do outro, pelo ponto de controle (metade do
trajeto): é o que alimenta as passagens e o intervalo entre ônibus (headway) da gold.

Uso: python scripts/gerar_gravacao_sintetica.py <gtfs.zip> [saida.jsonl]
"""

from __future__ import annotations

import csv
import io
import json
import sys
import zipfile
from datetime import UTC, datetime, timedelta

# (letreiro, sentido, cl fictício, shape_id, destino, origem, prefixos fictícios)
LINHAS = [
    ("8000-10", 1, 90001, "70236", "PÇA. RAMOS DE AZEVEDO", "TERM. LAPA", [90101, 90102, 90103]),
    ("8000-10", 2, 90002, "70237", "TERM. LAPA", "PÇA. RAMOS DE AZEVEDO", [90104, 90105]),
    ("875A-10", 1, 90003, "62472", "PERDIZES", "AEROPORTO", [90201, 90202, 90203, 90204]),
    ("917H-10", 1, 90004, "84030", "METRÔ VL. MARIANA", "TERM. PIRITUBA", [90301, 90302]),
]
INICIO = datetime(2026, 12, 19, 11, 0, 0, tzinfo=UTC)
CAPTURAS = 6
PASSO_M = 150
ESPACO_ENTRE_ONIBUS_M = 2_500
FALHA_GPS = (90204, 3)  # (prefixo, captura)
# shape_id -> (distância do 1º ônibus antes da metade do trajeto, espaço entre os ônibus), em m.
# 450 m antes e 300 m de distância: o 1º chega à metade na 4ª captura, o 2º na 2ª.
PASSAM_PELO_PONTO_DE_CONTROLE = {"84030": (450, 300)}


def ler_trajetos(caminho_zip: str, ids: set[str]) -> dict[str, list[tuple[float, float, float]]]:
    trajetos: dict[str, list[tuple[float, float, float]]] = {i: [] for i in ids}
    with zipfile.ZipFile(caminho_zip) as z, z.open("shapes.txt") as f:
        for linha in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            if linha["shape_id"] in ids:
                trajetos[linha["shape_id"]].append(
                    (
                        float(linha["shape_dist_traveled"] or 0),
                        float(linha["shape_pt_lat"]),
                        float(linha["shape_pt_lon"]),
                    )
                )
    return {k: sorted(v) for k, v in trajetos.items()}


def ponto(trajeto: list[tuple[float, float, float]], distancia: float) -> tuple[float, float]:
    distancia %= trajeto[-1][0]
    for dist, lat, lon in trajeto:
        if dist >= distancia:
            return lat, lon
    return trajeto[-1][1], trajeto[-1][2]


def main(caminho_zip: str, saida: str) -> None:
    trajetos = ler_trajetos(caminho_zip, {linha[3] for linha in LINHAS})
    with open(saida, "w", encoding="utf-8", newline="\n") as arquivo:
        for i in range(CAPTURAS):
            capturado = INICIO + timedelta(seconds=30 * i)
            resposta = {"hr": (capturado - timedelta(hours=3)).strftime("%H:%M"), "l": []}
            for letreiro, sentido, cl, shape, destino, origem, prefixos in LINHAS:
                trajeto = trajetos[shape]
                if shape in PASSAM_PELO_PONTO_DE_CONTROLE:
                    antes, espaco = PASSAM_PELO_PONTO_DE_CONTROLE[shape]
                    inicio_m = trajeto[-1][0] / 2 - antes
                else:
                    inicio_m, espaco = 0, ESPACO_ENTRE_ONIBUS_M
                veiculos = []
                for k, prefixo in enumerate(prefixos):
                    if k == 2:  # transmite a cada duas capturas: repete a posição anterior
                        passo = (i // 2) * 2
                        ta = INICIO + timedelta(seconds=30 * passo - 5)
                    else:
                        passo = i
                        ta = capturado - timedelta(seconds=5 + 7 * k)
                    lat, lon = ponto(trajeto, inicio_m + k * espaco + passo * PASSO_M)
                    if (prefixo, i) == FALHA_GPS:
                        lat, lon = 0.0, 0.0
                    veiculos.append(
                        {
                            "p": prefixo,
                            "a": k % 2 == 0,
                            "ta": ta.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "py": lat,
                            "px": lon,
                        }
                    )
                resposta["l"].append(
                    {
                        "c": letreiro,
                        "cl": cl,
                        "sl": sentido,
                        "lt0": destino,
                        "lt1": origem,
                        "qv": len(veiculos),
                        "vs": veiculos,
                    }
                )
            registro = {"capturado_em": capturado.isoformat(), "resposta": resposta}
            arquivo.write(json.dumps(registro, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main(
        sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "dados/exemplo/gravacao-sintetica.jsonl"
    )
