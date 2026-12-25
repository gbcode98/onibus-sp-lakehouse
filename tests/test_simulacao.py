from __future__ import annotations

import io
import math
import zipfile
from datetime import UTC, datetime, timedelta

import pytest

from onibus import simulacao
from onibus.simulacao import FonteSimulacao, Trajeto, ler_viagens, saidas_planejadas
from onibus.sptrans import achatar

# Ida e volta de 6 km no sentido norte-sul, uma circular de ~8,8 km (um quadrado), uma
# linha de metrô (fora da API) e uma viagem sem frequência.
_IDA = [(-23.600 + 0.009 * i, -46.650) for i in range(7)]
_QUADRADO = [
    (-23.50, -46.60),
    (-23.50, -46.58),
    (-23.52, -46.58),
    (-23.52, -46.60),
    (-23.50, -46.60),
]


def _pontos(shape: str, pontos: list[tuple[float, float]]) -> str:
    return "".join(
        f'"{shape}","{lat:.6f}","{lon:.6f}","{i}",""\n' for i, (lat, lon) in enumerate(pontos, 1)
    )


ARQUIVOS = {
    "routes.txt": (
        '\ufeff"route_id","agency_id","route_short_name","route_long_name","route_type"\n'
        '"1000-10","1","1000-10","Term. Sul - Term. Norte","3"\n'
        '"2000-10","1","2000-10","Jd. âNgela - Circular","3"\n'
        '"3000-10","1","3000-10","Sem frequência","3"\n'
        '"L1","1","L1","Linha de metrô","1"\n'
    ),
    "trips.txt": (
        '"route_id","service_id","trip_id","trip_headsign","direction_id","shape_id"\n'
        '"1000-10","USD","1000-10-0","Term. Norte","0","IDA"\n'
        '"1000-10","USD","1000-10-1","Term. Sul","1","VOLTA"\n'
        '"2000-10","USD","2000-10-0","Jd. âNgela","0","LOOP"\n'
        '"3000-10","USD","3000-10-0","Nada","0","IDA"\n'
        '"L1","USD","L1-0","Centro","0","IDA"\n'
    ),
    "shapes.txt": (
        '"shape_id","shape_pt_lat","shape_pt_lon","shape_pt_sequence","shape_dist_traveled"\n'
        + _pontos("IDA", _IDA)
        + _pontos("VOLTA", _IDA[::-1])
        + _pontos("LOOP", _QUADRADO)
    ),
    "frequencies.txt": (
        '"trip_id","start_time","end_time","headway_secs"\n'
        '"1000-10-0","04:00:00","26:00:00","600"\n'
        '"1000-10-1","04:00:00","26:00:00","600"\n'
        '"2000-10-0","04:00:00","26:00:00","900"\n'
        '"L1-0","04:00:00","26:00:00","300"\n'
    ),
}

# 12:00 em São Paulo: fora do pico.
MEIO_DIA = datetime(2027, 1, 5, 15, 0, tzinfo=UTC)


def _zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as arquivo:
        for nome, conteudo in ARQUIVOS.items():
            arquivo.writestr(nome, conteudo.encode("utf-8"))
    return buffer.getvalue()


def _capturas(minutos: int, inicio: datetime = MEIO_DIA, semente: str = "") -> list:
    instantes = iter(inicio + timedelta(seconds=30 * i) for i in range(minutos * 2))
    fonte = FonteSimulacao.do_gtfs(_zip(), relogio=lambda: next(instantes), semente=semente)
    return [fonte.capturar() for _ in range(minutos * 2)]


def _metros(a: tuple[float, float], b: tuple[float, float]) -> float:
    return math.hypot((a[0] - b[0]) * 110_574, (a[1] - b[1]) * 101_950)


def test_so_as_viagens_de_onibus_com_tracado_e_frequencia():
    viagens = {v.trip_id: v for v in ler_viagens(_zip())}

    assert sorted(viagens) == ["1000-10-0", "1000-10-1", "2000-10-0"]
    ida, volta, circular = viagens["1000-10-0"], viagens["1000-10-1"], viagens["2000-10-0"]
    assert (ida.sentido, ida.circular, volta.sentido, circular.circular) == (1, False, 2, True)
    # Como na API: o código do sentido 2 é o do sentido 1 mais 32768.
    assert volta.codigo_linha == ida.codigo_linha + 32768
    assert (ida.destino, ida.origem) == ("Term. Norte", "Term. Sul")
    assert circular.destino == "Jd. Ângela"
    assert ida.trajeto.extensao == pytest.approx(6005, abs=10)
    assert ida.faixas == ((4 * 3600, 26 * 3600, 600),)


def test_trajeto_para_no_ponto_e_anda_entre_eles():
    trajeto = Trajeto(_IDA)
    parada = simulacao.PARADA_A_CADA_M
    # Quando chega ao primeiro ponto, fica parado PARADA_S segundos.
    chegada = trajeto.tempo[trajeto.dist.index(parada)]
    assert trajeto.distancia_em(chegada + 1) == pytest.approx(parada)
    assert trajeto.distancia_em(chegada + simulacao.PARADA_S - 1) == pytest.approx(parada)
    assert trajeto.distancia_em(chegada + simulacao.PARADA_S + 10) > parada + 20
    # Média com as paradas: entre 10 e 24 km/h.
    media = trajeto.extensao / trajeto.duracao * 3.6
    assert 10 < media < simulacao.VELOCIDADE_KMH
    assert trajeto.ponto(trajeto.extensao + 100) == _IDA[-1]


def test_saidas_pelo_intervalo_planejado_inclusive_depois_da_meia_noite():
    ida = next(v for v in ler_viagens(_zip()) if v.trip_id == "1000-10-0")
    meia_noite_local = datetime(2027, 1, 6, 3, 0, tzinfo=UTC)

    saidas = list(
        saidas_planejadas(ida, meia_noite_local.timestamp() - 1800, meia_noite_local.timestamp())
    )
    assert [datetime.fromtimestamp(s, UTC).strftime("%H:%M") for s, _ in saidas] == [
        "02:40", "02:50", "03:00",
    ]  # fmt: skip
    # A faixa vai até 26:00 (2h da manhã local): às 2h10 não sai mais nada.
    depois = meia_noite_local.timestamp() + 2 * 3600
    assert list(saidas_planejadas(ida, depois, depois + 600)) == []


def test_resposta_no_formato_da_api_com_prefixo_simulado():
    momento, resposta = _capturas(1)[0]

    assert resposta["hr"] == "12:00"
    assert {(linha["c"], linha["sl"]) for linha in resposta["l"]} == {
        ("1000-10", 1), ("1000-10", 2), ("2000-10", 1), ("2000-10", 2),
    }  # fmt: skip
    for linha in resposta["l"]:
        assert linha["qv"] == len(linha["vs"]) > 0
        assert linha["cl"] >= 32768 if linha["sl"] == 2 else linha["cl"] < 32768
    eventos = achatar(resposta, momento)
    prefixos = [e["prefixo"] for e in eventos]
    assert len(prefixos) == len(set(prefixos))
    assert all(p.startswith("S") and p[1:].isdigit() for p in prefixos)
    assert all(datetime.fromisoformat(e["posicao_em"]) <= momento for e in eventos)
    # Aquecimento: na primeira captura já há ônibus no meio do caminho.
    longe = [e for e in eventos if _metros((e["latitude"], e["longitude"]), _IDA[0]) > 2000]
    assert any(e["letreiro"] == "1000-10" and e["sentido"] == 1 for e in longe)


def test_circular_tem_sentido_1_na_primeira_metade_e_2_na_segunda():
    circular = next(v for v in ler_viagens(_zip()) if v.circular)
    onibus = simulacao.Onibus(
        prefixo="S10000", viagem=circular, partida=0.0, surge=-300.0, some=1e9,
        ritmo=1.0, periodo=30.0, fase=0.0, acessivel=True,
    )  # fmt: skip
    meio = circular.trajeto.duracao / 2

    assert onibus.posicao(-100)[1] == 1  # esperando no terminal
    assert onibus.posicao(meio * 0.8)[1] == 1
    assert onibus.posicao(meio * 1.2)[1] == 2
    assert onibus.posicao(circular.trajeto.duracao + 60) == (circular.trajeto.extensao, 2)


def test_onibus_andam_parados_no_terminal_e_em_velocidade_plausivel():
    capturas = _capturas(60)
    vistos: dict[tuple[str, str], tuple[float, float]] = {}
    trechos: dict[str, list[tuple[datetime, float, float]]] = {}
    for momento, resposta in capturas:
        for e in achatar(resposta, momento):
            chave = (e["prefixo"], e["posicao_em"])
            # Mesmo ônibus e mesmo horário: sempre a mesma coordenada (a deduplicação da
            # silver guarda uma só).
            coordenada = (e["latitude"], e["longitude"])
            assert vistos.setdefault(chave, coordenada) == coordenada
            serie = trechos.setdefault(e["prefixo"], [])
            instante = datetime.fromisoformat(e["posicao_em"])
            if not serie or serie[-1][0] != instante:
                assert not serie or instante > serie[-1][0]  # o horário nunca volta
                serie.append((instante, *coordenada))

    velocidades = []
    for serie in trechos.values():
        for (t0, *a), (t1, *b) in zip(serie, serie[1:], strict=False):
            if (0.0, 0.0) not in (tuple(a), tuple(b)):
                velocidades.append(_metros(tuple(a), tuple(b)) / (t1 - t0).total_seconds() * 3.6)
    velocidades.sort()
    plausiveis = [v for v in velocidades if v <= 100]
    assert len(velocidades) - len(plausiveis) <= len(velocidades) * 0.01  # saltos de GPS
    # Num traçado curto, o salto para o início pode ficar abaixo de 100 km/h: o
    # percentil 99, e não o máximo.
    assert plausiveis[int(len(plausiveis) * 0.99)] < 40
    parados = sum(v < 2 for v in plausiveis) / len(plausiveis)
    assert 0.1 < parados < 0.6  # pontos de ônibus e espera no terminal
    andando = [v for v in plausiveis if v >= 2]
    assert 12 < andando[len(andando) // 2] < 30
    # Em 1 h, com saída a cada 10 min, ônibus novos aparecem e outros terminam a viagem.
    primeira = {e["prefixo"] for e in achatar(capturas[0][1], capturas[0][0])}
    ultima = {e["prefixo"] for e in achatar(capturas[-1][1], capturas[-1][0])}
    assert ultima - primeira and primeira - ultima


def test_mesma_semente_e_relogio_dao_a_mesma_simulacao():
    assert _capturas(3, semente="a") == _capturas(3, semente="a")
    assert _capturas(3, semente="a") != _capturas(3, semente="b")


def test_sem_viagens_de_onibus_nao_simula():
    with pytest.raises(ValueError, match="nenhuma viagem"):
        FonteSimulacao([])
