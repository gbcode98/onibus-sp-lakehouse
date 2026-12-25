"""Simulação: ônibus inventados andando sobre as linhas e os trajetos reais do GTFS.

Serve para quem não tem token da API Olho Vivo ver a cidade inteira no painel. A resposta
tem o formato exato de ``GET /Posicao``, então o resto do pipeline não muda.

O que vem do GTFS (real): as linhas de ônibus, os trajetos e o intervalo planejado em cada
faixa de horário. O que é inventado: os ônibus, a hora exata em que cada um sai, a
velocidade e a lentidão. A partir de cada terminal sai um ônibus a cada intervalo
planejado, com atraso ou adiantamento sorteado e, às vezes, uma viagem a menos (buraco).
Cada ônibus tem um ritmo próprio, então o mais rápido alcança o da frente (comboio). A
velocidade cai no pico e perto de alguns centros da cidade. Antes de sair, o ônibus espera
uns minutos no terminal.

Também reproduz o que os dados reais mostraram: na linha circular (uma viagem só no GTFS),
a API dá sentido 1 na primeira metade da volta e 2 na segunda; de vez em quando o GPS manda
o ônibus, por uma posição, para o início do traçado (salto); e, mais raramente, manda a
coordenada 0,0.

O prefixo dos ônibus simulados começa com "S" (os reais só têm números): o próprio dado diz
que é simulado, e o painel avisa.
"""

from __future__ import annotations

import bisect
import csv
import io
import logging
import math
import random
import zipfile
from array import array
from collections import defaultdict, deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

from onibus.fontes import Captura, agora

log = logging.getLogger(__name__)

# São Paulo não tem horário de verão desde 2019.
FUSO = timezone(timedelta(hours=-3))
DIA_S = 86_400

VELOCIDADE_KMH = 24.0
"""Andando, fora do pico e longe dos pontos de lentidão."""
PARADA_A_CADA_M = 400.0
PARADA_S = 25.0
"""Embarque e desembarque: o ônibus para uns 25 s a cada 400 m."""

LENTIDAO = (
    # (latitude, longitude, raio em km, quanto a velocidade cai no centro)
    (-23.5475, -46.6361, 2.5, 0.55),  # Centro
    (-23.5614, -46.6559, 1.5, 0.45),  # Av. Paulista
    (-23.5670, -46.6930, 1.8, 0.40),  # Pinheiros
    (-23.6530, -46.7090, 2.0, 0.40),  # Santo Amaro
    (-23.4960, -46.6260, 1.5, 0.35),  # Santana
    (-23.5290, -46.5440, 1.5, 0.35),  # Penha
    (-23.5430, -46.4720, 1.8, 0.35),  # Itaquera
)
"""Lentidão inventada perto de centros de comércio e terminais (não é medida)."""

CHANCE_BURACO = 0.18
"""Viagem planejada que não sai."""
DESVIO_PARTIDA = 0.20
"""Desvio padrão da hora de saída, em frações do intervalo planejado."""
RITMO = (0.85, 1.15)
"""Faixa do ritmo de cada ônibus (o motorista, a lotação)."""
RITMO_DA_LINHA = (0.65, 1.15)
"""Faixa do ritmo de cada linha (corredor de ônibus ou rua estreita), sorteado pelo letreiro."""
ESPERA_TERMINAL_S = (180.0, 720.0)
"""Antes de sair, o ônibus já aparece parado no terminal."""
PERMANENCIA_FIM_S = (60.0, 240.0)
"""Depois de chegar, ele fica um pouco no terminal antes de sumir da API."""
TRANSMISSAO_S = (28.0, 42.0)
"""O GPS de cada ônibus transmite num ritmo próprio."""
RUIDO_GPS_M = 8.0
CHANCE_SALTO = 0.001
CHANCE_ZERO = 0.0002
ANTECEDENCIA_S = 3600.0
"""Até quanto tempo antes da saída planejada o ônibus pode aparecer."""
AQUECIMENTO_S = 4 * 3600
"""Na primeira captura, as viagens que saíram nas últimas horas já estão na rua."""


def fator_do_horario(hora_local: int) -> float:
    """Pico da manhã e da tarde mais lento; madrugada mais rápida."""
    if 6 <= hora_local < 9 or 16 <= hora_local < 20:
        return 0.75
    if hora_local >= 21 or hora_local < 5:
        return 1.25
    return 1.0


def fator_do_lugar(latitude: float, longitude: float) -> float:
    reducao = 0.0
    for lat, lon, raio_km, queda in LENTIDAO:
        d_km = math.hypot((latitude - lat) * 110.574, (longitude - lon) * 101.95)
        reducao = max(reducao, queda * math.exp(-((d_km / raio_km) ** 2)))
    return 1.0 - reducao


def _metros(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Haversine em metros."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6_371_000 * math.asin(math.sqrt(a))


class Trajeto:
    """Pontos do traçado com a distância e o tempo de percurso acumulados (no ritmo 1).

    A cada ``PARADA_A_CADA_M`` entra um ponto repetido: a distância fica e o tempo anda
    ``PARADA_S``. É a parada no ponto de ônibus.
    """

    def __init__(self, pontos: list[tuple[float, float]]) -> None:
        self.lat = array("d", [pontos[0][0]])
        self.lon = array("d", [pontos[0][1]])
        self.dist = array("d", [0.0])
        self.tempo = array("d", [0.0])
        proxima_parada = PARADA_A_CADA_M
        for i in range(1, len(pontos)):
            (la0, lo0), (la1, lo1) = pontos[i - 1], pontos[i]
            trecho = _metros(la0, lo0, la1, lo1)
            velocidade = VELOCIDADE_KMH / 3.6 * fator_do_lugar((la0 + la1) / 2, (lo0 + lo1) / 2)
            inicio = self.dist[-1]
            while trecho > 0 and inicio + trecho >= proxima_parada:
                f = (proxima_parada - inicio) / trecho
                self._anexar(
                    la0 + (la1 - la0) * f, lo0 + (lo1 - lo0) * f, proxima_parada, velocidade
                )
                self._anexar(self.lat[-1], self.lon[-1], proxima_parada, None)
                proxima_parada += PARADA_A_CADA_M
            self._anexar(la1, lo1, inicio + trecho, velocidade)

    def _anexar(self, lat: float, lon: float, dist: float, velocidade: float | None) -> None:
        """Ponto seguinte: andando a ``velocidade`` desde o anterior, ou parado (``None``)."""
        if velocidade is None:
            tempo = self.tempo[-1] + PARADA_S
        else:
            tempo = self.tempo[-1] + (dist - self.dist[-1]) / velocidade
        self.lat.append(lat)
        self.lon.append(lon)
        self.dist.append(dist)
        self.tempo.append(tempo)

    @property
    def extensao(self) -> float:
        return self.dist[-1]

    @property
    def duracao(self) -> float:
        return self.tempo[-1]

    def distancia_em(self, segundos: float) -> float:
        """Quanto do traçado foi percorrido depois de ``segundos`` andando no ritmo 1."""
        if segundos <= 0:
            return 0.0
        if segundos >= self.duracao:
            return self.extensao
        i = bisect.bisect_right(self.tempo, segundos)
        t0, t1 = self.tempo[i - 1], self.tempo[i]
        return self.dist[i - 1] + (self.dist[i] - self.dist[i - 1]) * (segundos - t0) / (t1 - t0)

    def ponto(self, distancia: float) -> tuple[float, float]:
        if distancia <= 0:
            return self.lat[0], self.lon[0]
        if distancia >= self.extensao:
            return self.lat[-1], self.lon[-1]
        i = bisect.bisect_right(self.dist, distancia)
        d0, d1 = self.dist[i - 1], self.dist[i]
        f = (distancia - d0) / (d1 - d0) if d1 > d0 else 0.0
        return (
            self.lat[i - 1] + (self.lat[i] - self.lat[i - 1]) * f,
            self.lon[i - 1] + (self.lon[i] - self.lon[i - 1]) * f,
        )


@dataclass(frozen=True)
class Viagem:
    trip_id: str
    letreiro: str
    sentido: int
    circular: bool
    codigo_linha: int
    destino: str
    origem: str
    trajeto: Trajeto
    faixas: tuple[tuple[int, int, int], ...]
    """(início, fim, intervalo) em segundos desde a meia-noite do dia de serviço."""
    ritmo_da_linha: float = 1.0


@dataclass
class Onibus:
    prefixo: str
    viagem: Viagem
    partida: float
    """Saída do terminal (epoch), já com o atraso ou adiantamento sorteado."""
    surge: float
    some: float
    ritmo: float
    periodo: float
    fase: float
    acessivel: bool

    def ultima_transmissao(self, agora_s: float) -> tuple[int, float] | None:
        """Número e instante da transmissão mais recente até ``agora_s``."""
        primeira = self.surge + self.fase
        if agora_s < primeira:
            return None
        k = int((min(agora_s, self.some) - primeira) // self.periodo)
        return k, primeira + k * self.periodo

    def posicao(self, instante: float) -> tuple[float, int]:
        """Distância percorrida no traçado e o sentido que a API mostraria."""
        trajeto = self.viagem.trajeto
        distancia = trajeto.distancia_em((instante - self.partida) * self.ritmo)
        sentido = self.viagem.sentido
        if self.viagem.circular:
            sentido = 1 if distancia < trajeto.extensao / 2 else 2
        return distancia, sentido


def _ler(arquivo: zipfile.ZipFile, nome: str) -> Iterator[dict[str, str]]:
    with arquivo.open(nome) as bruto:
        yield from csv.DictReader(io.TextIOWrapper(bruto, encoding="utf-8-sig"))


def _segundos(hhmmss: str) -> int:
    h, m, s = (int(x) for x in hhmmss.strip().split(":"))
    return h * 3600 + m * 60 + s


def ler_viagens(conteudo: bytes) -> list[Viagem]:
    """As viagens de ônibus do GTFS com traçado e frequência (metrô e trem ficam de fora:
    não estão na API)."""
    from onibus.gtfs import corrigir_caixa

    with zipfile.ZipFile(io.BytesIO(conteudo)) as arquivo:
        de_onibus = {
            r["route_id"]: r for r in _ler(arquivo, "routes.txt") if r["route_type"] == "3"
        }
        viagens = [v for v in _ler(arquivo, "trips.txt") if v["route_id"] in de_onibus]
        faixas: dict[str, list[tuple[int, int, int]]] = defaultdict(list)
        for f in _ler(arquivo, "frequencies.txt"):
            intervalo = int(f["headway_secs"] or 0)
            if intervalo > 0:
                faixas[f["trip_id"]].append(
                    (_segundos(f["start_time"]), _segundos(f["end_time"]), intervalo)
                )
        usados = {v["shape_id"] for v in viagens if v.get("shape_id")}
        pontos: dict[str, list[tuple[int, float, float]]] = defaultdict(list)
        with arquivo.open("shapes.txt") as bruto:
            leitor = csv.reader(io.TextIOWrapper(bruto, encoding="utf-8-sig"))
            cabecalho = next(leitor)
            i_id, i_lat, i_lon, i_seq = (
                cabecalho.index(c)
                for c in ("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence")
            )
            for linha in leitor:
                if linha[i_id] in usados:
                    pontos[linha[i_id]].append(
                        (int(linha[i_seq]), float(linha[i_lat]), float(linha[i_lon]))
                    )

    por_rota: dict[str, list[dict[str, str]]] = defaultdict(list)
    for v in viagens:
        por_rota[v["route_id"]].append(v)
    trajetos: dict[str, Trajeto] = {}
    resultado: list[Viagem] = []
    for numero, (letreiro, da_rota) in enumerate(sorted(por_rota.items()), start=1):
        letreiros = {
            int(v["direction_id"]): corrigir_caixa(v.get("trip_headsign")) or "" for v in da_rota
        }
        nome = corrigir_caixa(de_onibus[letreiro].get("route_long_name")) or letreiro
        destino = letreiros.get(0) or nome
        origem = letreiros.get(1) or nome
        for v in da_rota:
            shape = v.get("shape_id")
            if not shape or len(pontos.get(shape, ())) < 2 or not faixas.get(v["trip_id"]):
                continue
            if shape not in trajetos:
                trajetos[shape] = Trajeto([(la, lo) for _, la, lo in sorted(pontos[shape])])
            sentido = int(v["direction_id"]) + 1
            resultado.append(
                Viagem(
                    trip_id=v["trip_id"],
                    letreiro=letreiro,
                    sentido=sentido,
                    circular=len(da_rota) == 1,
                    # Como na API: o código do sentido 2 é o do sentido 1 mais 32768.
                    codigo_linha=numero + (32768 if sentido == 2 else 0),
                    destino=destino,
                    origem=origem,
                    trajeto=trajetos[shape],
                    faixas=tuple(sorted(faixas[v["trip_id"]])),
                    ritmo_da_linha=random.Random(letreiro).uniform(*RITMO_DA_LINHA),
                )
            )
    return resultado


def _inicio_do_dia_local(instante: float) -> float:
    local = datetime.fromtimestamp(instante, FUSO)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def saidas_planejadas(viagem: Viagem, de: float, ate: float) -> Iterator[tuple[float, int]]:
    """Saídas planejadas (epoch e intervalo da faixa) em ``(de, ate]``. A faixa pode passar
    da meia-noite (``25:30:00``), então o dia de serviço anterior também conta."""
    hoje = _inicio_do_dia_local(ate)
    for dia in (hoje - DIA_S, hoje):
        if dia > ate:
            continue
        for inicio, fim, intervalo in viagem.faixas:
            primeira, ultima = dia + inicio, dia + fim
            if ultima <= de or primeira > ate:
                continue
            k = max(0, math.floor((de - primeira) / intervalo) + 1)
            saida = primeira + k * intervalo
            while saida <= ate and saida < ultima:
                yield saida, intervalo
                saida += intervalo


class FonteSimulacao:
    """Fonte de capturas simuladas. Cada ``capturar`` avança a frota até o relógio."""

    def __init__(
        self, viagens: list[Viagem], relogio: Callable[[], datetime] = agora, semente: str = ""
    ) -> None:
        if not viagens:
            raise ValueError("O GTFS não tem nenhuma viagem de ônibus com traçado e frequência")
        self._viagens = viagens
        self._relogio = relogio
        self._semente = semente
        self._frota: list[Onibus] = []
        self._livres = deque(f"S{n:05d}" for n in range(10_000, 100_000))
        self._planejado_ate: float | None = None

    @classmethod
    def do_gtfs(cls, conteudo: bytes, **kwargs: Any) -> FonteSimulacao:
        viagens = ler_viagens(conteudo)
        circulares = len({v.letreiro for v in viagens if v.circular})
        log.info(
            "Simulação: %d viagens de %d linhas de ônibus (%d circulares)",
            len(viagens),
            len({v.letreiro for v in viagens}),
            circulares,
        )
        return cls(viagens, **kwargs)

    def _novo_onibus(self, viagem: Viagem, planejada: float, intervalo: int) -> Onibus | None:
        sorteio = random.Random(f"{self._semente}|{viagem.trip_id}|{planejada:.0f}")
        if sorteio.random() < CHANCE_BURACO:
            return None
        desvio = max(-0.4, min(0.4, sorteio.gauss(0, DESVIO_PARTIDA))) * intervalo
        partida = planejada + desvio
        hora = datetime.fromtimestamp(partida, FUSO).hour
        ritmo = sorteio.uniform(*RITMO) * viagem.ritmo_da_linha * fator_do_horario(hora)
        periodo = sorteio.uniform(*TRANSMISSAO_S)
        return Onibus(
            prefixo="",
            viagem=viagem,
            partida=partida,
            surge=partida - sorteio.uniform(*ESPERA_TERMINAL_S),
            some=partida + viagem.trajeto.duracao / ritmo + sorteio.uniform(*PERMANENCIA_FIM_S),
            ritmo=ritmo,
            periodo=periodo,
            fase=sorteio.uniform(0, periodo),
            acessivel=sorteio.random() < 0.85,
        )

    def _atualizar_frota(self, agora_s: float) -> None:
        for onibus in self._frota:
            if onibus.some <= agora_s:
                self._livres.append(onibus.prefixo)
        self._frota = [o for o in self._frota if o.some > agora_s]

        de = self._planejado_ate if self._planejado_ate is not None else agora_s - AQUECIMENTO_S
        ate = agora_s + ANTECEDENCIA_S
        if ate <= de:
            return
        novos = []
        for viagem in self._viagens:
            for planejada, intervalo in saidas_planejadas(viagem, de, ate):
                onibus = self._novo_onibus(viagem, planejada, intervalo)
                if onibus is not None and onibus.some > agora_s:
                    novos.append(onibus)
        # Ordem estável: o prefixo de cada ônibus não depende da ordem das viagens no GTFS.
        novos.sort(key=lambda o: (o.surge, o.viagem.trip_id))
        for onibus in novos:
            onibus.prefixo = self._livres.popleft()
        self._frota.extend(novos)
        self._planejado_ate = ate

    def _transmissao(self, onibus: Onibus, k: int, instante: float) -> dict[str, Any]:
        sorteio = random.Random(f"{self._semente}|{onibus.prefixo}|{onibus.partida:.0f}|{k}")
        distancia, sentido = onibus.posicao(instante)
        trajeto = onibus.viagem.trajeto
        acaso = sorteio.random()
        if acaso < CHANCE_ZERO:
            latitude, longitude = 0.0, 0.0
        else:
            if acaso < CHANCE_ZERO + CHANCE_SALTO:
                distancia = 0.0  # o GPS manda o ônibus para o início do traçado
            latitude, longitude = trajeto.ponto(distancia)
            latitude += sorteio.gauss(0, RUIDO_GPS_M) / 110_574
            longitude += sorteio.gauss(0, RUIDO_GPS_M) / (
                111_320 * math.cos(math.radians(latitude))
            )
        return {
            "sentido": sentido,
            "p": onibus.prefixo,
            "a": onibus.acessivel,
            "ta": datetime.fromtimestamp(instante, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "py": round(latitude, 6),
            "px": round(longitude, 6),
        }

    def capturar(self) -> Captura:
        momento = self._relogio()
        agora_s = momento.timestamp()
        self._atualizar_frota(agora_s)
        linhas: dict[tuple[str, int], dict[str, Any]] = {}
        for onibus in self._frota:
            transmissao = onibus.ultima_transmissao(agora_s)
            if transmissao is None:
                continue
            veiculo = self._transmissao(onibus, *transmissao)
            sentido = veiculo.pop("sentido")
            viagem = onibus.viagem
            chave = (viagem.letreiro, sentido)
            if chave not in linhas:
                codigo = viagem.codigo_linha % 32768 + (32768 if sentido == 2 else 0)
                linhas[chave] = {
                    "c": viagem.letreiro,
                    "cl": codigo,
                    "sl": sentido,
                    "lt0": viagem.destino,
                    "lt1": viagem.origem,
                    "qv": 0,
                    "vs": [],
                }
            linhas[chave]["vs"].append(veiculo)
        for linha in linhas.values():
            linha["qv"] = len(linha["vs"])
        resposta = {
            "hr": momento.astimezone(FUSO).strftime("%H:%M"),
            "l": [linhas[c] for c in sorted(linhas)],
        }
        return momento, resposta
