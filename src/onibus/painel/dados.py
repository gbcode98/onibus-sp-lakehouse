"""Consultas do painel: a gold e as últimas posições da silver, pelo Trino.

As janelas ("última hora", "últimas 3 horas"...) contam a partir do dado mais recente de
cada tabela, e não do relógio: o painel mostra algo útil mesmo com a pipeline parada ou
reproduzindo uma gravação. Nenhum texto digitado no painel entra no SQL: o filtro de
linhas é aplicado depois, no pandas, e os letreiros que buscam o trajeto planejado só
entram se tiverem o formato de letreiro da SPTrans.
"""

from __future__ import annotations

import math
import os
import re
from contextlib import closing
from datetime import UTC, datetime
from typing import Protocol

import pandas as pd

FUSO = "America/Sao_Paulo"
# Rótulo -> horas. A janela vira número no SQL só a partir daqui.
JANELAS = {"1 hora": 1, "3 horas": 3, "24 horas": 24}
MINUTOS_AO_VIVO = 5
MINUTOS_DE_RASTRO = 10  # o caminho de cada ônibus no mapa
# Acima disso, o trajeto planejado só aparece para as linhas escolhidas no filtro: o
# desenho de cada trajeto tem centenas de pontos.
LIMITE_DE_TRAJETOS = 20
# Acima disso, o trecho entre duas posições é salto de GPS (mesmo limite do dbt).
VELOCIDADE_MAXIMA_KMH = 100
HORAS_ESPACO_TEMPO = 3  # o diagrama projeta cada posição no trajeto: limita o custo
DISTANCIA_MAXIMA_DA_ROTA_M = 300  # mais longe que isso do trajeto, a posição fica de fora
# Formato dos letreiros da SPTrans (8000-10, 917H-10). Só o que casa com ele entra no SQL.
_LETREIRO = re.compile(r"[0-9A-Z]{1,8}-[0-9]{1,3}")
# Linhas com menos deslocamentos que isso na janela ficam fora dos rankings: poucos
# trechos dão uma média instável.
DESLOCAMENTOS_MINIMOS = 3
# Média de um ou dois intervalos não diz se a linha está irregular: pode ser uma passagem que
# o GPS não pegou.
INTERVALOS_MINIMOS = 3
MEIA_CELULA_GRAUS = 0.005  # a gold agrupa em células de 0,01°


class Conexao(Protocol):
    def consultar(self, sql: str) -> pd.DataFrame: ...


class Trino:
    """Conexão com o Trino (por padrão, no catálogo ``lakehouse``)."""

    def __init__(
        self,
        host: str,
        porta: int,
        usuario: str = "painel",
        propriedades: dict[str, str] | None = None,
        catalogo: str = "lakehouse",
    ) -> None:
        self.host, self.porta, self.usuario = host, porta, usuario
        self.propriedades = dict(propriedades or {})
        self.catalogo = catalogo

    def consultar(self, sql: str) -> pd.DataFrame:
        import trino

        conexao = trino.dbapi.connect(
            host=self.host,
            port=self.porta,
            user=self.usuario,
            catalog=self.catalogo,
            session_properties=self.propriedades,
        )
        with closing(conexao):
            cursor = conexao.cursor()
            cursor.execute(sql)
            linhas = cursor.fetchall()
            colunas = [c[0] for c in cursor.description]
        return pd.DataFrame(linhas, columns=colunas)


def conexao_padrao() -> Conexao:
    return Trino(
        os.environ.get("TRINO_HOST", "localhost"), int(os.environ.get("TRINO_PORT", "8088"))
    )


def _horas(horas: int) -> int:
    if horas not in JANELAS.values():
        raise ValueError(f"Janela não permitida: {horas}")
    return horas


def _desde_o_mais_recente(tabela: str, horas: int) -> str:
    """Filtro das ``horas`` mais recentes da tabela, contando a hora do dado mais novo.

    A gold é por hora cheia e a mais recente costuma estar pela metade: "1 hora" pega a
    hora em andamento mais a anterior completa (N + 1 horas da tabela).
    """
    return (
        f"inicio_hora >= (SELECT max(inicio_hora) FROM {tabela}) - INTERVAL '{_horas(horas)}' HOUR"
    )


def posicao_mais_recente(con: Conexao) -> datetime | None:
    """O "agora" do painel: o horário da posição mais nova da silver.

    Procura primeiro no último dia, o que deixa o Trino ler só as partições recentes (a
    silver é particionada por dia de ``posicao_em``); só com a pipeline parada há mais de
    um dia cai na tabela inteira. Todas as consultas ao vivo usam este mesmo instante.
    """
    for filtro in ("WHERE posicao_em > current_timestamp - INTERVAL '1' DAY", ""):
        df = con.consultar(f"SELECT max(posicao_em) AS fim FROM silver.posicoes {filtro}")
        fim = None if df.empty else df.iloc[0, 0]
        if fim is not None and not pd.isna(fim):
            return pd.Timestamp(fim).to_pydatetime()
    return None


def _instante(momento: datetime) -> str:
    """Literal SQL de um instante (vem do Trino, nunca do usuário; conferido mesmo assim)."""
    if not isinstance(momento, datetime) or momento.tzinfo is None:
        raise ValueError(f"Instante inválido: {momento!r}")
    return f"TIMESTAMP '{momento.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f} UTC'"


def onibus_agora(con: Conexao, agora: datetime) -> pd.DataFrame:
    """Última posição de cada ônibus nos minutos antes de ``agora``."""
    fim = _instante(agora)
    return con.consultar(
        f"""
        WITH recentes AS (
            SELECT p.*, row_number() OVER (PARTITION BY prefixo ORDER BY posicao_em DESC) AS ordem
            FROM silver.posicoes AS p
            WHERE posicao_em > {fim} - INTERVAL '{MINUTOS_AO_VIVO}' MINUTE
                AND posicao_em <= {fim}
        )
        SELECT
            prefixo,
            coalesce(letreiro, '?') AS letreiro,
            sentido,
            coalesce(nome_linha, 'linha fora do GTFS') AS nome_linha,
            latitude,
            longitude,
            posicao_em,
            format_datetime(posicao_em AT TIME ZONE '{FUSO}', 'HH:mm:ss') AS horario
        FROM recentes
        WHERE ordem = 1
        """
    )


def rastros(con: Conexao, agora: datetime) -> pd.DataFrame:
    """Caminho de cada ônibus nos minutos antes de ``agora``: as posições em ordem, [lon, lat],
    e o instante de cada uma em segundos desde o início da janela (0 a 600)."""
    segundos = MINUTOS_DE_RASTRO * 60
    return con.consultar(
        f"""
        WITH limite AS (SELECT {_instante(agora)} AS fim)
        SELECT
            p.prefixo,
            max_by(coalesce(p.letreiro, '?'), p.posicao_em) AS letreiro,
            max_by(p.sentido, p.posicao_em) AS sentido,
            max_by(coalesce(p.nome_linha, 'linha fora do GTFS'), p.posicao_em) AS nome_linha,
            array_agg(ARRAY[round(p.longitude, 5), round(p.latitude, 5)] ORDER BY p.posicao_em)
                AS caminho,
            array_agg(
                CAST(date_diff('second', l.fim, p.posicao_em) + {segundos} AS double)
                ORDER BY p.posicao_em
            ) AS tempos
        FROM silver.posicoes AS p
        CROSS JOIN limite AS l
        WHERE p.posicao_em > l.fim - INTERVAL '{MINUTOS_DE_RASTRO}' MINUTE
            AND p.posicao_em <= l.fim
        GROUP BY p.prefixo
        HAVING count(*) >= 2
        """
    )


def espaco_tempo(con: Conexao, agora: datetime, letreiro: str, horas: int) -> pd.DataFrame:
    """Posições de uma linha projetadas no trajeto planejado: quilômetro do trajeto em que
    cada ônibus estava, a cada instante (base do diagrama espaço-tempo)."""
    if not _LETREIRO.fullmatch(letreiro):
        raise ValueError(f"Letreiro inválido: {letreiro!r}")
    horas = min(_horas(horas), HORAS_ESPACO_TEMPO)
    return con.consultar(
        f"""
        WITH linha AS (
            SELECT sentido, min(shape_id) AS shape_id
            FROM silver.linhas
            WHERE letreiro = '{letreiro}' AND shape_id IS NOT NULL
            GROUP BY sentido
        ),
        posicoes AS (
            SELECT p.prefixo, p.sentido, p.posicao_em, p.latitude, p.longitude, l.shape_id
            FROM silver.posicoes AS p
            JOIN linha AS l ON l.sentido = p.sentido
            WHERE p.letreiro = '{letreiro}'
                AND p.posicao_em > {_instante(agora)} - INTERVAL '{horas}' HOUR
                AND p.posicao_em <= {_instante(agora)}
        ),
        projetadas AS (
            SELECT
                prefixo,
                sentido,
                posicao_em,
                min_by(distancia_m, d2) AS distancia_m,
                min(d2) AS d2
            FROM (
                SELECT
                    p.prefixo,
                    p.sentido,
                    p.posicao_em,
                    t.distancia_m,
                    power(t.latitude - p.latitude, 2)
                        + power((t.longitude - p.longitude) * cos(radians(p.latitude)), 2)
                        AS d2
                FROM posicoes AS p
                JOIN silver.trajetos AS t ON t.shape_id = p.shape_id
            )
            GROUP BY prefixo, sentido, posicao_em
        )
        SELECT
            prefixo,
            sentido,
            CAST(posicao_em AT TIME ZONE '{FUSO}' AS timestamp(0)) AS hora_local,
            round(distancia_m / 1000, 2) AS km
        FROM projetadas
        WHERE sqrt(d2) * 111320 < {DISTANCIA_MAXIMA_DA_ROTA_M}
        ORDER BY prefixo, posicao_em
        """
    )


def trajetos_planejados(con: Conexao, letreiros: tuple[str, ...]) -> pd.DataFrame:
    """Desenho do trajeto de cada linha e sentido no GTFS, para os letreiros pedidos."""
    validos = sorted({letreiro for letreiro in letreiros if _LETREIRO.fullmatch(letreiro)})
    if not validos:
        return pd.DataFrame(columns=["letreiro", "sentido", "nome_linha", "caminho"])
    lista = ", ".join(f"'{letreiro}'" for letreiro in validos)
    return con.consultar(
        f"""
        WITH linhas AS (
            SELECT letreiro, sentido, max(nome) AS nome_linha, min(shape_id) AS shape_id
            FROM silver.linhas
            WHERE letreiro IN ({lista}) AND shape_id IS NOT NULL
            GROUP BY letreiro, sentido
        )
        SELECT
            l.letreiro,
            l.sentido,
            l.nome_linha,
            array_agg(ARRAY[round(t.longitude, 5), round(t.latitude, 5)] ORDER BY t.sequencia)
                AS caminho
        FROM linhas AS l
        JOIN silver.trajetos AS t ON t.shape_id = l.shape_id
        GROUP BY l.letreiro, l.sentido, l.nome_linha
        """
    )


def velocidade_por_celula(con: Conexao, horas: int) -> pd.DataFrame:
    """Velocidade média por célula de ~1 km na janela (média das horas, pesada pelos trechos)."""
    tabela = "gold.velocidade_grade_hora"
    return con.consultar(
        f"""
        SELECT
            latitude_celula,
            longitude_celula,
            sum(deslocamentos) AS deslocamentos,
            max(veiculos) AS veiculos,
            max(linhas) AS linhas,
            round(sum(velocidade_media_kmh * deslocamentos) / sum(deslocamentos), 1)
                AS velocidade_media_kmh,
            round(sum(pct_parado * deslocamentos) / sum(deslocamentos), 1) AS pct_parado
        FROM {tabela}
        WHERE {_desde_o_mais_recente(tabela, horas)}
        GROUP BY latitude_celula, longitude_celula
        """
    )


def velocidade_por_linha(con: Conexao, horas: int) -> pd.DataFrame:
    """Velocidade de cada linha na janela: km percorridos / horas rodando."""
    tabela = "gold.velocidade_linha_hora"
    return con.consultar(
        f"""
        SELECT
            letreiro,
            sentido,
            coalesce(max(nome_linha), letreiro) AS nome_linha,
            sum(deslocamentos) AS deslocamentos,
            max(veiculos) AS veiculos,
            round(sum(km_percorridos), 2) AS km_percorridos,
            round(
                sum(km_percorridos)
                / nullif(sum(km_percorridos / nullif(velocidade_media_kmh, 0)), 0),
                1
            ) AS velocidade_media_kmh,
            round(sum(pct_parado * deslocamentos) / sum(deslocamentos), 1) AS pct_parado
        FROM {tabela}
        WHERE {_desde_o_mais_recente(tabela, horas)}
        GROUP BY letreiro, sentido
        """
    )


def intervalos_por_linha(con: Conexao, horas: int) -> pd.DataFrame:
    """Intervalo entre ônibus observado contra o planejado, por linha, na janela."""
    tabela = "gold.headway_linha_hora"
    return con.consultar(
        f"""
        SELECT
            letreiro,
            sentido,
            coalesce(max(nome_linha), letreiro) AS nome_linha,
            sum(intervalos) AS intervalos,
            round(sum(headway_medio_min * intervalos) / sum(intervalos), 1) AS observado_min,
            -- Pesado como o observado: o maior das horas misturaria a madrugada com o pico.
            round(
                sum(headway_planejado_min * intervalos)
                    / nullif(sum(CASE WHEN headway_planejado_min IS NOT NULL
                        THEN intervalos END), 0),
                1
            ) AS planejado_min,
            sum(comboios) AS comboios,
            sum(buracos) AS buracos
        FROM {tabela}
        WHERE {_desde_o_mais_recente(tabela, horas)}
        GROUP BY letreiro, sentido
        """
    )


def qualidade_por_hora(con: Conexao) -> pd.DataFrame:
    """Saúde dos dados nas últimas 24 horas, hora a hora (hora local)."""
    tabela = "gold.qualidade_hora"
    return con.consultar(
        f"""
        SELECT
            CAST(inicio_hora AT TIME ZONE '{FUSO}' AS timestamp(0)) AS hora_local,
            posicoes_validas,
            posicoes_rejeitadas,
            pct_rejeitadas,
            pct_com_gtfs,
            defasagem_mediana_s
        FROM {tabela}
        WHERE {_desde_o_mais_recente(tabela, 24)}
        ORDER BY inicio_hora
        """
    )


# ------------------------------------------------------------------ preparo


def rotulo_linha(df: pd.DataFrame) -> pd.Series:
    """``8000-10 → Pça. Ramos de Azevedo``: o sentido 1 vai, o 2 volta."""
    seta = df["sentido"].map({1: "→", 2: "←"}).fillna("·")
    return df["letreiro"] + " " + seta + " " + df["nome_linha"].fillna("")


def sao_simulados(onibus: pd.DataFrame) -> bool:
    """Ônibus da simulação (``FONTE=simulacao``): o prefixo começa com S; os reais só têm
    números."""
    if onibus.empty:
        return False
    return bool(onibus["prefixo"].astype(str).str.fullmatch(r"S\d+").any())


def filtrar_linhas(df: pd.DataFrame, letreiros: list[str]) -> pd.DataFrame:
    if not letreiros or df.empty:
        return df
    return df[df["letreiro"].isin(letreiros)]


def numeros(df: pd.DataFrame, colunas: list[str]) -> pd.DataFrame:
    """Converte as colunas para número (tabela vazia chega com tipo ``object``)."""
    resultado = df.copy()
    for coluna in colunas:
        resultado[coluna] = pd.to_numeric(resultado[coluna], errors="coerce")
    return resultado


def mais_lentas(linhas: pd.DataFrame, n: int = 12) -> pd.DataFrame:
    linhas = numeros(linhas, ["deslocamentos", "velocidade_media_kmh"])
    confiaveis = linhas[
        (linhas["deslocamentos"] >= DESLOCAMENTOS_MINIMOS) & linhas["velocidade_media_kmh"].notna()
    ]
    resultado = confiaveis.nsmallest(n, "velocidade_media_kmh").copy()
    resultado["linha"] = rotulo_linha(resultado)
    return resultado


def mais_irregulares(intervalos: pd.DataFrame, n: int = 12) -> pd.DataFrame:
    """Linhas cujo intervalo observado mais passa do planejado."""
    intervalos = numeros(intervalos, ["intervalos", "observado_min", "planejado_min"])
    com_plano = intervalos[
        (intervalos["planejado_min"] > 0) & (intervalos["intervalos"] >= INTERVALOS_MINIMOS)
    ].copy()
    com_plano["razao"] = com_plano["observado_min"] / com_plano["planejado_min"]
    resultado = com_plano.nlargest(n, "razao")
    resultado["linha"] = rotulo_linha(resultado)
    return resultado


def velocidade_da_cidade(linhas: pd.DataFrame) -> float | None:
    """Velocidade média de todos os ônibus: km somados / horas somadas."""
    linhas = numeros(linhas, ["km_percorridos", "velocidade_media_kmh"])
    validas = linhas[linhas["velocidade_media_kmh"] > 0]
    if validas.empty:
        return None
    horas = (validas["km_percorridos"] / validas["velocidade_media_kmh"]).sum()
    return round(float(validas["km_percorridos"].sum() / horas), 1) if horas else None


def pct_parado_geral(linhas: pd.DataFrame) -> float | None:
    """Parte dos trechos abaixo de 5 km/h, somando todas as linhas."""
    linhas = numeros(linhas, ["pct_parado", "deslocamentos"])
    total = linhas["deslocamentos"].sum()
    if not total:
        return None
    return round(float((linhas["pct_parado"] * linhas["deslocamentos"]).sum() / total), 1)


def _km_entre(a: list[float], b: list[float]) -> float:
    """Distância em km entre dois pontos [lon, lat] (haversine)."""
    lon1, lat1, lon2, lat2 = map(math.radians, (*a, *b))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def sem_saltos(caminho: list, tempos: list) -> tuple[list, list]:
    """Tira do caminho as posições que exigiriam mais que ``VELOCIDADE_MAXIMA_KMH`` desde a
    última aceita: salto de GPS, que viraria uma agulha no mapa e uma velocidade falsa."""
    if not caminho:
        return [], []
    limpo, instantes = [caminho[0]], [tempos[0]]
    for ponto, instante in zip(caminho[1:], tempos[1:], strict=True):
        km = _km_entre(limpo[-1], ponto)
        horas = (instante - instantes[-1]) / 3600
        if (horas > 0 and km / horas <= VELOCIDADE_MAXIMA_KMH) or km < 0.05:
            limpo.append(ponto)
            instantes.append(instante)
    return limpo, instantes


def velocidade_do_rastro(caminho: list, tempos: list) -> float | None:
    """Velocidade média no caminho recente (km/h). Menos de 1 minuto de dados: sem valor."""
    if len(caminho) < 2 or tempos[-1] - tempos[0] < 60:
        return None
    km = sum(_km_entre(a, b) for a, b in zip(caminho, caminho[1:], strict=False))
    return round(km / ((tempos[-1] - tempos[0]) / 3600), 1)


def com_velocidade(rastros: pd.DataFrame) -> pd.DataFrame:
    """Limpa os saltos de GPS de cada caminho e calcula a velocidade dele."""
    resultado = rastros.copy()
    limpos = [
        sem_saltos(c, t) for c, t in zip(resultado["caminho"], resultado["tempos"], strict=True)
    ]
    resultado["caminho"] = [c for c, _ in limpos]
    resultado["tempos"] = [t for _, t in limpos]
    resultado["velocidade_kmh"] = [
        velocidade_do_rastro(c, t)
        for c, t in zip(resultado["caminho"], resultado["tempos"], strict=True)
    ]
    return resultado


def _sem_avancos_impossiveis(df: pd.DataFrame) -> pd.DataFrame:
    """Numa linha circular, o terminal fica perto do km 0 e do km final: o GPS parado ali
    alterna entre os dois. Avanço mais rápido que ``VELOCIDADE_MAXIMA_KMH`` desde a última
    posição aceita é descartado; voltar ao começo continua valendo (é viagem nova)."""
    manter = []
    ultimo: tuple | None = None
    for chave, km, hora in zip(
        zip(df["prefixo"], df["sentido"], strict=True), df["km"], df["hora_local"], strict=True
    ):
        if ultimo is not None and ultimo[0] == chave:
            horas = (hora - ultimo[2]).total_seconds() / 3600
            avanco = km - ultimo[1]
            if avanco > 0.05 and (horas <= 0 or avanco / horas > VELOCIDADE_MAXIMA_KMH):
                manter.append(False)
                continue
        manter.append(True)
        ultimo = (chave, km, hora)
    return df[manter]


def viagens(posicoes: pd.DataFrame) -> pd.DataFrame:
    """Separa as viagens de cada ônibus no diagrama espaço-tempo: uma nova começa quando ele
    volta mais de 1 km no trajeto (recomeçou a linha) ou some por mais de 10 minutos."""
    if posicoes.empty:
        return posicoes.assign(viagem=pd.Series(dtype=str))
    df = numeros(posicoes, ["km"]).sort_values(["prefixo", "sentido", "hora_local"])
    df["hora_local"] = pd.to_datetime(df["hora_local"])
    df = _sem_avancos_impossiveis(df)
    grupo = df.groupby(["prefixo", "sentido"])
    nova = (grupo["km"].diff() < -1) | (grupo["hora_local"].diff() > pd.Timedelta(minutes=10))
    df["viagem"] = (
        df["prefixo"].astype(str)
        + "-"
        + df["sentido"].astype(str)
        + "-"
        + nova.groupby([df["prefixo"], df["sentido"]]).cumsum().astype(str)
    )
    return df


def celulas_como_quadrados(celulas: pd.DataFrame) -> pd.DataFrame:
    """Acrescenta o polígono de cada célula (para a camada do mapa)."""
    resultado = celulas.copy()
    m = MEIA_CELULA_GRAUS
    resultado["poligono"] = [
        [[lon - m, lat - m], [lon + m, lat - m], [lon + m, lat + m], [lon - m, lat + m]]
        for lat, lon in zip(
            resultado["latitude_celula"], resultado["longitude_celula"], strict=True
        )
    ]
    return resultado
