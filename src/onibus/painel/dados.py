"""Consultas do painel: a gold e as últimas posições da silver, pelo Trino.

As janelas ("última hora", "últimas 3 horas"...) contam a partir do dado mais recente de
cada tabela, e não do relógio: o painel mostra algo útil mesmo com a pipeline parada ou
reproduzindo uma gravação. Nenhum texto digitado no painel entra no SQL: o filtro de
linhas é aplicado depois, no pandas, e os letreiros que buscam o trajeto planejado só
entram se tiverem o formato de letreiro da SPTrans.
"""

from __future__ import annotations

import os
import re
from contextlib import closing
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
# Formato dos letreiros da SPTrans (8000-10, 917H-10). Só o que casa com ele entra no SQL.
_LETREIRO = re.compile(r"[0-9A-Z]{1,8}-[0-9]{1,3}")
# Linhas com menos deslocamentos que isso na janela ficam fora dos rankings: poucos
# trechos dão uma média instável.
DESLOCAMENTOS_MINIMOS = 3
MEIA_CELULA_GRAUS = 0.005  # a gold agrupa em células de 0,01°


class Conexao(Protocol):
    def consultar(self, sql: str) -> pd.DataFrame: ...


class Trino:
    """Conexão com o Trino, no catálogo ``lakehouse``."""

    def __init__(self, host: str, porta: int, usuario: str = "painel") -> None:
        self.host, self.porta, self.usuario = host, porta, usuario

    def consultar(self, sql: str) -> pd.DataFrame:
        import trino

        conexao = trino.dbapi.connect(
            host=self.host, port=self.porta, user=self.usuario, catalog="lakehouse"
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
    """Filtro das ``horas`` mais recentes da tabela, contando a hora do dado mais novo."""
    return (
        f"inicio_hora > (SELECT max(inicio_hora) FROM {tabela}) - INTERVAL '{_horas(horas)}' HOUR"
    )


def onibus_agora(con: Conexao) -> pd.DataFrame:
    """Última posição de cada ônibus nos minutos mais recentes, com a velocidade do trecho."""
    return con.consultar(
        f"""
        WITH recentes AS (
            SELECT p.*, row_number() OVER (PARTITION BY prefixo ORDER BY posicao_em DESC) AS ordem
            FROM silver.posicoes AS p
            WHERE posicao_em > (SELECT max(posicao_em) FROM silver.posicoes)
                - INTERVAL '{MINUTOS_AO_VIVO}' MINUTE
        )
        SELECT
            r.prefixo,
            coalesce(r.letreiro, '?') AS letreiro,
            r.sentido,
            coalesce(r.nome_linha, 'linha fora do GTFS') AS nome_linha,
            r.latitude,
            r.longitude,
            format_datetime(r.posicao_em AT TIME ZONE '{FUSO}', 'HH:mm:ss') AS horario,
            d.velocidade_kmh
        FROM recentes AS r
        LEFT JOIN intermediario.int_deslocamentos AS d
            ON d.prefixo = r.prefixo AND d.posicao_em = r.posicao_em
        WHERE r.ordem = 1
        """
    )


def rastros(con: Conexao) -> pd.DataFrame:
    """Caminho de cada ônibus nos minutos mais recentes: as posições em ordem, [lon, lat]."""
    return con.consultar(
        f"""
        SELECT
            prefixo,
            max_by(coalesce(letreiro, '?'), posicao_em) AS letreiro,
            max_by(sentido, posicao_em) AS sentido,
            max_by(coalesce(nome_linha, 'linha fora do GTFS'), posicao_em) AS nome_linha,
            array_agg(ARRAY[round(longitude, 5), round(latitude, 5)] ORDER BY posicao_em)
                AS caminho
        FROM silver.posicoes
        WHERE posicao_em > (SELECT max(posicao_em) FROM silver.posicoes)
            - INTERVAL '{MINUTOS_DE_RASTRO}' MINUTE
        GROUP BY prefixo
        HAVING count(*) >= 2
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
            max(headway_planejado_min) AS planejado_min,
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
    intervalos = numeros(intervalos, ["observado_min", "planejado_min"])
    com_plano = intervalos[intervalos["planejado_min"] > 0].copy()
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
