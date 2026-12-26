"""Painel: consultas, preparo dos dados e a página inteira (AppTest, sem navegador)."""

from __future__ import annotations

import json
import runpy
import sys
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("streamlit")

import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from onibus.cli import comando_painel  # noqa: E402
from onibus.painel import dados  # noqa: E402
from onibus.perguntas import responder  # noqa: E402
from onibus.perguntas.modelo import ModeloIndisponivel  # noqa: E402

APP = Path(dados.__file__).parent / "app.py"
AGORA = datetime(2026, 12, 20, 15, 30, 12, tzinfo=UTC)


def _onibus() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "prefixo": [90101, 90301],
            "letreiro": ["8000-10", "917H-10"],
            "sentido": [1, 1],
            "nome_linha": ["Term. Lapa - Pça. Ramos", "Term. Pirituba - Metrô Vl. Mariana"],
            "latitude": [-23.52, -23.54],
            "longitude": [-46.70, -46.72],
            "posicao_em": [
                datetime(2026, 12, 20, 15, 30, 5, tzinfo=UTC),
                datetime(2026, 12, 20, 15, 30, 12, tzinfo=UTC),
            ],
            "horario": ["12:30:05", "12:30:12"],
        }
    )


def _momento() -> pd.DataFrame:
    return pd.DataFrame({"fim": [AGORA]})


def _rastros() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "prefixo": [90101, 90301],
            "letreiro": ["8000-10", "917H-10"],
            "sentido": [1, 1],
            "nome_linha": ["Term. Lapa - Pça. Ramos", "Term. Pirituba - Metrô Vl. Mariana"],
            "caminho": [
                [[-46.702, -23.522], [-46.701, -23.521], [-46.70, -23.52]],
                [[-46.722, -23.541], [-46.72, -23.54]],
            ],
            # O primeiro andou ~300 m em 10 min (quase parado); o segundo tem só 30 s.
            "tempos": [[0.0, 300.0, 600.0], [570.0, 600.0]],
        }
    )


def _espaco_tempo() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "prefixo": [90301, 90301, 90301, 90301, 90302, 90302],
            "sentido": [1, 1, 1, 1, 2, 2],
            "hora_local": pd.to_datetime(
                [
                    "2026-12-20 12:00",
                    "2026-12-20 12:05",
                    "2026-12-20 12:10",
                    "2026-12-20 12:12",  # voltou ao começo: outra viagem
                    "2026-12-20 12:00",
                    "2026-12-20 12:05",
                ]
            ),
            "km": [1.0, 3.0, 5.5, 0.2, 2.0, 2.5],
        }
    )


def _trajetos() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "letreiro": ["8000-10", "8000-10", "917H-10"],
            "sentido": [1, 2, 1],
            "nome_linha": ["Term. Lapa", "Term. Lapa", "Term. Pirituba"],
            "caminho": [
                [[-46.71, -23.53], [-46.70, -23.52], [-46.69, -23.51]],
                [[-46.69, -23.51], [-46.70, -23.52], [-46.71, -23.53]],
                [[-46.73, -23.55], [-46.72, -23.54]],
            ],
        }
    )


def _celulas() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "latitude_celula": [-23.52, -23.54],
            "longitude_celula": [-46.70, -46.72],
            "deslocamentos": [12, 4],
            "veiculos": [2, 1],
            "linhas": [1, 1],
            "velocidade_media_kmh": [8.0, 27.5],
            "pct_parado": [40.0, 0.0],
        }
    )


def _linhas() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "letreiro": ["8000-10", "917H-10", "875A-10"],
            "sentido": [1, 1, 2],
            "nome_linha": ["Term. Lapa - Pça. Ramos", "Term. Pirituba - Metrô", "Aeroporto"],
            "deslocamentos": [10, 8, 2],
            "veiculos": [2, 2, 1],
            "km_percorridos": [10.0, 60.0, 1.0],
            "velocidade_media_kmh": [10.0, 30.0, 5.0],
            "pct_parado": [50.0, 0.0, 100.0],
        }
    )


def _intervalos() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "letreiro": ["917H-10", "8000-10", "875A-10", "701U-10"],
            "sentido": [1, 1, 1, 1],
            "nome_linha": [
                "Term. Pirituba - Metrô",
                "Term. Lapa - Pça. Ramos",
                "Aeroporto",
                "Metrô Santana - Cid. Universitária",
            ],
            "intervalos": [4, 3, 2, 2],
            "observado_min": [20.0, 9.0, 5.0, 80.0],
            "planejado_min": [10.0, 10.0, 0.0, 10.0],
            "comboios": [0, 1, 0, 0],
            "buracos": [2, 0, 0, 2],
        }
    )


def _qualidade() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "hora_local": pd.to_datetime(["2026-12-20 10:00", "2026-12-20 11:00"]),
            "posicoes_validas": [500, 520],
            "posicoes_rejeitadas": [5, 1],
            "pct_rejeitadas": [0.99, 0.19],
            "pct_com_gtfs": [98.0, 99.5],
            "defasagem_mediana_s": [12.0, 9.5],
        }
    )


class ConexaoFalsa:
    """Responde pela tabela citada no SQL e guarda o que foi consultado."""

    # Na ordem: a primeira marca encontrada no SQL decide a resposta.
    RESPOSTAS = {
        "max(posicao_em) AS fim": _momento,
        "AS d2": _espaco_tempo,
        "JOIN silver.trajetos": _trajetos,
        "AS caminho": _rastros,
        "FROM silver.posicoes": _onibus,
        "FROM gold.velocidade_grade_hora": _celulas,
        "FROM gold.velocidade_linha_hora": _linhas,
        "FROM gold.headway_linha_hora": _intervalos,
        "FROM gold.qualidade_hora": _qualidade,
    }

    def __init__(self) -> None:
        self.consultas: list[str] = []

    def consultar(self, sql: str) -> pd.DataFrame:
        self.consultas.append(sql)
        for marca, resposta in self.RESPOSTAS.items():
            if marca in sql:
                return resposta()
        raise AssertionError(f"consulta inesperada: {sql}")


# ------------------------------------------------------------------ consultas


def test_janela_vira_intervalo_a_partir_do_dado_mais_recente():
    con = ConexaoFalsa()
    dados.velocidade_por_linha(con, 3)

    sql = con.consultas[0]
    assert "FROM gold.velocidade_linha_hora" in sql
    # >=: a hora em andamento (pela metade) mais as 3 completas anteriores.
    assert (
        "inicio_hora >= (SELECT max(inicio_hora) FROM gold.velocidade_linha_hora)"
        " - INTERVAL '3' HOUR" in sql
    )


def test_intervalo_planejado_e_pesado_como_o_observado():
    con = ConexaoFalsa()
    dados.intervalos_por_linha(con, 24)

    [sql] = con.consultas
    assert "max(headway_planejado_min)" not in sql
    assert "sum(headway_planejado_min * intervalos)" in sql


def test_momento_mais_recente_olha_primeiro_o_ultimo_dia():
    con = ConexaoFalsa()
    assert dados.posicao_mais_recente(con) == AGORA
    assert "current_timestamp - INTERVAL '1' DAY" in con.consultas[0]

    class SoTabelaInteira(ConexaoFalsa):
        def consultar(self, sql):
            self.consultas.append(sql)
            return pd.DataFrame({"fim": [None if "INTERVAL" in sql else AGORA]})

    con = SoTabelaInteira()
    assert dados.posicao_mais_recente(con) == AGORA  # pipeline parada há mais de um dia
    assert len(con.consultas) == 2


@pytest.mark.parametrize("momento", [datetime(2026, 12, 20), "2026-12-20'; DROP TABLE x; --"])
def test_instante_no_sql_so_com_fuso(momento):
    with pytest.raises(ValueError, match="Instante inválido"):
        dados.onibus_agora(ConexaoFalsa(), momento)


@pytest.mark.parametrize("horas", [0, 2, 100, "1; DROP TABLE x"])
def test_so_janelas_da_lista_entram_no_sql(horas):
    with pytest.raises(ValueError, match="Janela não permitida"):
        dados.velocidade_por_celula(ConexaoFalsa(), horas)


def test_onibus_agora_pega_a_ultima_posicao_de_cada_um():
    con = ConexaoFalsa()
    dados.onibus_agora(con, AGORA)

    sql = con.consultas[0]
    assert "PARTITION BY prefixo ORDER BY posicao_em DESC" in sql
    # Instante literal: o Trino poda as partições e todas as consultas usam o mesmo "agora".
    assert (
        f"posicao_em > TIMESTAMP '2026-12-20 15:30:12.000000 UTC' "
        f"- INTERVAL '{dados.MINUTOS_AO_VIVO}' MINUTE" in sql
    )
    assert "SELECT max(posicao_em)" not in sql
    assert "WHERE ordem = 1" in sql


def test_rastro_junta_as_posicoes_recentes_de_cada_onibus_em_ordem():
    con = ConexaoFalsa()
    dados.rastros(con, AGORA)

    sql = con.consultas[0]
    assert "ORDER BY p.posicao_em)" in sql and "AS caminho" in sql
    assert f"INTERVAL '{dados.MINUTOS_DE_RASTRO}' MINUTE" in sql
    assert "GROUP BY p.prefixo" in sql
    assert "HAVING count(*) >= 2" in sql


def test_rastro_traz_o_instante_de_cada_posicao_na_janela():
    con = ConexaoFalsa()
    dados.rastros(con, AGORA)

    sql = con.consultas[0]
    assert "date_diff('second', l.fim, p.posicao_em) + 600" in sql
    assert "AS tempos" in sql


def test_espaco_tempo_projeta_no_trajeto_e_limita_a_janela():
    con = ConexaoFalsa()
    dados.espaco_tempo(con, AGORA, "917H-10", 24)

    [sql] = con.consultas
    assert "letreiro = '917H-10'" in sql
    assert f"INTERVAL '{dados.HORAS_ESPACO_TEMPO}' HOUR" in sql
    assert f"< {dados.DISTANCIA_MAXIMA_DA_ROTA_M}" in sql


@pytest.mark.parametrize("letreiro", ["?", "x' OR 1=1 --", ""])
def test_espaco_tempo_recusa_letreiro_invalido(letreiro):
    with pytest.raises(ValueError, match="Letreiro inválido"):
        dados.espaco_tempo(ConexaoFalsa(), AGORA, letreiro, 1)


def test_trajeto_planejado_busca_so_letreiros_validos():
    con = ConexaoFalsa()
    dados.trajetos_planejados(con, ("917H-10", "8000-10", "?", "x'); DROP TABLE y; --"))

    [sql] = con.consultas
    assert "letreiro IN ('8000-10', '917H-10')" in sql
    assert "DROP" not in sql
    assert "ORDER BY t.sequencia" in sql


def test_trajeto_planejado_sem_letreiro_valido_nem_consulta():
    con = ConexaoFalsa()
    vazio = dados.trajetos_planejados(con, ("?", "abc"))

    assert con.consultas == []
    assert vazio.empty and "caminho" in vazio.columns


def test_trino_devolve_dataframe_com_os_nomes_das_colunas(monkeypatch):
    import trino

    class Cursor:
        description = [("letreiro",), ("veiculos",)]

        def execute(self, sql):
            self.sql = sql

        def fetchall(self):
            return [["8000-10", 3]]

    class Conexao:
        def cursor(self):
            return Cursor()

        def close(self):
            self.fechada = True

    argumentos = {}

    def conectar(**kwargs):
        argumentos.update(kwargs)
        return Conexao()

    monkeypatch.setattr(trino.dbapi, "connect", conectar)
    df = dados.Trino("trino", 8080).consultar("SELECT 1")

    assert df.to_dict("records") == [{"letreiro": "8000-10", "veiculos": 3}]
    assert argumentos == {
        "host": "trino",
        "port": 8080,
        "user": "painel",
        "catalog": "lakehouse",
        "session_properties": {},
    }


def test_conexao_padrao_le_o_ambiente(monkeypatch):
    monkeypatch.setenv("TRINO_HOST", "trino")
    monkeypatch.setenv("TRINO_PORT", "8080")
    con = dados.conexao_padrao()

    assert (con.host, con.porta) == ("trino", 8080)


# ------------------------------------------------------------------ preparo


def test_mais_lentas_ignora_linha_com_poucos_trechos_e_ordena():
    lentas = dados.mais_lentas(_linhas())

    # 875A-10 tem só 2 deslocamentos: fica de fora mesmo sendo a mais lenta.
    assert lentas["letreiro"].tolist() == ["8000-10", "917H-10"]
    assert lentas["linha"].iloc[0] == "8000-10 → Term. Lapa - Pça. Ramos"


def test_rotulo_mostra_o_sentido():
    df = pd.DataFrame({"letreiro": ["A", "B"], "sentido": [1, 2], "nome_linha": ["x", "y"]})

    assert dados.rotulo_linha(df).tolist() == ["A → x", "B ← y"]


def test_mais_irregulares_ordena_pela_razao_e_ignora_sem_plano_ou_com_poucos_intervalos():
    irregulares = dados.mais_irregulares(_intervalos())

    assert irregulares["letreiro"].tolist() == ["917H-10", "8000-10"]
    assert irregulares["razao"].tolist() == [2.0, 0.9]


def test_velocidade_da_cidade_pesa_pelo_tempo_rodando():
    # 10 km a 10 km/h (1 h) + 60 km a 30 km/h (2 h) + 1 km a 5 km/h (0,2 h) = 71 km em 3,2 h.
    assert dados.velocidade_da_cidade(_linhas()) == round(71 / 3.2, 1)
    assert dados.velocidade_da_cidade(_linhas().iloc[0:0]) is None


def test_tempo_parado_pesa_pelos_trechos():
    # (50% x 10 + 0% x 8 + 100% x 2) / 20 trechos
    assert dados.pct_parado_geral(_linhas()) == 35.0
    assert dados.pct_parado_geral(_linhas().iloc[0:0]) is None


def test_velocidade_do_rastro():
    # 0,01° de latitude ~ 1,11 km, percorridos em 2 minutos: ~33 km/h.
    caminho = [[-46.6, -23.50], [-46.6, -23.51]]
    assert dados.velocidade_do_rastro(caminho, [0, 120]) == pytest.approx(33.4, abs=0.1)
    # Menos de 1 minuto entre a primeira e a última posição: pouco para medir.
    assert dados.velocidade_do_rastro(caminho, [0, 59]) is None


def test_salto_de_gps_sai_do_caminho_e_nao_infla_a_velocidade():
    # 0,01° de latitude (~1,1 km) a cada 2 min; no meio, um ponto 10 km fora 30 s depois.
    caminho = [[-46.6, -23.50], [-46.6, -23.60], [-46.6, -23.51], [-46.6, -23.52]]
    tempos = [0.0, 30.0, 120.0, 240.0]

    limpo, instantes = dados.sem_saltos(caminho, tempos)
    assert limpo == [[-46.6, -23.50], [-46.6, -23.51], [-46.6, -23.52]]
    assert instantes == [0.0, 120.0, 240.0]

    rastro = dados.com_velocidade(pd.DataFrame({"caminho": [caminho], "tempos": [tempos]}))
    assert rastro["velocidade_kmh"].iloc[0] == pytest.approx(33.4, abs=0.1)
    # Parado no mesmo lugar com o mesmo instante: o ponto fica (não é salto).
    assert dados.sem_saltos([[0, 0], [0, 0]], [0.0, 0.0]) == ([[0, 0], [0, 0]], [0.0, 0.0])
    assert dados.sem_saltos([], []) == ([], [])


def test_viagens_ignoram_o_gps_pulando_no_terminal_da_linha_circular():
    # Parado no terminal, o GPS alterna entre o km 0,1 e o km 19,9 (o mesmo lugar).
    horas = pd.date_range("2026-12-20 12:00", periods=5, freq="30s")
    df = pd.DataFrame(
        {
            "prefixo": [90101] * 5,
            "sentido": [1] * 5,
            "km": [0.1, 19.9, 0.1, 19.9, 0.2],
            "hora_local": horas,
        }
    )

    resultado = dados.viagens(df)
    assert resultado["km"].tolist() == [0.1, 0.1, 0.2]
    assert resultado["viagem"].nunique() == 1


def test_viagens_separam_quando_o_onibus_recomeca_a_linha():
    df = dados.viagens(_espaco_tempo())

    assert df.groupby("viagem").size().to_dict() == {
        "90301-1-0": 3,
        "90301-1-1": 1,
        "90302-2-0": 2,
    }
    assert dados.viagens(_espaco_tempo().iloc[0:0]).empty


def test_celula_vira_quadrado_de_0_01_grau():
    quadrado = dados.celulas_como_quadrados(_celulas())["poligono"].iloc[0]

    assert quadrado[0] == pytest.approx([-46.705, -23.525])
    assert quadrado[2] == pytest.approx([-46.695, -23.515])


def test_filtrar_linhas():
    assert dados.filtrar_linhas(_onibus(), ["917H-10"])["prefixo"].tolist() == [90301]
    assert len(dados.filtrar_linhas(_onibus(), [])) == 2


def test_simulados_pelo_prefixo_com_s():
    assert not dados.sao_simulados(_onibus())
    assert not dados.sao_simulados(_onibus().iloc[0:0])
    assert dados.sao_simulados(_onibus().assign(prefixo=["S10000", "S10001"]))
    # Só o S seguido de números: um prefixo real com letra não vira simulação.
    assert not dados.sao_simulados(_onibus().assign(prefixo=["SP123", "90301"]))


def test_comando_do_painel_aponta_para_o_app():
    linha = comando_painel(8501)

    assert linha[:4] == [sys.executable, "-m", "streamlit", "run"]
    assert Path(linha[4]) == APP and APP.exists()
    assert linha[linha.index("--server.port") + 1] == "8501"


# ------------------------------------------------------------------ página


@pytest.fixture
def pagina(monkeypatch):
    st.cache_data.clear()
    con = ConexaoFalsa()
    monkeypatch.setattr(dados, "conexao_padrao", lambda: con)
    yield AppTest.from_file(str(APP), default_timeout=60)
    st.cache_data.clear()


def _metricas(at: AppTest) -> dict[str, str]:
    return {m.label: m.value for m in at.metric}


def _camadas(at: AppTest) -> dict[str, dict]:
    """Camadas do mapa pelo id."""
    [mapa] = at.get("deck_gl_json_chart")
    return {c["id"]: c for c in json.loads(mapa.proto.json)["layers"]}


def test_pagina_mostra_indicadores_mapa_e_graficos(pagina):
    at = pagina.run()

    assert not at.exception
    assert not at.warning
    assert _metricas(at) == {
        "Ônibus no mapa": "2",
        "Velocidade média": "22,2 km/h",
        "Tempo parado": "35,0%",
        "Atraso do GPS": "9,5 s",
    }
    # Sem as células (desligadas por padrão): trajeto planejado, caminho feito e posição.
    camadas = _camadas(at)
    assert list(camadas) == ["trajetos", "rastros", "onibus"]
    assert camadas["trajetos"]["@@type"] == "PathLayer"
    assert len(camadas["trajetos"]["data"]) == 3
    # O caminho some aos poucos: a TripsLayer fica parada no fim da janela de 10 min.
    rastros = camadas["rastros"]
    assert rastros["@@type"] == "TripsLayer"
    assert (rastros["currentTime"], rastros["trailLength"]) == (600, 600)
    assert rastros["data"][0]["caminho"][-1] == [-46.70, -23.52]
    # Na cor da velocidade: quase parado = azul mais escuro; sem 1 min de dados = cinza.
    assert [r["cor"] for r in rastros["data"]] == [[14, 61, 126, 235], [156, 156, 156, 235]]
    assert [o["cor"] for o in camadas["onibus"]["data"]] == [
        [14, 61, 126, 255],
        [156, 156, 156, 255],
    ]
    # Os trajetos buscados são os das linhas que estão no mapa.
    [sql] = [c for c in dados.conexao_padrao().consultas if "silver.trajetos" in c]
    assert "letreiro IN ('8000-10', '917H-10')" in sql
    assert not any("velocidade_grade_hora" in c for c in dados.conexao_padrao().consultas)
    assert [s.value for s in at.subheader] == [
        "Diagrama espaço-tempo",
        "Linhas mais lentas",
        "Intervalo entre ônibus",
        "Saúde dos dados nas últimas 24 horas",
        "Pergunte aos dados",
    ]
    assert len(at.get("vega_lite_chart")) == 3
    # Nenhuma pergunta feita: o modelo não é chamado e não aparece resposta.
    assert not at.success and not at.error and not at.code


def test_saude_dos_dados_tem_eixo_por_hora_e_nao_encolhe_sem_rejeicao(pagina):
    at = pagina.run()

    especificacao = json.loads(at.get("vega_lite_chart")[-1].proto.spec)
    x, y = especificacao["encoding"]["x"], especificacao["encoding"]["y"]
    # Duas horas de dados: uma marca a cada hora.
    assert x["axis"]["tickCount"] == 1
    # Rejeição máxima de 0,99%: o eixo vai até 1%.
    assert y["scale"]["domain"] == [0, 1.0]


def test_camada_de_velocidade_por_regiao(pagina):
    at = pagina.run()
    at.toggle(key="celulas").set_value(True).run()

    assert not at.exception
    camadas = _camadas(at)
    assert list(camadas) == ["celulas", "trajetos", "rastros", "onibus"]
    # A célula a 8 km/h fica na faixa mais escura; a de 27,5 km/h, na mais clara.
    cores = [c["cor"] for c in camadas["celulas"]["data"]]
    assert cores == [[14, 61, 126, 130], [132, 185, 243, 130]]


def test_muitas_linhas_no_mapa_pedem_o_filtro_para_o_trajeto(pagina, monkeypatch):
    monkeypatch.setattr(dados, "LIMITE_DE_TRAJETOS", 1)
    at = pagina.run()

    assert not at.exception
    assert "trajetos" not in _camadas(at)
    assert any("Escolha até 1 linhas" in c.value for c in at.caption)

    at.multiselect(key="linhas").set_value(["917H-10"]).run()
    assert "trajetos" in _camadas(at)


def test_filtro_de_linha_vale_para_onibus_e_indicadores(pagina):
    at = pagina.run()
    at.multiselect(key="linhas").set_value(["917H-10"]).run()

    assert not at.exception
    metricas = _metricas(at)
    assert metricas["Ônibus no mapa"] == "1"
    assert metricas["Velocidade média"] == "30,0 km/h"
    camadas = _camadas(at)
    assert len(camadas["onibus"]["data"]) == 1
    assert len(camadas["rastros"]["data"]) == 1
    sqls = dados.conexao_padrao().consultas
    assert "letreiro IN ('917H-10')" in [c for c in sqls if "IN (" in c][-1]
    # Com uma linha só, aparece o diagrama espaço-tempo: ida e volta.
    assert any("letreiro = '917H-10'" in c for c in sqls)
    assert len(at.get("vega_lite_chart")) == 5


def _vista_do_mapa(at: AppTest) -> dict:
    [mapa] = at.get("deck_gl_json_chart")
    return json.loads(mapa.proto.json)["initialViewState"]


def test_pagina_avisa_quando_os_dados_sao_simulados(pagina, monkeypatch):
    def avisos(at: AppTest) -> list[str]:
        return [i.value for i in at.info if "Dados simulados" in i.value]

    assert avisos(pagina.run()) == []

    simulados = _onibus().assign(prefixo=["S10000", "S10001"])
    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM silver.posicoes", lambda: simulados)
    st.cache_data.clear()
    at = pagina.run()

    assert not at.exception
    [aviso] = avisos(at)
    assert "GTFS" in aviso and "começa com S" in aviso


def test_onibus_sem_letreiro_nao_entra_no_filtro_de_linhas(pagina, monkeypatch):
    # Sem letreiro, o ônibus aparece no mapa como "?", mas "?" não é uma linha para escolher.
    sem_letreiro = _onibus().assign(letreiro=["?", "917H-10"])
    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM silver.posicoes", lambda: sem_letreiro)
    st.cache_data.clear()
    at = pagina.run()

    assert not at.exception
    assert "?" not in at.multiselect(key="linhas").options


def test_mapa_nao_volta_sozinho_a_cada_atualizacao(pagina, monkeypatch):
    at = pagina.run()
    sem_filtro = _vista_do_mapa(at)
    assert sem_filtro["zoom"] == 11

    # Os ônibus andam, mas a vista não muda: o Streamlit não reposiciona o mapa.
    andou = _onibus().assign(latitude=[-23.60, -23.62])
    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM silver.posicoes", lambda: andou)
    st.cache_data.clear()
    assert _vista_do_mapa(at.run()) == sem_filtro

    # Com filtro, centraliza uma vez na linha escolhida e fica ali.
    at.multiselect(key="linhas").set_value(["917H-10"]).run()
    com_filtro = _vista_do_mapa(at)
    assert (com_filtro["latitude"], com_filtro["zoom"]) == (-23.62, 12.5)
    st.cache_data.clear()
    assert _vista_do_mapa(at.run()) == com_filtro


def test_linha_escolhida_continua_no_filtro_quando_some_do_mapa(pagina, monkeypatch):
    at = pagina.run()
    at.multiselect(key="linhas").set_value(["917H-10"]).run()

    vazio = _onibus().iloc[0:0]
    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM silver.posicoes", lambda: vazio)
    monkeypatch.setitem(
        ConexaoFalsa.RESPOSTAS, "FROM gold.velocidade_linha_hora", lambda: _linhas().iloc[0:0]
    )
    st.cache_data.clear()
    at.run()

    assert not at.exception
    assert at.multiselect(key="linhas").value == ["917H-10"]


def test_legenda_usa_a_posicao_mais_recente_mesmo_na_virada_do_dia(pagina, monkeypatch):
    virada = _onibus().assign(
        posicao_em=[
            datetime(2026, 12, 21, 2, 59, 58, tzinfo=UTC),
            datetime(2026, 12, 21, 3, 0, 3, tzinfo=UTC),
        ],
        horario=["23:59:58", "00:00:03"],
    )
    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM silver.posicoes", lambda: virada)
    at = pagina.run()

    assert not at.exception
    assert any("Posição mais recente às 00:00:03" in c.value for c in at.caption)


def test_janela_muda_a_consulta(pagina):
    at = pagina.run()
    at.button_group(key="janela").set_value("24 horas").run()

    assert not at.exception
    sqls = dados.conexao_padrao().consultas
    assert any("INTERVAL '24' HOUR" in s and "velocidade_linha_hora" in s for s in sqls)


def test_sem_trino_a_pagina_avisa_e_nao_quebra(monkeypatch):
    st.cache_data.clear()

    def sem_trino():
        raise ConnectionError("trino:8080 recusou a conexão")

    monkeypatch.setattr(dados, "conexao_padrao", sem_trino)
    at = AppTest.from_file(str(APP), default_timeout=60).run()
    st.cache_data.clear()

    assert not at.exception
    assert len(at.warning) == 4  # o "agora" da silver e as três consultas da gold
    assert "recusou a conexão" in at.warning[0].value
    assert _metricas(at)["Ônibus no mapa"] == "0"
    assert _metricas(at)["Velocidade média"] == "—"
    assert len(at.info) == 3


# ------------------------------------------------------------------ perguntas


@pytest.fixture
def perguntas(pagina, monkeypatch):
    """A página com o modelo e a conexão das perguntas trocados por falsos."""
    feitas = []

    class Cliente:
        def fechar(self):
            pass

    monkeypatch.setattr(responder, "cliente_padrao", Cliente)
    monkeypatch.setattr(responder, "conexao_padrao", lambda: None)

    def usar(resultado):
        def falso(pergunta, modelo, conexao):
            feitas.append(pergunta)
            if isinstance(resultado, Exception):
                raise resultado
            return resultado(pergunta) if callable(resultado) else resultado

        monkeypatch.setattr(responder, "perguntar", falso)
        return feitas

    return usar


def _botao(at: AppTest, rotulo: str):
    [botao] = [b for b in at.button if b.label == rotulo]
    return botao


LENTAS = pd.DataFrame({"letreiro": ["8000-10"], "velocidade_media_kmh": [9.5]})


def test_pergunta_digitada_mostra_resposta_tabela_e_sql(pagina, perguntas):
    feitas = perguntas(
        lambda p: responder.Resposta(
            p, "Média por linha.", "SELECT 1 FROM gold.x", LENTAS, "A mais lenta custa R$ 0.", 1
        )
    )
    at = pagina.run()
    at.text_input(key="pergunta").input("Qual a linha mais lenta?")
    _botao(at, "Perguntar").click().run()

    assert not at.exception
    assert feitas == ["Qual a linha mais lenta?"]
    # O "$" não vira fórmula no Markdown do Streamlit.
    assert at.success[0].value == "A mais lenta custa R\\$ 0."
    assert at.dataframe[-1].value.equals(LENTAS)
    assert at.code[0].value == "SELECT\n  1\nFROM gold.x"  # formatado para ler
    assert at.code[0].language == "sql"


def test_exemplo_vira_pergunta_e_a_resposta_fica_na_atualizacao(pagina, perguntas):
    feitas = perguntas(lambda p: responder.Resposta(p, "x", "SELECT 1", LENTAS, "ok", 1))
    at = pagina.run()
    _botao(at, "Quais linhas tiveram mais comboios hoje?").click().run()
    at.run()  # outra execução (ex.: a atualização automática): não pergunta de novo

    assert feitas == ["Quais linhas tiveram mais comboios hoje?"]
    assert at.success[0].value == "ok"


def test_pergunta_sem_resposta_nos_dados(pagina, perguntas):
    perguntas(responder.Resposta("Lotação?", "Não há lotação.", resposta="Não há lotação."))
    at = pagina.run()
    tabelas = len(at.dataframe)
    at.text_input(key="pergunta").input("Lotação?")
    _botao(at, "Perguntar").click().run()

    assert [i.value for i in at.info][-1] == "Não há lotação."
    assert len(at.dataframe) == tabelas and not at.code


def test_pergunta_sem_sql_que_funcione_mostra_o_erro(pagina, perguntas):
    perguntas(responder.Resposta("?", "x", "SELECT y", tentativas=2, erro="o Trino deu erro: z"))
    at = pagina.run()
    at.text_input(key="pergunta").input("?")
    _botao(at, "Perguntar").click().run()

    assert "em 2 tentativas" in at.error[0].value
    assert "o Trino deu erro: z" in at.error[0].value
    assert at.code[0].value == "SELECT\n  y"


def test_sem_ollama_explica_como_subir(pagina, perguntas):
    perguntas(ModeloIndisponivel("o Ollama não respondeu"))
    at = pagina.run()
    at.text_input(key="pergunta").input("Qual a linha mais lenta?")
    _botao(at, "Perguntar").click().run()

    assert not at.exception
    [aviso] = at.warning
    assert "docker compose --profile perguntas up -d" in aviso.value


def test_pergunta_vazia_avisa(pagina, perguntas):
    perguntas(ValueError("Escreva uma pergunta."))
    at = pagina.run()
    _botao(at, "Perguntar").click().run()

    [aviso] = at.warning
    assert aviso.value == "Escreva uma pergunta."


# ------------------------------------------------------------------ script do CI

CONFERIR = Path(__file__).parents[1] / "scripts" / "conferir_painel.py"


@pytest.mark.parametrize("intervalos", [4, 1], ids=["com_intervalo", "poucos_intervalos"])
def test_conferencia_do_ci_aceita_a_pagina_com_e_sem_o_grafico_de_intervalo(
    pagina, monkeypatch, capsys, intervalos
):
    # A gravação de exemplo do CI tem poucos ônibus: às vezes nenhuma linha chega a
    # INTERVALOS_MINIMOS, e aí o gráfico de intervalo dá lugar a um aviso.
    def poucos():
        return _intervalos().assign(intervalos=intervalos)

    monkeypatch.setitem(ConexaoFalsa.RESPOSTAS, "FROM gold.headway_linha_hora", poucos)

    runpy.run_path(str(CONFERIR), run_name="__main__")

    saida = capsys.readouterr().out
    assert saida.rstrip().endswith("painel OK")
    assert f"com o de intervalo: {intervalos >= dados.INTERVALOS_MINIMOS}" in saida
