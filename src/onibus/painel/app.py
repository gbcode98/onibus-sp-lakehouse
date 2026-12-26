"""Painel do lakehouse: mapa ao vivo, indicadores da gold e perguntas em linguagem natural.

Rode com ``onibus painel`` (ou ``streamlit run src/onibus/painel/app.py``). Lê o Trino
em ``TRINO_HOST``:``TRINO_PORT`` e se atualiza sozinho a cada 30 segundos. As perguntas
usam o Ollama em ``OLLAMA_URL`` (perfil ``perguntas`` do compose).
"""

from __future__ import annotations

import html
import math
from datetime import datetime

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from onibus.painel import dados
from onibus.perguntas import responder, validacao
from onibus.perguntas.modelo import ModeloIndisponivel

ATUALIZAR_A_CADA_S = 30
CENTRO_SP = (-23.55, -46.63)
TEXTO_SECUNDARIO = "#666666"
AZUL, LARANJA = "#257de0", "#f47230"  # séries 1 e 2 da paleta categórica
CINZA_TRAJETO = "#8f8f8f"  # o planejado fica neutro; o que o ônibus fez, na cor da velocidade
BRANCO = [255, 255, 255]
# Velocidade -> cor da célula no mapa. Rampa sequencial de um só azul: mais escuro =
# mais lento, que é onde o trânsito trava. Degraus validados como rampa ordinal (o mais
# claro ainda tem 2:1 de contraste com o mapa). (limite superior em km/h, cor, legenda)
FAIXAS_VELOCIDADE = [
    (10, "#0e3d7e", "menos de 10 km/h"),
    (15, "#1757ac", "10 a 15"),
    (20, "#257de0", "15 a 20"),
    (25, "#519ced", "20 a 25"),
    (math.inf, "#84b9f3", "25 km/h ou mais"),
]
SEM_DADOS = (
    "Ainda sem dados. A gold é atualizada pelo Dagster a cada 15 minutos (job atualizar_gold)."
)


def rgb(cor: str) -> list[int]:
    return [int(cor[i : i + 2], 16) for i in (1, 3, 5)]


def cor_da_velocidade(kmh: float | None, opacidade: int = 190) -> list[int]:
    if kmh is None or pd.isna(kmh):
        return [*rgb("#9c9c9c"), opacidade]
    for limite, cor, _ in FAIXAS_VELOCIDADE:
        if kmh < limite:
            return [*rgb(cor), opacidade]
    raise AssertionError("a última faixa é infinita")


def _numero(valor: float | None, sufixo: str) -> str:
    return "—" if valor is None or pd.isna(valor) else f"{valor:.1f}".replace(".", ",") + sufixo


@st.cache_data(ttl=ATUALIZAR_A_CADA_S, show_spinner=False)
def carregar(consulta: str, *argumentos: object) -> pd.DataFrame:
    return getattr(dados, consulta)(dados.conexao_padrao(), *argumentos)


# O GTFS muda pouco: o desenho dos trajetos fica uma hora em cache.
@st.cache_data(ttl=3600, show_spinner=False)
def carregar_trajetos(consulta: str, letreiros: tuple[str, ...]) -> pd.DataFrame:
    return dados.trajetos_planejados(dados.conexao_padrao(), letreiros)


# Colunas de cada consulta: com o Trino fora, a seção recebe uma tabela vazia com elas.
COLUNAS = {
    "onibus_agora": [
        "prefixo",
        "letreiro",
        "sentido",
        "nome_linha",
        "latitude",
        "longitude",
        "posicao_em",
        "horario",
    ],
    "rastros": ["prefixo", "letreiro", "sentido", "nome_linha", "caminho", "tempos"],
    "espaco_tempo": ["prefixo", "sentido", "hora_local", "km"],
    "trajetos_planejados": ["letreiro", "sentido", "nome_linha", "caminho"],
    "velocidade_por_celula": [
        "latitude_celula",
        "longitude_celula",
        "deslocamentos",
        "veiculos",
        "linhas",
        "velocidade_media_kmh",
        "pct_parado",
    ],
    "velocidade_por_linha": [
        "letreiro",
        "sentido",
        "nome_linha",
        "deslocamentos",
        "veiculos",
        "km_percorridos",
        "velocidade_media_kmh",
        "pct_parado",
    ],
    "intervalos_por_linha": [
        "letreiro",
        "sentido",
        "nome_linha",
        "intervalos",
        "observado_min",
        "planejado_min",
        "comboios",
        "buracos",
    ],
    "qualidade_por_hora": [
        "hora_local",
        "posicoes_validas",
        "posicoes_rejeitadas",
        "pct_rejeitadas",
        "pct_com_gtfs",
        "defasagem_mediana_s",
    ],
}


def momento_atual() -> datetime | None:
    """O "agora" do painel (posição mais nova da silver), o mesmo para todas as consultas."""
    try:
        return carregar_momento()
    except Exception as erro:  # qualquer falha vira aviso no painel
        st.warning(f"Não deu para consultar a silver: {erro}")
        return None


@st.cache_data(ttl=ATUALIZAR_A_CADA_S, show_spinner=False)
def carregar_momento() -> datetime | None:
    return dados.posicao_mais_recente(dados.conexao_padrao())


def ao_vivo(consulta: str, agora: datetime | None, *argumentos: object) -> pd.DataFrame:
    """Consulta da silver presa ao mesmo "agora"; sem ele, tabela vazia (o aviso já saiu)."""
    if agora is None:
        return pd.DataFrame(columns=COLUNAS[consulta])
    return tentar(consulta, agora, *argumentos)


def tentar(consulta: str, *argumentos: object) -> pd.DataFrame:
    """Os dados da consulta; se ela falha (Trino fora, tabela ainda não criada), um aviso
    e uma tabela vazia."""
    carregador = carregar_trajetos if consulta == "trajetos_planejados" else carregar
    try:
        return carregador(consulta, *argumentos)
    except Exception as erro:  # qualquer falha vira aviso no painel
        st.warning(f"Não deu para consultar {consulta}: {erro}")
        return pd.DataFrame(columns=COLUNAS[consulta])


# ------------------------------------------------------------------ seções


def indicadores(onibus: pd.DataFrame, linhas: pd.DataFrame, qualidade: pd.DataFrame) -> None:
    parado = dados.pct_parado_geral(linhas)
    defasagem = None
    if not qualidade.empty:
        defasagem = qualidade["defasagem_mediana_s"].iloc[-1]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric(
        "Ônibus no mapa",
        f"{len(onibus):,}".replace(",", "."),
        help=f"Última posição de cada ônibus nos {dados.MINUTOS_AO_VIVO} minutos mais recentes.",
        border=True,
    )
    c2.metric(
        "Velocidade média",
        _numero(dados.velocidade_da_cidade(linhas), " km/h"),
        help="Quilômetros percorridos divididos pelas horas rodando, na janela escolhida.",
        border=True,
    )
    c3.metric(
        "Tempo parado",
        _numero(parado, "%"),
        help="Parte dos trechos abaixo de 5 km/h, na janela escolhida.",
        border=True,
    )
    c4.metric(
        "Atraso do GPS",
        _numero(defasagem, " s"),
        help="Mediana, na hora mais recente, entre o GPS registrar a posição e a captura.",
        border=True,
    )


def _dica_da_linha(df: pd.DataFrame, complemento: list[str]) -> list[str]:
    return [
        f"<b>{html.escape(str(letreiro))}</b> {html.escape(str(nome))}<br/>{extra}"
        for letreiro, nome, extra in zip(df["letreiro"], df["nome_linha"], complemento, strict=True)
    ]


def _camada_celulas(celulas: pd.DataFrame) -> pdk.Layer:
    celulas = dados.celulas_como_quadrados(celulas)
    # Mais transparente que o rastro: as células são o fundo, os ônibus a figura.
    celulas["cor"] = [cor_da_velocidade(v, 130) for v in celulas["velocidade_media_kmh"]]
    celulas["dica"] = [
        f"<b>{_numero(v, ' km/h')}</b> em média<br/>{p:.0f}% do tempo parado<br/>"
        f"{n} ônibus de {ln} linhas"
        for v, p, n, ln in zip(
            celulas["velocidade_media_kmh"],
            celulas["pct_parado"],
            celulas["veiculos"],
            celulas["linhas"],
            strict=True,
        )
    ]
    return pdk.Layer(
        "PolygonLayer",
        id="celulas",
        data=celulas[["poligono", "cor", "dica"]],
        get_polygon="poligono",
        get_fill_color="cor",
        get_line_color=BRANCO,
        line_width_min_pixels=1,
        stroked=True,
        pickable=True,
    )


def _camada_trajetos(trajetos: pd.DataFrame) -> pdk.Layer:
    trajetos = trajetos.copy()
    sentidos = trajetos["sentido"].map({1: "ida", 2: "volta"}).fillna("")
    trajetos["dica"] = _dica_da_linha(trajetos, [f"trajeto planejado ({s})" for s in sentidos])
    return pdk.Layer(
        "PathLayer",
        id="trajetos",
        data=trajetos[["caminho", "dica"]],
        get_path="caminho",
        get_color=[*rgb(CINZA_TRAJETO), 120],
        width_min_pixels=3,
        joint_rounded=True,
        cap_rounded=True,
        pickable=True,
    )


def _camada_rastros(rastros: pd.DataFrame) -> pdk.Layer:
    """Caminho dos últimos minutos como um cometa: forte junto ao ônibus e sumindo para
    trás (TripsLayer parada no fim da janela), na cor da velocidade do ônibus."""
    rastros = rastros.copy()
    rastros["cor"] = [cor_da_velocidade(v, 235) for v in rastros["velocidade_kmh"]]
    rastros["dica"] = _dica_da_linha(rastros, _texto_velocidade(rastros))
    janela_s = dados.MINUTOS_DE_RASTRO * 60
    return pdk.Layer(
        "TripsLayer",
        id="rastros",
        data=rastros[["caminho", "tempos", "cor", "dica"]],
        get_path="caminho",
        get_timestamps="tempos",
        get_color="cor",
        current_time=janela_s,
        trail_length=janela_s,
        fade_trail=True,
        width_min_pixels=5,
        joint_rounded=True,
        cap_rounded=True,
        pickable=True,
    )


def _texto_velocidade(df: pd.DataFrame) -> list[str]:
    return [
        f"ônibus {prefixo}: {_numero(v, ' km/h')} em média nos últimos "
        f"{dados.MINUTOS_DE_RASTRO} min"
        for prefixo, v in zip(df["prefixo"], df["velocidade_kmh"], strict=True)
    ]


def _camada_onibus(onibus: pd.DataFrame) -> pdk.Layer:
    onibus = onibus.copy()
    onibus["cor"] = [cor_da_velocidade(v, 255) for v in onibus["velocidade_kmh"]]
    onibus["dica"] = _dica_da_linha(
        onibus,
        [
            f"{texto}<br/>última posição às {horario}"
            for texto, horario in zip(_texto_velocidade(onibus), onibus["horario"], strict=True)
        ],
    )
    return pdk.Layer(
        "ScatterplotLayer",
        id="onibus",
        data=onibus[["longitude", "latitude", "cor", "dica"]],
        get_position=["longitude", "latitude"],
        get_fill_color="cor",
        get_line_color=BRANCO,
        stroked=True,
        line_width_min_pixels=2,
        get_radius=45,
        radius_min_pixels=5,
        radius_max_pixels=10,
        pickable=True,
    )


def _legenda(com_trajetos: bool, com_celulas: bool) -> None:
    quadrados = "&ensp;".join(
        f'<span style="display:inline-block;width:12px;height:12px;background:{cor};'
        f'border-radius:2px;vertical-align:middle"></span>&nbsp;{rotulo}'
        for _, cor, rotulo in FAIXAS_VELOCIDADE
    )
    cometa = (
        '<span style="display:inline-block;width:30px;height:5px;border-radius:3px;'
        f'vertical-align:middle;background:linear-gradient(90deg, transparent, {AZUL})">'
        f'</span><span style="display:inline-block;width:10px;height:10px;background:{AZUL};'
        'border:2px solid white;border-radius:50%;vertical-align:middle;margin-left:-4px">'
        f"</span>&nbsp;ônibus e o caminho dos últimos {dados.MINUTOS_DE_RASTRO} min"
    )
    itens = [cometa]
    if com_trajetos:
        itens.append(
            '<span style="display:inline-block;width:22px;height:4px;'
            f'background:{CINZA_TRAJETO};opacity:0.6;border-radius:2px;vertical-align:middle">'
            "</span>&nbsp;trajeto planejado (GTFS)"
        )
    onde = "do ônibus" + (" e da célula de ~1 km" if com_celulas else "")
    st.markdown(
        f'<div style="color:{TEXTO_SECUNDARIO};font-size:0.85rem;line-height:1.9">'
        f"{'&emsp;'.join(itens)}<br/>Velocidade média {onde} "
        f"(mais escuro = mais lento):&emsp;{quadrados}</div>",
        unsafe_allow_html=True,
    )


def _vista(onibus: pd.DataFrame, escolhidas: list[str]) -> tuple[float, float, float]:
    """Centro e zoom do mapa, estáveis entre as atualizações.

    O Streamlit reposiciona o mapa sempre que a vista inicial muda: se ela seguisse os
    ônibus, o mapa voltaria sozinho a cada 30 s. Sem filtro, fica no centro de SP; com
    filtro, centraliza uma vez nas linhas escolhidas e guarda até o filtro mudar.
    """
    if not escolhidas:
        return (*CENTRO_SP, 11)
    chave = tuple(sorted(escolhidas))
    guardada = st.session_state.get("vista_do_mapa")
    if guardada and guardada[0] == chave:
        return guardada[1]
    if onibus.empty:
        return (*CENTRO_SP, 11)  # sem ônibus ainda: tenta centralizar na próxima
    vista = (float(onibus["latitude"].median()), float(onibus["longitude"].median()), 12.5)
    st.session_state["vista_do_mapa"] = (chave, vista)
    return vista


def mapa(
    onibus: pd.DataFrame,
    rastros: pd.DataFrame,
    trajetos: pd.DataFrame,
    celulas: pd.DataFrame | None,
    escolhidas: list[str],
) -> None:
    """Camadas, de baixo para cima: células (opcional), trajeto planejado, caminho feito e
    posição atual (na cor da velocidade dos últimos minutos)."""
    camadas = []
    if celulas is not None and not celulas.empty:
        camadas.append(_camada_celulas(celulas))
    if not trajetos.empty:
        camadas.append(_camada_trajetos(trajetos))
    if not rastros.empty:
        camadas.append(_camada_rastros(rastros))
    if not onibus.empty:
        velocidade = rastros.set_index("prefixo")["velocidade_kmh"] if not rastros.empty else {}
        onibus = onibus.assign(velocidade_kmh=onibus["prefixo"].map(velocidade))
        camadas.append(_camada_onibus(onibus))
    lat, lon, zoom = _vista(onibus, escolhidas)
    st.pydeck_chart(
        pdk.Deck(
            layers=camadas,
            initial_view_state=pdk.ViewState(latitude=lat, longitude=lon, zoom=zoom),
            # Mapa base gratuito da Carto (OpenStreetMap), sem chave.
            map_style=pdk.map_styles.CARTO_LIGHT,
            tooltip={"html": "{dica}"},
        ),
        height=560,
    )
    _legenda(not trajetos.empty, celulas is not None)


def grafico_linhas_lentas(linhas: pd.DataFrame) -> None:
    st.subheader("Linhas mais lentas")
    st.caption(
        "Quilômetros percorridos divididos pelas horas rodando. "
        f"Só entram linhas com {dados.DESLOCAMENTOS_MINIMOS} trechos ou mais na janela, e "
        "ônibus parado na garagem ou no terminal (menos de 500 m andando na hora) não conta."
    )
    lentas = dados.mais_lentas(linhas)
    if lentas.empty:
        st.info(SEM_DADOS)
        return
    grafico = (
        alt.Chart(lentas)
        .mark_bar(color=AZUL, cornerRadiusEnd=4, size=14)
        .encode(
            x=alt.X("velocidade_media_kmh:Q", title="velocidade média (km/h)"),
            y=alt.Y(
                "linha:N", sort="x", title=None, axis=alt.Axis(labelLimit=280, labelOverlap=False)
            ),
            tooltip=[
                alt.Tooltip("linha:N", title="Linha"),
                alt.Tooltip("velocidade_media_kmh:Q", title="km/h", format=".1f"),
                alt.Tooltip("pct_parado:Q", title="% parado", format=".0f"),
                alt.Tooltip("veiculos:Q", title="Ônibus"),
                alt.Tooltip("km_percorridos:Q", title="km percorridos", format=".1f"),
            ],
        )
        .properties(height=max(120, 30 * len(lentas)))
    )
    st.altair_chart(grafico, width="stretch")
    with st.expander("Ver tabela"):
        st.dataframe(
            lentas[["linha", "velocidade_media_kmh", "pct_parado", "veiculos", "km_percorridos"]],
            hide_index=True,
        )


def grafico_intervalos(intervalos: pd.DataFrame) -> None:
    st.subheader("Intervalo entre ônibus")
    st.caption(
        "Linhas cujo intervalo observado mais passa do planejado pela SPTrans, com "
        f"{dados.INTERVALOS_MINIMOS} intervalos ou mais na janela. "
        "Comboio: menos de 1/4 do planejado; buraco: mais que o dobro."
    )
    irregulares = dados.mais_irregulares(intervalos)
    if irregulares.empty:
        st.info(SEM_DADOS + " O intervalo depende de ônibus passando pelo ponto de controle.")
        return
    longo = irregulares.melt(
        id_vars=["linha", "comboios", "buracos", "intervalos"],
        value_vars=["observado_min", "planejado_min"],
        var_name="serie",
        value_name="minutos",
    )
    longo["serie"] = longo["serie"].map(
        {"observado_min": "Observado", "planejado_min": "Planejado"}
    )
    ordem = irregulares.sort_values("razao", ascending=False)["linha"].tolist()
    base = alt.Chart(longo).encode(
        y=alt.Y(
            "linha:N", sort=ordem, title=None, axis=alt.Axis(labelLimit=280, labelOverlap=False)
        )
    )
    ligacao = base.mark_rule(color="#c4c4c4", strokeWidth=2).encode(
        x=alt.X("min(minutos):Q", title="minutos entre um ônibus e o seguinte"),
        x2="max(minutos):Q",
    )
    pontos = base.mark_circle(size=90, opacity=1, stroke="white", strokeWidth=2).encode(
        x="minutos:Q",
        color=alt.Color(
            "serie:N",
            scale=alt.Scale(domain=["Observado", "Planejado"], range=[AZUL, LARANJA]),
            legend=alt.Legend(title=None, orient="top"),
        ),
        tooltip=[
            alt.Tooltip("linha:N", title="Linha"),
            alt.Tooltip("serie:N", title="Intervalo"),
            alt.Tooltip("minutos:Q", title="Minutos", format=".1f"),
            alt.Tooltip("comboios:Q", title="Comboios"),
            alt.Tooltip("buracos:Q", title="Buracos"),
        ],
    )
    st.altair_chart(
        (ligacao + pontos).properties(height=max(120, 34 * len(irregulares))), width="stretch"
    )
    with st.expander("Ver tabela"):
        st.dataframe(
            irregulares[
                ["linha", "observado_min", "planejado_min", "comboios", "buracos", "intervalos"]
            ],
            hide_index=True,
        )


def grafico_espaco_tempo(escolhidas: list[str], horas: int, agora: datetime | None) -> None:
    st.subheader("Diagrama espaço-tempo")
    horas = min(horas, dados.HORAS_ESPACO_TEMPO)
    periodo = "na última hora" if horas == 1 else f"nas últimas {horas} horas"
    if len(escolhidas) != 1:
        st.caption(
            f"Escolha uma linha no filtro para ver por onde cada ônibus dela andou {periodo}."
        )
        return
    [letreiro] = escolhidas
    st.caption(
        f"Cada traço é um ônibus percorrendo o trajeto planejado {periodo}: quanto mais "
        "inclinado, mais "
        "rápido; trecho deitado é ônibus parado. Traços colados são ônibus em comboio, e um "
        "vão grande entre eles é buraco no serviço."
    )
    posicoes = dados.viagens(ao_vivo("espaco_tempo", agora, letreiro, horas))
    if posicoes.empty:
        st.info(
            f"Sem posições da {letreiro} sobre o trajeto planejado nesta janela "
            f"(até {dados.DISTANCIA_MAXIMA_DA_ROTA_M} m da rota)."
        )
        return
    colunas = st.columns(2)
    for coluna, (sentido, titulo) in zip(
        colunas, [(1, f"{letreiro} → ida"), (2, f"{letreiro} ← volta")], strict=True
    ):
        parte = posicoes[posicoes["sentido"] == sentido]
        with coluna:
            st.markdown(f"**{titulo}**")
            if parte.empty:
                st.caption("Nenhum ônibus neste sentido na janela.")
                continue
            grafico = (
                alt.Chart(parte)
                .mark_line(color=AZUL, strokeWidth=2, opacity=0.9)
                .encode(
                    x=alt.X("hora_local:T", title=None, axis=alt.Axis(format="%H:%M")),
                    y=alt.Y("km:Q", title="km desde o início do trajeto"),
                    detail="viagem:N",
                    tooltip=[
                        alt.Tooltip("prefixo:N", title="Ônibus"),
                        alt.Tooltip("hora_local:T", title="Hora", format="%H:%M:%S"),
                        alt.Tooltip("km:Q", title="km do trajeto", format=".1f"),
                    ],
                )
                .properties(height=280)
            )
            st.altair_chart(grafico, width="stretch")
    with st.expander("Ver tabela"):
        st.dataframe(posicoes[["prefixo", "sentido", "hora_local", "km"]], hide_index=True)


def grafico_qualidade(qualidade: pd.DataFrame) -> None:
    st.subheader("Saúde dos dados nas últimas 24 horas")
    if qualidade.empty:
        st.info(SEM_DADOS)
        return
    # Sem rejeição nenhuma, o eixo ainda vai até 1%: senão ele encolhe para um único "0".
    teto = max(1.0, float(qualidade["pct_rejeitadas"].max()))
    grafico = (
        alt.Chart(qualidade)
        .mark_line(color=AZUL, strokeWidth=2, point=alt.OverlayMarkDef(size=64, color=AZUL))
        .encode(
            # Um ponto por hora: pedindo uma marca por hora, o Vega escolhe o passo de 1 h (e
            # não de 30 min). A forma {"interval": "hour"} quebra o Vega do Streamlit.
            x=alt.X(
                "hora_local:T",
                title=None,
                axis=alt.Axis(format="%H:%M", tickCount=max(1, len(qualidade) - 1)),
            ),
            y=alt.Y(
                "pct_rejeitadas:Q",
                title="% de posições rejeitadas",
                axis=alt.Axis(format=".1f", tickMinStep=0.1),
                scale=alt.Scale(domain=[0, teto]),
            ),
            tooltip=[
                alt.Tooltip("hora_local:T", title="Hora", format="%d/%m %H:%M"),
                alt.Tooltip("pct_rejeitadas:Q", title="% rejeitadas", format=".2f"),
                alt.Tooltip("posicoes_validas:Q", title="Válidas", format=","),
                alt.Tooltip("posicoes_rejeitadas:Q", title="Rejeitadas", format=","),
                alt.Tooltip("pct_com_gtfs:Q", title="% com GTFS", format=".1f"),
                alt.Tooltip("defasagem_mediana_s:Q", title="Atraso do GPS (s)", format=".1f"),
            ],
        )
        .properties(height=220)
    )
    st.altair_chart(grafico, width="stretch")
    with st.expander("Ver tabela"):
        st.dataframe(qualidade, hide_index=True)


# ------------------------------------------------------------- perguntas

EXEMPLOS_DE_PERGUNTAS = [
    "Quais as 5 linhas mais lentas na última hora?",
    "Quais linhas tiveram mais comboios hoje?",
    "Em que hora do dia os ônibus andam mais devagar?",
]


def _texto(texto: str) -> str:
    """Texto do modelo no Markdown do Streamlit: "R$ 4" não pode virar fórmula."""
    return texto.replace("$", "\\$")


def responder_pergunta(pergunta: str) -> responder.Resposta | str:
    """A resposta, ou um aviso dizendo por que não deu para responder."""
    modelo = responder.cliente_padrao()
    try:
        return responder.perguntar(pergunta, modelo, responder.conexao_padrao())
    except ValueError as erro:
        return str(erro)
    except ModeloIndisponivel as erro:
        return (
            f"O modelo de linguagem não respondeu ({erro}). Ele roda no Ollama, que sobe "
            "com: docker compose --profile perguntas up -d"
        )
    except Exception as erro:  # Trino fora: vira aviso, como nas outras seções
        return f"Não deu para consultar a gold: {erro}"
    finally:
        modelo.fechar()


def perguntas() -> None:
    st.subheader("Pergunte aos dados")
    st.caption(
        "Um modelo de linguagem aberto, rodando nesta máquina (Ollama), escreve o SQL sobre a "
        "gold. O SQL passa por uma trava (só leitura, só as tabelas da gold) e roda no Trino "
        "com um usuário que só lê a gold. Em CPU, cada pergunta leva por volta de meio minuto. "
        "Confira a tabela e o SQL: o modelo é pequeno e às vezes erra."
    )
    with st.form("pergunta_form", border=False):
        texto_col, botao_col = st.columns([6, 1], vertical_alignment="bottom")
        digitada = texto_col.text_input(
            "Pergunta",
            placeholder=f"Ex.: {EXEMPLOS_DE_PERGUNTAS[0]}",
            max_chars=responder.TAMANHO_MAXIMO_DA_PERGUNTA,
            key="pergunta",
        )
        enviada = botao_col.form_submit_button("Perguntar", type="primary", width="stretch")
        exemplo = None
        for coluna, texto in zip(
            st.columns(len(EXEMPLOS_DE_PERGUNTAS)), EXEMPLOS_DE_PERGUNTAS, strict=True
        ):
            if coluna.form_submit_button(texto, type="tertiary"):
                exemplo = texto
    if enviada or exemplo:
        pergunta = exemplo or digitada
        with st.spinner("O modelo está escrevendo o SQL..."):
            st.session_state["resposta"] = responder_pergunta(pergunta)

    resultado = st.session_state.get("resposta")
    if resultado is None:
        return
    if isinstance(resultado, str):
        st.warning(resultado)
        return
    st.markdown(f"**{_texto(resultado.pergunta)}**")
    if resultado.erro:
        st.error(
            f"O modelo não chegou a um SQL que funcionasse em {resultado.tentativas} "
            f"tentativas. Último erro: {resultado.erro}"
        )
    elif resultado.dados is None:
        st.info(_texto(resultado.resposta or responder.SEM_RESPOSTA))
    else:
        if resultado.resposta:
            st.success(_texto(resultado.resposta))
        if resultado.cortada:
            st.caption(
                f"Mostrando as primeiras {len(resultado.dados)} linhas: a consulta tem mais."
            )
        st.dataframe(resultado.dados, hide_index=True)
    if resultado.sql:
        with st.expander("Como foi calculado"):
            st.write(_texto(resultado.explicacao))
            st.code(validacao.formatar(resultado.sql), language="sql")


# ------------------------------------------------------------------ página


@st.fragment(run_every=ATUALIZAR_A_CADA_S)
def painel() -> None:
    filtro_janela, filtro_linhas, filtro_camada = st.columns([1, 3, 1], vertical_alignment="bottom")
    rotulo = filtro_janela.segmented_control(
        "Últimas",
        list(dados.JANELAS),
        default="1 hora",
        required=True,
        key="janela",
        help="A gold é por hora cheia: a janela soma a hora em andamento às horas "
        'completas anteriores ("1 hora" = a hora atual e a anterior).',
    )
    horas = dados.JANELAS[rotulo]

    agora = momento_atual()
    onibus = ao_vivo("onibus_agora", agora)
    rastros = ao_vivo("rastros", agora)
    linhas = tentar("velocidade_por_linha", horas)
    intervalos = tentar("intervalos_por_linha", horas)
    qualidade = tentar("qualidade_por_hora")
    if dados.sao_simulados(onibus):
        st.info(AVISO_SIMULACAO, icon=":material/science:")

    # A escolha atual entra nas opções: uma linha que ficou uns minutos sem ônibus
    # transmitindo não pode sumir do filtro (o Streamlit apagaria a seleção).
    # "?" é o ônibus sem letreiro: aparece no mapa, mas não é uma linha para filtrar.
    opcoes = sorted(
        (
            set(onibus["letreiro"])
            | set(linhas["letreiro"])
            | set(st.session_state.get("linhas", []))
        )
        - {"?"}
    )
    escolhidas = filtro_linhas.multiselect(
        "Linhas", opcoes, placeholder="Todas as linhas", key="linhas"
    )
    com_celulas = filtro_camada.toggle(
        "Velocidade por região",
        key="celulas",
        help="Pinta o mapa em células de ~1 km pela velocidade média da janela escolhida "
        "(cidade inteira, sem o filtro de linhas).",
    )
    onibus = dados.filtrar_linhas(onibus, escolhidas)
    rastros = dados.com_velocidade(dados.filtrar_linhas(rastros, escolhidas))
    linhas = dados.filtrar_linhas(linhas, escolhidas)
    intervalos = dados.filtrar_linhas(intervalos, escolhidas)

    # Trajeto planejado das linhas no mapa, se forem poucas; senão, só das escolhidas.
    no_mapa = sorted(set(escolhidas) or set(onibus["letreiro"]) - {"?"})
    trajetos = (
        tentar("trajetos_planejados", tuple(no_mapa))
        if 0 < len(no_mapa) <= dados.LIMITE_DE_TRAJETOS
        else pd.DataFrame(columns=COLUNAS["trajetos_planejados"])
    )
    celulas = tentar("velocidade_por_celula", horas) if com_celulas else None

    indicadores(onibus, linhas, qualidade)
    legenda = []
    if not onibus.empty:
        # Pelo instante, não pelo texto "HH:mm:ss": logo depois da meia-noite, "23:59"
        # ganharia de "00:02".
        horario = onibus.loc[pd.to_datetime(onibus["posicao_em"], utc=True).idxmax(), "horario"]
        legenda.append(f"Posição mais recente às {horario} (horário de Brasília).")
    if len(no_mapa) > dados.LIMITE_DE_TRAJETOS:
        legenda.append(
            f"Escolha até {dados.LIMITE_DE_TRAJETOS} linhas no filtro para ver o trajeto "
            "planejado delas."
        )
    if legenda:
        st.caption(" ".join(legenda))
    mapa(onibus, rastros, trajetos, celulas, escolhidas)
    grafico_espaco_tempo(escolhidas, horas, agora)

    esquerda, direita = st.columns(2)
    with esquerda:
        grafico_linhas_lentas(linhas)
    with direita:
        grafico_intervalos(intervalos)
    grafico_qualidade(qualidade)


AVISO_SIMULACAO = (
    "**Dados simulados.** Sem token da API Olho Vivo, os ônibus são inventados: andam sobre "
    "as linhas e os trajetos reais do GTFS da SPTrans, no intervalo planejado, mas a hora de "
    "saída, a velocidade e a lentidão são sorteadas. O prefixo deles começa com S."
)


st.set_page_config(page_title="Ônibus de SP ao vivo", page_icon="🚌", layout="wide")
st.title("Ônibus de SP ao vivo")
st.caption(
    "Posições GPS da API Olho Vivo (SPTrans) processadas pelo lakehouse: o mapa lê a "
    f"camada silver e os indicadores, a gold. Atualiza sozinho a cada {ATUALIZAR_A_CADA_S} s."
)
painel()
st.divider()
# Fora do fragmento: a resposta não é refeita a cada atualização automática.
perguntas()
