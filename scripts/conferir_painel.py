"""Confere o painel contra o Trino de verdade (roda dentro do contêiner do painel).

Uso no CI: docker compose exec -T painel python - < scripts/conferir_painel.py

1. Cada consulta do painel roda no Trino e devolve linhas.
2. A página inteira roda (AppTest do Streamlit) sem erro nem aviso, com ônibus no mapa,
   o caminho de cada um, o trajeto planejado das linhas, as células de velocidade (com a
   camada ligada) e os gráficos. O de intervalo só aparece se alguma linha tiver
   intervalos suficientes; a gravação de exemplo tem poucos ônibus e às vezes não tem, e
   aí a página precisa mostrar o aviso no lugar dele.
3. Com uma linha escolhida, o diagrama espaço-tempo dela aparece com dados.
"""

import json
import sys
from pathlib import Path

from streamlit.testing.v1 import AppTest

from onibus.painel import dados

falhas = []

con = dados.conexao_padrao()
momento = dados.posicao_mais_recente(con)
print("posição mais recente:", momento)
if momento is None:
    sys.exit("FALHOU: silver.posicoes sem posições")
no_mapa = dados.onibus_agora(con, momento)
letreiros = tuple(no_mapa["letreiro"].unique()[:5])
# A linha com mais ônibus no mapa, para o diagrama espaço-tempo.
mais_onibus = no_mapa[no_mapa["letreiro"] != "?"]["letreiro"].value_counts().index[0]
consultas = {
    "onibus_agora": lambda: dados.onibus_agora(con, momento),
    "rastros": lambda: dados.rastros(con, momento),
    "trajetos_planejados": lambda: dados.trajetos_planejados(con, letreiros),
    "espaco_tempo": lambda: dados.espaco_tempo(con, momento, mais_onibus, 3),
    "velocidade_por_celula": lambda: dados.velocidade_por_celula(con, 24),
    "velocidade_por_linha": lambda: dados.velocidade_por_linha(con, 24),
    "intervalos_por_linha": lambda: dados.intervalos_por_linha(con, 24),
    "qualidade_por_hora": lambda: dados.qualidade_por_hora(con),
}
for nome, consulta in consultas.items():
    df = consulta()
    print(f"{nome}: {len(df)} linhas")
    print(df.head(3).to_string(index=False))
    if df.empty:
        falhas.append(f"{nome} sem linhas")

app = Path(dados.__file__).parent / "app.py"
at = AppTest.from_file(str(app), default_timeout=120).run()
at.button_group(key="janela").set_value("24 horas").run()
at.toggle(key="celulas").set_value(True).run()
for erro in at.exception:
    falhas.append(f"exceção na página: {erro.message}")
for aviso in at.warning:
    falhas.append(f"aviso na página: {aviso.value}")
metricas = {m.label: m.value for m in at.metric}
print("indicadores:", metricas)
if metricas.get("Ônibus no mapa", "0") == "0":
    falhas.append("nenhum ônibus no mapa")
if metricas.get("Velocidade média") in (None, "—"):
    falhas.append("sem velocidade média")
[mapa] = at.get("deck_gl_json_chart")
camadas = {c["id"]: len(c["data"]) for c in json.loads(mapa.proto.json)["layers"]}
print("camadas do mapa:", camadas)
if any(camadas.get(c, 0) == 0 for c in ("celulas", "trajetos", "rastros", "onibus")):
    falhas.append(f"mapa incompleto: {camadas}")
com_intervalos = not dados.mais_irregulares(dados.intervalos_por_linha(con, 24)).empty
esperados = 3 if com_intervalos else 2
graficos = len(at.get("vega_lite_chart"))
print(f"gráficos: {graficos} (com o de intervalo: {com_intervalos})")
if graficos != esperados:
    falhas.append(f"{graficos} gráficos em vez de {esperados}")
aviso_intervalo = any("ponto de controle" in i.value for i in at.info)
if aviso_intervalo == com_intervalos:
    falhas.append("aviso do intervalo não bate com os dados")

at.multiselect(key="linhas").set_value([mais_onibus]).run()
for erro in at.exception:
    falhas.append(f"exceção com a linha {mais_onibus}: {erro.message}")
avisos = [i.value for i in at.info if "Sem posições" in i.value] + [a.value for a in at.warning]
print(f"linha {mais_onibus}: {len(at.get('vega_lite_chart'))} gráficos, avisos: {avisos}")
if avisos:
    falhas.append(f"diagrama espaço-tempo da {mais_onibus} sem dados: {avisos}")

if falhas:
    print("FALHOU:", *falhas, sep="\n  ")
    sys.exit(1)
print("painel OK")
