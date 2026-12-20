"""Confere o painel contra o Trino de verdade (roda dentro do contêiner do painel).

Uso no CI: docker compose exec -T painel python - < scripts/conferir_painel.py

1. Cada consulta do painel roda no Trino e devolve linhas.
2. A página inteira roda (AppTest do Streamlit) sem erro nem aviso, com ônibus no mapa,
   as células de velocidade e os três gráficos.
"""

import json
import sys
from pathlib import Path

from streamlit.testing.v1 import AppTest

from onibus.painel import dados

falhas = []

con = dados.conexao_padrao()
consultas = {
    "onibus_agora": lambda: dados.onibus_agora(con),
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
camadas = {c["@@type"]: len(c["data"]) for c in json.loads(mapa.proto.json)["layers"]}
print("camadas do mapa:", camadas)
if camadas.get("ScatterplotLayer", 0) == 0 or camadas.get("PolygonLayer", 0) == 0:
    falhas.append(f"mapa incompleto: {camadas}")
graficos = len(at.get("vega_lite_chart"))
print("gráficos:", graficos)
if graficos != 3:
    falhas.append(f"{graficos} gráficos em vez de 3")

if falhas:
    print("FALHOU:", *falhas, sep="\n  ")
    sys.exit(1)
print("painel OK")
