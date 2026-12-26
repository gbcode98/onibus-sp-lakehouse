"""Da pergunta à resposta: o modelo escreve o SQL, a trava confere, o Trino executa.

1. O modelo recebe as tabelas da gold, as regras e alguns exemplos e devolve o SQL e uma
   frase dizendo o que ele calcula (ou SQL vazio, se a pergunta não tem como ser respondida).
2. O SQL passa pela trava (:mod:`onibus.perguntas.validacao`) e roda no Trino com o
   usuário ``perguntas``, que só lê a gold (no catálogo só de leitura), com tempo máximo de
   execução.
3. Se a trava recusa ou o Trino dá erro, o erro volta para o modelo corrigir.
4. Com o resultado, o modelo escreve a resposta em uma ou duas frases.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date, datetime
from typing import Protocol
from zoneinfo import ZoneInfo

import pandas as pd

from onibus.perguntas import catalogo
from onibus.perguntas.modelo import (
    MODELO_PADRAO,
    TIMEOUT_PADRAO_S,
    URL_PADRAO,
    ClienteOllama,
)
from onibus.perguntas.validacao import (
    CATALOGO_TRINO,
    LIMITE_DE_LINHAS,
    SqlRecusado,
    validar,
)

TAMANHO_MAXIMO_DA_PERGUNTA = 300
TENTATIVAS = 2
LINHAS_PARA_O_RESUMO = 20
USUARIO_TRINO = "perguntas"
# A gold é pequena (uma linha por linha de ônibus e hora): passar disso é consulta errada.
PROPRIEDADES_DA_SESSAO = {
    "query_max_execution_time": "30s",
    "query_max_scan_physical_bytes": "1GB",
}
SEM_RESPOSTA = "Não dá para responder essa pergunta com os dados da gold."
FUSO = ZoneInfo("America/Sao_Paulo")

FORMATO_SQL = {
    "type": "object",
    "properties": {"explicacao": {"type": "string"}, "sql": {"type": "string"}},
    "required": ["explicacao", "sql"],
}
FORMATO_RESUMO = {
    "type": "object",
    "properties": {"resposta": {"type": "string"}},
    "required": ["resposta"],
}

INSTRUCOES = """\
Você responde perguntas sobre os ônibus da cidade de São Paulo escrevendo UMA consulta SQL \
para o Trino.

Tabelas disponíveis (só estas):

{tabelas}

Regras:
1. Escreva só um SELECT e prefira uma consulta só, sem WITH, como nos exemplos. Escreva \
sempre gold. antes do nome da tabela.
2. As colunas data e hora já estão no horário de São Paulo.
3. Os dados podem estar atrasados ou ser de uma gravação: "agora", "hoje" e "na última \
hora" contam a partir do dado mais recente da tabela, nunca de current_timestamp ou \
current_date.
   - última hora: inicio_hora >= (SELECT max(inicio_hora) FROM gold.TABELA) - INTERVAL '1' HOUR
   - hoje: data = (SELECT max(data) FROM gold.TABELA)
   - sem período na pergunta: as últimas 24 horas, \
inicio_hora >= (SELECT max(inicio_hora) FROM gold.TABELA) - INTERVAL '24' HOUR
   - "em cada hora", "por hora", "que hora do dia": GROUP BY data, hora (uma linha por \
hora), nas últimas 24 horas. Para a cidade toda, só data e hora no GROUP BY (sem linha nem \
célula).
4. Cada linha das tabelas é uma hora. Para juntar várias horas, some as contagens \
(deslocamentos, intervalos, comboios, buracos, posicoes_validas, cada coluna de motivo de \
recusa...) e faça a média \
ponderada das médias: sum(velocidade_media_kmh * deslocamentos) / sum(deslocamentos).
5. Para uma linha de ônibus, filtre pelo letreiro (letreiro = '8000-10') ou, se a pergunta \
der o nome, por lower(nome_linha) LIKE '%parte do nome%'.
6. Para "as mais", "as piores", "top": ORDER BY e LIMIT. Nunca mais de 50 linhas.
7. Dê nomes claros, em português, às colunas calculadas. Arredonde médias e porcentagens \
com round(x, 1); contagens ficam inteiras.
8. Se a pergunta não puder ser respondida com essas tabelas (lotação, tarifa, onde está um \
ônibus agora, assuntos que não são ônibus), devolva sql vazio e explique em explicacao.

Responda só com o JSON: {{"explicacao": "uma frase dizendo o que a consulta calcula", \
"sql": "a consulta"}}"""

EXEMPLOS = [
    (
        "Quais as 5 linhas mais lentas na última hora?",
        {
            "explicacao": "Velocidade média de cada linha na última hora, das mais lentas "
            "para as mais rápidas, só com linhas com pelo menos 3 trechos medidos.",
            "sql": "SELECT letreiro, nome_linha, round(sum(velocidade_media_kmh * "
            "deslocamentos) / sum(deslocamentos), 1) AS velocidade_media_kmh "
            "FROM gold.velocidade_linha_hora WHERE inicio_hora >= (SELECT max(inicio_hora) "
            "FROM gold.velocidade_linha_hora) - INTERVAL '1' HOUR "
            "GROUP BY letreiro, nome_linha HAVING sum(deslocamentos) >= 3 "
            "ORDER BY velocidade_media_kmh LIMIT 5",
        },
    ),
    (
        "Quantos comboios a linha 8000-10 teve hoje?",
        {
            "explicacao": "Soma dos comboios da linha 8000-10, nos dois sentidos, no dia "
            "mais recente.",
            "sql": "SELECT sum(comboios) AS comboios, sum(intervalos) AS intervalos "
            "FROM gold.headway_linha_hora WHERE letreiro = '8000-10' "
            "AND data = (SELECT max(data) FROM gold.headway_linha_hora)",
        },
    ),
    (
        "Quantos ônibus estão rodando?",
        {
            "explicacao": "Ônibus diferentes na hora mais recente, somando as linhas (na "
            "grade, o mesmo ônibus aparece em várias células).",
            "sql": "SELECT sum(veiculos) AS onibus FROM gold.velocidade_linha_hora "
            "WHERE inicio_hora = (SELECT max(inicio_hora) FROM gold.velocidade_linha_hora)",
        },
    ),
    (
        "Quantas posições foram recusadas na última hora, por motivo?",
        {
            "explicacao": "Total de posições recusadas na última hora e quantas por cada motivo.",
            "sql": "SELECT sum(posicoes_rejeitadas) AS recusadas, sum(json_invalido) AS "
            "json_invalido, sum(sem_prefixo) AS sem_prefixo, sum(sem_horario_da_posicao) AS "
            "sem_horario_da_posicao, sum(coordenada_fora_da_regiao) AS "
            "coordenada_fora_da_regiao, sum(posicao_no_futuro) AS posicao_no_futuro, "
            "sum(posicao_desatualizada) AS posicao_desatualizada FROM gold.qualidade_hora "
            "WHERE inicio_hora >= (SELECT max(inicio_hora) FROM gold.qualidade_hora) - "
            "INTERVAL '1' HOUR",
        },
    ),
    (
        "Vai chover amanhã?",
        {"explicacao": "Os dados são só dos ônibus; não há previsão do tempo.", "sql": ""},
    ),
]

RESUMIR = """\
Você explica, em português, o resultado de uma consulta sobre os ônibus de São Paulo. \
Responda à pergunta em uma ou duas frases curtas, citando os números do resultado. Use \
só o que está no resultado; não invente nada e copie datas, horas e números exatamente como \
aparecem nele. Responda só com o JSON {"resposta": "..."}."""
SEM_DADOS = "Não há dados para isso no período."
# Só "corrija" não basta: o modelo pequeno devolvia o mesmo SQL quebrado.
CORRIGIR = (
    "Esse SQL não funcionou: {erro}.\nCorrija e devolva o JSON de novo. Confira se cada coluna "
    "usada existe na tabela de onde ela vem (no WITH ou na subconsulta, ela precisa estar no "
    "SELECT) e prefira uma consulta só, sem WITH, como nos exemplos."
)


class ConsultaInvalida(RuntimeError):
    """O Trino recusou ou não conseguiu executar o SQL (volta para o modelo corrigir)."""


class Conexao(Protocol):
    def consultar(self, sql: str) -> pd.DataFrame: ...


class Modelo(Protocol):
    def conversar(self, mensagens: list[dict[str, str]], formato: dict) -> dict: ...


@dataclass
class Resposta:
    pergunta: str
    explicacao: str
    sql: str | None = None
    dados: pd.DataFrame | None = None
    resposta: str | None = None
    tentativas: int = 1
    erro: str | None = None
    # O resultado tinha mais linhas que o limite e foi cortado nele.
    cortada: bool = False

    @property
    def respondida(self) -> bool:
        return self.dados is not None


class TrinoPerguntas:
    """Conexão do Trino com o usuário ``perguntas`` (só lê a gold) e limites de tempo."""

    def __init__(self, host: str, porta: int) -> None:
        from onibus.painel.dados import Trino

        self._trino = Trino(host, porta, USUARIO_TRINO, PROPRIEDADES_DA_SESSAO, CATALOGO_TRINO)

    def consultar(self, sql: str) -> pd.DataFrame:
        from trino.exceptions import TrinoQueryError

        try:
            return self._trino.consultar(sql)
        except TrinoQueryError as erro:
            raise ConsultaInvalida(erro.message or str(erro)) from erro


def mensagens_iniciais(pergunta: str) -> list[dict[str, str]]:
    mensagens = [{"role": "system", "content": INSTRUCOES.format(tabelas=catalogo.descrever())}]
    for exemplo, saida in EXEMPLOS:
        mensagens.append({"role": "user", "content": exemplo})
        mensagens.append({"role": "assistant", "content": json.dumps(saida, ensure_ascii=False)})
    mensagens.append({"role": "user", "content": pergunta})
    return mensagens


def perguntar(
    pergunta: str,
    modelo: Modelo,
    conexao: Conexao,
    tentativas: int = TENTATIVAS,
    resumir: bool = True,
) -> Resposta:
    pergunta = " ".join(pergunta.split())
    if not pergunta:
        raise ValueError("Escreva uma pergunta.")
    if len(pergunta) > TAMANHO_MAXIMO_DA_PERGUNTA:
        raise ValueError(f"Pergunta longa demais (máximo de {TAMANHO_MAXIMO_DA_PERGUNTA} letras).")

    mensagens = mensagens_iniciais(pergunta)
    explicacao, sql_do_modelo, erro = "", "", None
    for tentativa in range(1, tentativas + 1):
        saida = modelo.conversar(mensagens, FORMATO_SQL)
        explicacao = str(saida.get("explicacao") or "").strip()
        sql_do_modelo = str(saida.get("sql") or "").strip()
        if not sql_do_modelo:
            return Resposta(
                pergunta, explicacao, resposta=explicacao or SEM_RESPOSTA, tentativas=tentativa
            )
        try:
            # Uma linha além do limite: se ela vier, o resultado foi cortado, e a tela e a
            # frase precisam dizer isso (senão, "200 linhas" parece o total).
            sql = validar(sql_do_modelo, limite=LIMITE_DE_LINHAS + 1)
            dados = conexao.consultar(sql)
        except SqlRecusado as recusa:
            erro = f"a trava recusou o SQL: {recusa}"
        except ConsultaInvalida as falha:
            erro = f"o Trino deu erro: {_resumir_erro(str(falha))}"
        else:
            cortada = len(dados) > LIMITE_DE_LINHAS
            dados = _arrumar(dados.head(LIMITE_DE_LINHAS))
            resposta = _resumir(modelo, pergunta, explicacao, dados, cortada) if resumir else None
            return Resposta(pergunta, explicacao, sql, dados, resposta, tentativa, cortada=cortada)
        mensagens += [
            {"role": "assistant", "content": json.dumps(saida, ensure_ascii=False)},
            {
                "role": "user",
                "content": CORRIGIR.format(erro=erro),
            },
        ]
    return Resposta(pergunta, explicacao, sql_do_modelo, tentativas=tentativas, erro=erro)


def _arrumar(dados: pd.DataFrame) -> pd.DataFrame:
    """Nomes de coluna únicos e horários no fuso de São Paulo.

    O Trino aceita duas colunas com o mesmo nome (``SELECT v.letreiro, h.letreiro``), mas o
    pandas e a tabela do Streamlit não. E ``inicio_hora`` vem em UTC: mostrada ao lado da
    ``hora`` local, a frase poderia trazer 18:00 como horário de São Paulo.
    """
    dados = dados.copy()
    vistos: dict[str, int] = {}
    nomes = []
    for nome in map(str, dados.columns):
        vistos[nome] = vistos.get(nome, 0) + 1
        nomes.append(nome if vistos[nome] == 1 else f"{nome}_{vistos[nome]}")
    dados.columns = nomes
    for nome in nomes:
        valores = dados[nome]
        if isinstance(valores.dtype, pd.DatetimeTZDtype):
            dados[nome] = valores.dt.tz_convert(FUSO)
        elif valores.dtype == object:
            dados[nome] = valores.map(
                lambda v: v.astimezone(FUSO) if isinstance(v, datetime) and v.tzinfo else v
            )
    return dados


def _resumir(
    modelo: Modelo, pergunta: str, explicacao: str, dados: pd.DataFrame, cortada: bool = False
) -> str | None:
    """A resposta em uma ou duas frases; se o modelo falhar aqui, fica só a tabela."""
    if dados.empty:
        # Sem linhas não há o que resumir (e o modelo não precisa adivinhar).
        return SEM_DADOS
    mostrar = _datas_e_horas_por_extenso(dados.head(LINHAS_PARA_O_RESUMO))
    if len(dados) == 1:
        # Uma linha com muitas colunas: em CSV, o modelo pequeno troca os números de lugar.
        tabela = "".join(f"{coluna}: {valor}\n" for coluna, valor in mostrar.iloc[0].items())
    else:
        tabela = mostrar.to_csv(index=False, lineterminator="\n")
    if len(dados) > LINHAS_PARA_O_RESUMO:
        tabela += f"(mais {len(dados) - LINHAS_PARA_O_RESUMO} linhas não mostradas)\n"
    mensagens = [
        {"role": "system", "content": RESUMIR},
        {
            "role": "user",
            "content": f"Pergunta: {pergunta}\nO que a consulta calcula: {explicacao}\n"
            f"Resultado ({_quantas_linhas(len(dados), cortada)}):\n{tabela}",
        },
    ]
    try:
        texto = str(modelo.conversar(mensagens, FORMATO_RESUMO).get("resposta") or "").strip()
    except Exception:  # o resultado já está na mão: a frase é um extra
        return None
    return texto or None


def _quantas_linhas(linhas: int, cortada: bool) -> str:
    if cortada:
        return f"as primeiras {linhas} linhas; a consulta tem mais, não é o total"
    return f"{linhas} linhas"


def _datas_e_horas_por_extenso(dados: pd.DataFrame) -> pd.DataFrame:
    """Datas em dd/mm/aaaa e a coluna hora como "15h" (com "2026-12-21" e "hora: 15" lado a
    lado, o modelo pequeno escreveu "15 de dezembro")."""
    dados = dados.copy()
    for coluna in dados.columns:
        valores = dados[coluna]
        if pd.api.types.is_datetime64_any_dtype(valores):
            valores = valores.dt.to_pydatetime()
            valores = pd.Series(valores, index=dados.index, dtype=object)
        if coluna == "hora" and pd.api.types.is_integer_dtype(valores):
            dados[coluna] = valores.map(lambda h: f"{h}h")
        elif len(valores) and valores.map(lambda v: isinstance(v, date)).all():
            dados[coluna] = valores.map(_data_por_extenso)
    return dados


def _data_por_extenso(valor: date) -> str:
    if isinstance(valor, datetime) and (valor.hour, valor.minute) != (0, 0):
        return valor.strftime("%d/%m/%Y %H:%M")
    return valor.strftime("%d/%m/%Y")


def _resumir_erro(texto: str) -> str:
    return texto.strip().splitlines()[0][:300] if texto.strip() else "erro sem mensagem"


def cliente_padrao() -> ClienteOllama:
    return ClienteOllama(
        os.environ.get("OLLAMA_URL", URL_PADRAO),
        os.environ.get("PERGUNTAS_MODELO", MODELO_PADRAO),
        float(os.environ.get("PERGUNTAS_TIMEOUT_S", TIMEOUT_PADRAO_S)),
    )


def conexao_padrao() -> TrinoPerguntas:
    return TrinoPerguntas(
        os.environ.get("TRINO_HOST", "localhost"), int(os.environ.get("TRINO_PORT", "8088"))
    )
