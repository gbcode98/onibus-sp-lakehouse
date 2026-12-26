"""Perguntas em linguagem natural: trava do SQL, cliente do Ollama e o fluxo completo."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import httpx
import pandas as pd
import pytest

from onibus import cli
from onibus.perguntas import catalogo, responder
from onibus.perguntas.modelo import ClienteOllama, ModeloIndisponivel
from onibus.perguntas.responder import ConsultaInvalida, Resposta, perguntar
from onibus.perguntas.validacao import LIMITE_DE_LINHAS, SqlRecusado, formatar, validar

# ------------------------------------------------------------------ trava do SQL


def test_formatar_quebra_o_sql_em_linhas_e_tolera_texto_invalido():
    assert formatar("SELECT letreiro, count(*) AS n FROM gold.x GROUP BY letreiro LIMIT 5") == (
        "SELECT\n  letreiro,\n  COUNT(*) AS n\nFROM gold.x\nGROUP BY\n  letreiro\nLIMIT 5"
    )
    assert formatar("isto não é sql (") == "isto não é sql ("


def test_select_na_gold_passa_com_limite():
    assert validar("SELECT letreiro FROM gold.velocidade_linha_hora") == (
        f"SELECT letreiro FROM gold.velocidade_linha_hora LIMIT {LIMITE_DE_LINHAS}"
    )


def test_tabela_sem_esquema_ganha_gold():
    assert validar("select * from qualidade_hora;") == (
        f"SELECT * FROM gold.qualidade_hora LIMIT {LIMITE_DE_LINHAS}"
    )


def test_catalogo_e_maiusculas_sao_aceitos():
    sql = validar('SELECT 1 FROM LEITURA."GOLD".Headway_Linha_Hora')
    assert "LIMIT" in sql


def test_outro_catalogo_e_recusado():
    # O usuário "perguntas" só enxerga o catálogo leitura (só de leitura).
    with pytest.raises(SqlRecusado, match="tabela não permitida"):
        validar("SELECT 1 FROM lakehouse.gold.qualidade_hora")


@pytest.mark.parametrize(
    ("limite", "esperado"),
    [("LIMIT 5", "LIMIT 5"), ("LIMIT 100000", f"LIMIT {LIMITE_DE_LINHAS}")],
)
def test_limite_do_modelo_vale_ate_o_maximo(limite, esperado):
    assert validar(f"SELECT 1 FROM gold.qualidade_hora {limite}").endswith(esperado)


def test_fetch_first_vira_limit():
    sql = validar("SELECT 1 FROM gold.qualidade_hora FETCH FIRST 3 ROWS ONLY")
    assert sql.endswith("LIMIT 3")


def test_with_e_union_passam():
    sql = validar(
        "WITH lentas AS (SELECT letreiro FROM gold.velocidade_linha_hora) "
        "SELECT letreiro FROM lentas UNION ALL SELECT letreiro FROM gold.headway_linha_hora"
    )
    assert sql.startswith("WITH lentas AS")
    assert sql.endswith(f"LIMIT {LIMITE_DE_LINHAS}")


def test_comentarios_nao_vao_para_o_trino():
    sql = validar("SELECT 1 FROM gold.qualidade_hora -- ; DROP TABLE gold.qualidade_hora")
    assert "DROP" not in sql
    assert "--" not in sql and "/*" not in sql


def test_sql_validado_passa_de_novo_igual():
    sql = validar("select letreiro, count(*) n from velocidade_linha_hora group by 1 limit 7")
    assert validar(sql) == sql


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE gold.qualidade_hora",
        "DELETE FROM gold.qualidade_hora",
        "INSERT INTO gold.qualidade_hora SELECT * FROM gold.qualidade_hora",
        "UPDATE gold.qualidade_hora SET hora = 1",
        "MERGE INTO gold.qualidade_hora a USING gold.qualidade_hora b ON a.hora = b.hora "
        "WHEN MATCHED THEN DELETE",
        "CREATE TABLE gold.x AS SELECT 1",
        "ALTER TABLE gold.qualidade_hora EXECUTE optimize",
        "CALL lakehouse.system.rollback_to_snapshot('gold', 'qualidade_hora', 1)",
        "SET SESSION query_max_execution_time = '1d'",
        "SHOW TABLES FROM gold",
        "EXPLAIN ANALYZE SELECT 1",
        "SELECT 1; DROP TABLE gold.qualidade_hora",
        "SELECT 1 FROM gold.qualidade_hora; SELECT 2",
    ],
)
def test_so_uma_consulta_de_leitura(sql):
    with pytest.raises(SqlRecusado):
        validar(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM silver.posicoes",
        "SELECT * FROM staging.stg_posicoes",
        "SELECT * FROM bronze.posicoes",
        "SELECT * FROM posicoes",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM system.runtime.queries",
        "SELECT * FROM outro.gold.qualidade_hora",
        'SELECT * FROM gold."qualidade_hora$snapshots"',
        "SELECT * FROM gold.qualidade_hora q JOIN silver.linhas l ON true",
        "WITH g AS (SELECT * FROM silver.posicoes) SELECT * FROM g",
        "SELECT (SELECT max(posicao_em) FROM silver.posicoes) FROM gold.qualidade_hora",
        "SELECT * FROM TABLE(system.query(query => 'DROP TABLE gold.qualidade_hora'))",
        "SELECT lakehouse.system.bucket(1, 2) FROM gold.qualidade_hora",
    ],
)
def test_so_as_tabelas_da_gold(sql):
    with pytest.raises(SqlRecusado):
        validar(sql)


@pytest.mark.parametrize("sql", ["", "   ;  ", "SELECT FROM WHERE", "isso não é SQL"])
def test_vazio_ou_invalido(sql):
    with pytest.raises(SqlRecusado):
        validar(sql)


def test_recusa_diz_quais_tabelas_pode_usar():
    with pytest.raises(SqlRecusado, match="gold.velocidade_linha_hora"):
        validar("SELECT * FROM silver.posicoes")


# -------------------------------------------------------------- cliente Ollama


def _ollama(responder_com):
    pedidos = []

    def tratar(pedido: httpx.Request) -> httpx.Response:
        pedidos.append(json.loads(pedido.content))
        return responder_com(pedido)

    transporte = httpx.MockTransport(tratar)
    cliente = ClienteOllama("http://ollama:11434", "modelo:1b", transporte=transporte)
    return cliente, pedidos


def test_cliente_pede_json_no_formato_e_deterministico():
    conteudo = json.dumps({"sql": "SELECT 1"})
    cliente, pedidos = _ollama(
        lambda p: httpx.Response(200, json={"message": {"role": "assistant", "content": conteudo}})
    )
    formato = {"type": "object"}
    assert cliente.conversar([{"role": "user", "content": "oi"}], formato) == {"sql": "SELECT 1"}
    [pedido] = pedidos
    assert pedido["model"] == "modelo:1b"
    assert pedido["format"] == formato
    assert pedido["stream"] is False
    assert pedido["think"] is False
    assert pedido["options"]["temperature"] == 0
    assert "seed" in pedido["options"]


def test_cliente_sem_o_modelo_diz_como_baixar():
    cliente, _ = _ollama(lambda p: httpx.Response(404, json={"error": "model not found"}))
    with pytest.raises(ModeloIndisponivel, match="ollama pull modelo:1b"):
        cliente.conversar([], {})


def test_cliente_com_ollama_fora():
    def recusar(pedido):
        raise httpx.ConnectError("conexão recusada", request=pedido)

    cliente, _ = _ollama(recusar)
    with pytest.raises(ModeloIndisponivel, match="não respondeu"):
        cliente.conversar([], {})


@pytest.mark.parametrize(
    "resposta",
    [
        httpx.Response(200, json={"message": {"content": "não é json"}}),
        httpx.Response(200, json={"message": {"content": "[1, 2]"}}),
        httpx.Response(200, json={"outra": "coisa"}),
        httpx.Response(500, text="erro interno"),
    ],
)
def test_cliente_com_resposta_fora_do_formato(resposta):
    cliente, _ = _ollama(lambda p: resposta)
    with pytest.raises(ModeloIndisponivel):
        cliente.conversar([], {})


# ------------------------------------------------------------------ fluxo


class ModeloFalso:
    """Devolve as saídas na ordem e guarda as conversas recebidas."""

    def __init__(self, *saidas: dict | Exception) -> None:
        self.saidas = list(saidas)
        self.conversas: list[list[dict]] = []

    def conversar(self, mensagens, formato):
        self.conversas.append([dict(m) for m in mensagens])
        saida = self.saidas.pop(0)
        if isinstance(saida, Exception):
            raise saida
        return saida


class ConexaoFalsa:
    def __init__(self, *resultados: pd.DataFrame | Exception) -> None:
        self.resultados = list(resultados)
        self.consultas: list[str] = []

    def consultar(self, sql):
        self.consultas.append(sql)
        resultado = self.resultados.pop(0)
        if isinstance(resultado, Exception):
            raise resultado
        return resultado


LENTAS = pd.DataFrame({"letreiro": ["8000-10", "917H-10"], "velocidade_media_kmh": [9.5, 11.2]})
SQL_LENTAS = "SELECT letreiro, velocidade_media_kmh FROM velocidade_linha_hora ORDER BY 2 LIMIT 2"


def test_pergunta_vira_sql_conferido_resultado_e_resposta():
    modelo = ModeloFalso(
        {"explicacao": "As linhas mais lentas.", "sql": SQL_LENTAS},
        {"resposta": "A mais lenta é a 8000-10, com 9,5 km/h."},
    )
    conexao = ConexaoFalsa(LENTAS)

    r = perguntar("  Quais   as linhas mais lentas? ", modelo, conexao)

    assert r.respondida and r.erro is None and r.tentativas == 1
    assert r.pergunta == "Quais as linhas mais lentas?"
    assert r.sql == conexao.consultas[0]
    assert r.sql == (
        "SELECT letreiro, velocidade_media_kmh FROM gold.velocidade_linha_hora ORDER BY 2 LIMIT 2"
    )
    assert r.dados.equals(LENTAS)
    assert r.resposta == "A mais lenta é a 8000-10, com 9,5 km/h."
    # A pergunta vai por último, depois das instruções e dos exemplos.
    assert modelo.conversas[0][-1] == {"role": "user", "content": "Quais as linhas mais lentas?"}
    # O resumo recebe a pergunta, o que a consulta calcula e o resultado.
    resumo = modelo.conversas[1][-1]["content"]
    assert "Quais as linhas mais lentas?" in resumo
    assert "As linhas mais lentas." in resumo
    assert "8000-10,9.5" in resumo


def test_sem_sql_quando_os_dados_nao_respondem():
    modelo = ModeloFalso({"explicacao": "Não há dados de lotação.", "sql": ""})
    conexao = ConexaoFalsa()

    r = perguntar("Qual a lotação do 8000-10?", modelo, conexao)

    assert not r.respondida and r.erro is None
    assert r.resposta == "Não há dados de lotação."
    assert conexao.consultas == []


def test_sql_recusado_volta_para_o_modelo_corrigir():
    modelo = ModeloFalso(
        {"explicacao": "x", "sql": "SELECT * FROM silver.posicoes"},
        {"explicacao": "y", "sql": SQL_LENTAS},
        {"resposta": "ok"},
    )
    conexao = ConexaoFalsa(LENTAS)

    r = perguntar("Quais as linhas mais lentas?", modelo, conexao)

    assert r.respondida and r.tentativas == 2
    # O SQL recusado nunca chegou ao Trino.
    assert len(conexao.consultas) == 1 and "silver" not in conexao.consultas[0]
    segunda = modelo.conversas[1]
    assert json.loads(segunda[-2]["content"])["sql"] == "SELECT * FROM silver.posicoes"
    assert "a trava recusou o SQL: tabela não permitida: silver.posicoes" in segunda[-1]["content"]


def test_erro_do_trino_volta_para_o_modelo_e_desiste_depois_das_tentativas():
    modelo = ModeloFalso(
        {"explicacao": "x", "sql": "SELECT coluna_que_nao_existe FROM gold.qualidade_hora"},
        {"explicacao": "y", "sql": "SELECT outra_que_nao_existe FROM gold.qualidade_hora"},
    )
    conexao = ConexaoFalsa(
        ConsultaInvalida("line 1:8: Column 'coluna_que_nao_existe' cannot be resolved\ndetalhes"),
        ConsultaInvalida("line 1:8: Column 'outra_que_nao_existe' cannot be resolved"),
    )

    r = perguntar("Quantas posições?", modelo, conexao)

    assert not r.respondida
    assert r.tentativas == 2
    assert r.sql == "SELECT outra_que_nao_existe FROM gold.qualidade_hora"
    assert r.erro == "o Trino deu erro: line 1:8: Column 'outra_que_nao_existe' cannot be resolved"
    correcao = modelo.conversas[1][-1]["content"]
    assert "'coluna_que_nao_existe' cannot be resolved" in correcao
    assert "detalhes" not in correcao
    # Só "corrija" não basta: o modelo pequeno repetia o mesmo SQL.
    assert "Confira se cada coluna usada existe" in correcao and "sem WITH" in correcao


def test_trino_fora_do_ar_nao_vira_tentativa():
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS})
    with pytest.raises(ConnectionError):
        perguntar("Quais as linhas mais lentas?", modelo, ConexaoFalsa(ConnectionError("fora")))


def test_falha_no_resumo_mantem_a_tabela():
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, ModeloIndisponivel("caiu no meio"))
    r = perguntar("Quais as linhas mais lentas?", modelo, ConexaoFalsa(LENTAS))
    assert r.respondida and r.resposta is None


def test_resultado_vazio_responde_sem_chamar_o_modelo_de_novo():
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS})
    r = perguntar("Quais as linhas mais lentas?", modelo, ConexaoFalsa(LENTAS.iloc[0:0]))
    assert r.respondida and r.dados.empty
    assert r.resposta == "Não há dados para isso no período."
    assert len(modelo.conversas) == 1


def test_resultado_de_uma_linha_vai_para_o_resumo_coluna_a_coluna():
    total = pd.DataFrame({"recusadas": [40], "coordenada_fora_da_regiao": [32]})
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
    perguntar("Quantas recusadas?", modelo, ConexaoFalsa(total))
    assert "recusadas: 40\ncoordenada_fora_da_regiao: 32\n" in modelo.conversas[1][-1]["content"]


def test_resumo_recebe_datas_e_horas_por_extenso():
    # Com "data: 2026-12-21" e "hora: 15", o modelo escreveu "15 de dezembro" no CI.
    dados = pd.DataFrame(
        {
            "data": [date(2026, 12, 21)],
            "hora": [15],
            "inicio_hora": [datetime(2026, 12, 21, 15, 0)],
            "pct_rejeitadas": [1.67],
        }
    )
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
    r = perguntar("Porcentagem recusada por hora?", modelo, ConexaoFalsa(dados))
    conteudo = modelo.conversas[1][-1]["content"]
    assert "data: 21/12/2026\nhora: 15h\ninicio_hora: 21/12/2026 15:00\n" in conteudo
    assert "pct_rejeitadas: 1.67" in conteudo
    # A tabela mostrada fica como veio do Trino.
    assert r.dados.loc[0, "hora"] == 15


def test_resumo_com_datas_do_pandas_em_varias_linhas():
    dados = pd.DataFrame(
        {"data": pd.to_datetime(["2026-12-20", "2026-12-21"]), "hora": [23, 0], "n": [1, 2]}
    )
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
    perguntar("Por hora?", modelo, ConexaoFalsa(dados))
    assert "20/12/2026,23h,1\n21/12/2026,0h,2\n" in modelo.conversas[1][-1]["content"]


def test_resumo_mostra_so_as_primeiras_linhas():
    muitas = pd.DataFrame({"hora": range(50)})
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
    perguntar("Por hora?", modelo, ConexaoFalsa(muitas))
    conteudo = modelo.conversas[1][-1]["content"]
    assert "Resultado (50 linhas)" in conteudo
    assert "mais 30 linhas não mostradas" in conteudo


def test_colunas_de_mesmo_nome_viram_nomes_unicos():
    # SELECT v.letreiro, h.letreiro: o Trino aceita, o pandas e a tabela do Streamlit não.
    dados = pd.DataFrame([["8000-10", "8000-10", 3]], columns=["letreiro", "letreiro", "n"])
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
    r = perguntar("Linhas lentas com comboio?", modelo, ConexaoFalsa(dados))
    assert list(r.dados.columns) == ["letreiro", "letreiro_2", "n"]
    assert r.resposta == "ok"
    assert "letreiro,letreiro_2,n" not in modelo.conversas[1][-1]["content"]  # uma linha só
    assert "letreiro_2: 8000-10" in modelo.conversas[1][-1]["content"]


def test_resultado_cortado_no_limite_e_avisado():
    sql = "SELECT letreiro FROM velocidade_linha_hora"
    muitas = pd.DataFrame({"letreiro": [f"L{i}" for i in range(LIMITE_DE_LINHAS + 1)]})
    modelo = ModeloFalso({"explicacao": "x", "sql": sql}, {"resposta": "ok"})
    conexao = ConexaoFalsa(muitas)
    r = perguntar("Velocidade de cada linha?", modelo, conexao)
    # Pede uma linha a mais para saber se há mais; mostra só o limite.
    assert conexao.consultas[0].endswith(f"LIMIT {LIMITE_DE_LINHAS + 1}")
    assert r.cortada and len(r.dados) == LIMITE_DE_LINHAS
    assert "não é o total" in modelo.conversas[1][-1]["content"]

    exatas = pd.DataFrame({"letreiro": [f"L{i}" for i in range(LIMITE_DE_LINHAS)]})
    modelo = ModeloFalso({"explicacao": "x", "sql": sql}, {"resposta": "ok"})
    r = perguntar("Velocidade de cada linha?", modelo, ConexaoFalsa(exatas))
    assert not r.cortada and len(r.dados) == LIMITE_DE_LINHAS
    assert f"Resultado ({LIMITE_DE_LINHAS} linhas)" in modelo.conversas[1][-1]["content"]


def test_horario_com_fuso_vira_horario_de_sao_paulo():
    # inicio_hora vem do Trino em UTC: 18:00 UTC são 15:00 em São Paulo, a "hora" ao lado.
    utc = datetime(2026, 12, 21, 18, 0, tzinfo=UTC)
    for coluna in (pd.Series([utc]), pd.Series([utc], dtype=object)):
        dados = pd.DataFrame({"hora": [15], "inicio_hora": coluna})
        modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS}, {"resposta": "ok"})
        r = perguntar("Hora mais lenta?", modelo, ConexaoFalsa(dados))
        assert "inicio_hora: 21/12/2026 15:00" in modelo.conversas[1][-1]["content"]
        assert r.dados.loc[0, "inicio_hora"].hour == 15


def test_sem_resumo_quando_pedido():
    modelo = ModeloFalso({"explicacao": "x", "sql": SQL_LENTAS})
    r = perguntar("Quais as linhas mais lentas?", modelo, ConexaoFalsa(LENTAS), resumir=False)
    assert r.respondida and r.resposta is None and len(modelo.conversas) == 1


@pytest.mark.parametrize("pergunta", ["", "   ", "x" * (responder.TAMANHO_MAXIMO_DA_PERGUNTA + 1)])
def test_pergunta_vazia_ou_longa_demais(pergunta):
    modelo = ModeloFalso()
    with pytest.raises(ValueError):
        perguntar(pergunta, modelo, ConexaoFalsa())
    assert modelo.conversas == []


def test_prompt_tem_todas_as_tabelas_e_colunas():
    instrucoes = responder.mensagens_iniciais("?")[0]["content"]
    for tabela in catalogo.TABELAS.values():
        assert f"gold.{tabela.nome}:" in instrucoes
        for coluna in tabela.colunas:
            assert f"- {coluna.nome} (" in instrucoes


def test_exemplos_do_prompt_passam_na_trava():
    for _, saida in responder.EXEMPLOS:
        if saida["sql"]:
            validar(saida["sql"])


def test_conexao_das_perguntas_usa_o_usuario_so_leitura(monkeypatch):
    import trino
    from trino.exceptions import TrinoUserError

    recebidos = {}

    class Cursor:
        description = [("n",)]

        def execute(self, sql):
            if "quebrada" in sql:
                raise TrinoUserError(
                    {"message": "Access Denied: Cannot select from table silver.posicoes"},
                    query_id="q1",
                )

        def fetchall(self):
            return [(1,)]

    class Conexao:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    def conectar(**kwargs):
        recebidos.update(kwargs)
        return Conexao()

    monkeypatch.setattr(trino.dbapi, "connect", conectar)
    conexao = responder.TrinoPerguntas("trino", 8080)
    assert conexao.consultar("SELECT 1").to_dict("records") == [{"n": 1}]
    assert recebidos["user"] == "perguntas"
    assert recebidos["catalog"] == "leitura"
    assert recebidos["session_properties"]["query_max_execution_time"] == "30s"
    with pytest.raises(ConsultaInvalida, match="Access Denied"):
        conexao.consultar("quebrada")


def test_configuracao_pelo_ambiente(monkeypatch):
    monkeypatch.setenv("OLLAMA_URL", "http://ollama:11434")
    monkeypatch.setenv("PERGUNTAS_MODELO", "outro:7b")
    monkeypatch.setenv("TRINO_HOST", "trino")
    monkeypatch.setenv("TRINO_PORT", "8080")
    cliente = responder.cliente_padrao()
    assert cliente.modelo == "outro:7b"
    assert str(cliente._http.base_url) == "http://ollama:11434"
    conexao = responder.conexao_padrao()
    assert (conexao._trino.host, conexao._trino.porta) == ("trino", 8080)


# ------------------------------------------------------------------ linha de comando


@pytest.fixture
def cli_falsa(monkeypatch):
    estado = {}

    class Cliente:
        def fechar(self):
            estado["fechado"] = True

    monkeypatch.setattr(responder, "cliente_padrao", Cliente)
    monkeypatch.setattr(responder, "conexao_padrao", lambda: None)

    def usar(resultado):
        def falso(pergunta, modelo, conexao):
            if isinstance(resultado, Exception):
                raise resultado
            return resultado

        monkeypatch.setattr(responder, "perguntar", falso)
        return estado

    return usar


def test_cli_perguntar_em_json(cli_falsa, capsys):
    estado = cli_falsa(
        Resposta("Mais lentas?", "As mais lentas.", "SELECT 1", LENTAS, "A 8000-10.", 1)
    )
    cli.main(["perguntar", "Mais lentas?", "--json"])
    saida = json.loads(capsys.readouterr().out)
    assert saida["sql"] == "SELECT 1"
    assert saida["linhas"] == 2
    assert saida["dados"][0] == {"letreiro": "8000-10", "velocidade_media_kmh": 9.5}
    assert saida["resposta"] == "A 8000-10."
    assert estado["fechado"]


def test_cli_perguntar_em_texto(cli_falsa, capsys):
    cli_falsa(Resposta("Mais lentas?", "As mais lentas.", "SELECT 1", LENTAS, "A 8000-10.", 1))
    cli.main(["perguntar", "Mais lentas?"])
    saida = capsys.readouterr().out
    assert saida.startswith("A 8000-10.")
    assert "SELECT 1" in saida and "917H-10" in saida


def test_cli_perguntar_sem_sql_que_funcione_sai_com_erro(cli_falsa, capsys):
    cli_falsa(Resposta("?", "x", "SELECT y", tentativas=2, erro="o Trino deu erro: z"))
    with pytest.raises(SystemExit) as saida:
        cli.main(["perguntar", "?"])
    assert saida.value.code == 1
    assert "Erro: o Trino deu erro: z" in capsys.readouterr().out


def test_cli_perguntar_com_ollama_fora(cli_falsa):
    cli_falsa(ModeloIndisponivel("o Ollama não respondeu"))
    with pytest.raises(SystemExit, match="Não deu para responder: o Ollama não respondeu"):
        cli.main(["perguntar", "?"])
