from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from conftest import GRAVACAO_EXEMPLO

from onibus.fontes import FonteGravacao, abrir_para_gravar, anexar_captura, deslocar, ler_gravacao


def test_deslocar_move_horarios_sem_alterar_o_original():
    resposta = {"hr": "23:50", "l": [{"vs": [{"p": 1, "ta": "2026-12-19T02:50:10Z"}]}]}
    nova = deslocar(resposta, timedelta(minutes=15))

    assert nova["hr"] == "00:05"
    assert nova["l"][0]["vs"][0]["ta"] == "2026-12-19T03:05:10Z"
    assert resposta["l"][0]["vs"][0]["ta"] == "2026-12-19T02:50:10Z"


def test_gravacao_reproduz_em_loop_trazendo_para_o_presente():
    agora = datetime(2027, 1, 5, 12, 0, tzinfo=UTC)
    relogio = iter([agora, agora + timedelta(hours=1)])
    fonte = FonteGravacao(GRAVACAO_EXEMPLO, relogio=lambda: next(relogio))
    total = len(list(ler_gravacao(GRAVACAO_EXEMPLO)))

    capturas = [fonte.capturar() for _ in range(total + 1)]

    assert capturas[0][0] == agora
    assert capturas[1][0] - capturas[0][0] == timedelta(seconds=30)
    # Segunda volta: recomeça do início, deslocada para o novo "agora".
    assert capturas[total][0] == agora + timedelta(hours=1)
    primeiro_ta = capturas[0][1]["l"][0]["vs"][0]["ta"]
    assert primeiro_ta.startswith("2027-01-05T11:59")


def test_reproducao_acelerada_nao_sobrepoe_as_voltas():
    # Capturas pedidas a cada 5 s, gravadas a cada 30 s (o CI): o relógio, lido no
    # início de cada volta, anda menos que a gravação. A volta seguinte começa onde a
    # anterior terminou.
    agora = datetime(2027, 1, 5, 12, 0, tzinfo=UTC)
    total = len(list(ler_gravacao(GRAVACAO_EXEMPLO)))
    instantes = (agora + timedelta(seconds=5 * total * volta) for volta in range(3))
    fonte = FonteGravacao(GRAVACAO_EXEMPLO, relogio=lambda: next(instantes))

    capturas = [fonte.capturar() for _ in range(3 * total)]

    assert capturas[total][0] == agora + timedelta(seconds=30 * total)
    assert capturas[2 * total][0] == agora + timedelta(seconds=60 * total)
    # Mesmo veículo e mesmo horário é sempre a mesma coordenada (a deduplicação da
    # silver guarda só uma), e os horários de cada veículo nunca voltam.
    coordenadas: dict[tuple[int, str], tuple[float, float]] = {}
    ultimo_ta: dict[int, str] = {}
    for _, resposta in capturas:
        for linha in resposta["l"]:
            for v in linha["vs"]:
                chave = (v["p"], v["ta"])
                assert coordenadas.setdefault(chave, (v["py"], v["px"])) == (v["py"], v["px"])
                assert v["ta"] >= ultimo_ta.get(v["p"], "")
                ultimo_ta[v["p"]] = v["ta"]


def test_gravar_e_ler_gz(tmp_path):
    caminho = tmp_path / "sub" / "capturas.jsonl.gz"
    momento = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    with abrir_para_gravar(caminho) as arquivo:
        anexar_captura(arquivo, momento, {"hr": "07:00", "l": []})

    assert list(ler_gravacao(caminho)) == [(momento, {"hr": "07:00", "l": []})]


def test_gravacao_interrompida_aproveita_o_que_foi_lido(tmp_path, caplog):
    momento = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    caminho = tmp_path / "cortada.jsonl.gz"
    with abrir_para_gravar(caminho) as arquivo:
        for i in range(50):
            anexar_captura(arquivo, momento + timedelta(seconds=30 * i), {"hr": "07:00", "l": []})
    inteiro = caminho.read_bytes()
    caminho.write_bytes(inteiro[: len(inteiro) - 12])  # sem o final do gzip (SIGKILL)

    lidas = list(ler_gravacao(caminho))
    assert len(lidas) == 50  # só faltava o rodapé do gzip
    assert lidas[0][0] == momento
    assert "termina no meio" in caplog.text


def test_ultima_linha_pela_metade_e_ignorada(tmp_path, caplog):
    momento = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    caminho = tmp_path / "cortada.jsonl"
    with abrir_para_gravar(caminho) as arquivo:
        anexar_captura(arquivo, momento, {"hr": "07:00", "l": []})
    with caminho.open("a", encoding="utf-8") as arquivo:
        arquivo.write('{"capturado_em": "2026-12-19T10:00:30+00:00", "resp')

    assert list(ler_gravacao(caminho)) == [(momento, {"hr": "07:00", "l": []})]
    assert "linha 2" in caplog.text


def _gravacao(caminho, passo_s: float, capturas: int = 6):
    inicio = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    with abrir_para_gravar(caminho) as arquivo:
        for i in range(capturas):
            momento = inicio + timedelta(seconds=passo_s * i)
            veiculo = {"p": 1, "ta": momento.strftime("%Y-%m-%dT%H:%M:%SZ"), "py": -23.5 - i / 1e4}
            anexar_captura(arquivo, momento, {"hr": "07:00", "l": [{"vs": [veiculo]}]})
    return caminho


def _maior_adiantamento(caminho, periodo_s: float, ciclos: int) -> timedelta:
    """Reproduz ``ciclos`` capturas com o produtor chamando a cada ``periodo_s`` segundos e
    devolve o quanto o horário reproduzido chegou à frente do relógio."""
    agora = datetime(2027, 1, 5, 12, 0, tzinfo=UTC)
    relogio = {"agora": agora}
    fonte = FonteGravacao(caminho, relogio=lambda: relogio["agora"])
    maior = timedelta(0)
    for _ in range(ciclos):
        capturado_em, _ = fonte.capturar()
        maior = max(maior, capturado_em - relogio["agora"])
        relogio["agora"] += timedelta(seconds=periodo_s)
    return maior


def test_reproducao_no_ritmo_da_gravacao_nao_se_adianta_ao_relogio(tmp_path):
    # Um dia de capturas a cada 30 s, gravadas também a cada 30 s (o `gravar` desconta o
    # tempo da chamada à API, como o produtor): o horário reproduzido é o do relógio.
    um_dia = 24 * 60 * 2
    gravacao = _gravacao(tmp_path / "ritmo.jsonl", passo_s=30)
    assert _maior_adiantamento(gravacao, periodo_s=30, ciclos=um_dia) == timedelta(0)
    # Uma volta mais lenta que a gravação também não: cada volta recomeça no relógio.
    assert _maior_adiantamento(gravacao, periodo_s=31, ciclos=um_dia) == timedelta(0)

    # Gravação antiga, com 2 s da API somados a cada intervalo: 2 s x 2.880 capturas,
    # cerca de 1 h 36 min à frente do relógio em um dia.
    antiga = _gravacao(tmp_path / "antiga.jsonl", passo_s=32)
    adiantamento = _maior_adiantamento(antiga, periodo_s=30, ciclos=um_dia)
    assert timedelta(hours=1, minutes=35) < adiantamento < timedelta(hours=1, minutes=37)


def test_reproducao_le_o_arquivo_a_cada_volta_sem_guardar_as_capturas(tmp_path, caplog):
    caminho = _gravacao(tmp_path / "longa.jsonl", passo_s=30, capturas=3)
    with caminho.open("a", encoding="utf-8") as arquivo:
        arquivo.write("{linha quebrada\n")
    relogio = {"agora": datetime(2027, 1, 5, 12, 0, tzinfo=UTC)}
    fonte = FonteGravacao(caminho, relogio=lambda: relogio["agora"])

    primeira_volta = [fonte.capturar()[1]["l"][0]["vs"][0]["py"] for _ in range(3)]
    # As capturas não ficam na memória: a volta seguinte relê o arquivo (aqui, já trocado).
    with caminho.open("w", encoding="utf-8") as arquivo:
        for linha in _gravacao(tmp_path / "outra.jsonl", passo_s=30, capturas=3).open():
            arquivo.write(linha.replace('"py": -23.5', '"py": -24.5'))
    segunda_volta = [fonte.capturar()[1]["l"][0]["vs"][0]["py"] for _ in range(3)]

    assert primeira_volta == [-23.5, -23.5001, -23.5002]
    assert segunda_volta == [-24.5, -24.5001, -24.5002]
    # O aviso da linha quebrada sai uma vez, na leitura inicial, e não a cada volta.
    assert sum("linha 4 incompleta" in m for m in caplog.messages) == 1


def test_gravacao_que_encolhe_durante_a_reproducao_da_erro_claro(tmp_path):
    caminho = _gravacao(tmp_path / "g.jsonl", passo_s=30, capturas=3)
    fonte = FonteGravacao(caminho)
    for _ in range(3):  # uma volta inteira
        fonte.capturar()
    caminho.write_text("", encoding="utf-8")  # a volta seguinte relê o arquivo, agora vazio

    with pytest.raises(RuntimeError, match="mudou durante a reprodução"):
        fonte.capturar()
