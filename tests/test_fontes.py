from __future__ import annotations

from datetime import UTC, datetime, timedelta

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
