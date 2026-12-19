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


def test_gravar_e_ler_gz(tmp_path):
    caminho = tmp_path / "sub" / "capturas.jsonl.gz"
    momento = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    with abrir_para_gravar(caminho) as arquivo:
        anexar_captura(arquivo, momento, {"hr": "07:00", "l": []})

    assert list(ler_gravacao(caminho)) == [(momento, {"hr": "07:00", "l": []})]
