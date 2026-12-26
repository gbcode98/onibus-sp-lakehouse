from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from onibus.sptrans import (
    ClienteOlhoVivo,
    ErroAutenticacao,
    RespostaSemPosicoes,
    achatar,
    instante_utc,
)

RESPOSTA = {
    "hr": "11:30",
    "l": [
        {
            "c": "0001-10",
            "cl": 90001,
            "sl": 1,
            "lt0": "TERMINAL A",
            "lt1": "TERMINAL B",
            "qv": 2,
            "vs": [
                {"p": 11433, "a": True, "ta": "2026-12-19T14:30:31Z", "py": -23.55, "px": -46.63},
                {
                    "p": "11434",
                    "a": False,
                    "ta": "2026-12-19T14:30:20Z",
                    "py": -23.56,
                    "px": -46.64,
                },
            ],
        },
        {"c": "0002-10", "cl": 90002, "sl": 2, "lt0": "X", "lt1": "Y", "qv": 0, "vs": []},
    ],
}


def test_achatar_gera_um_evento_por_veiculo():
    capturado_em = datetime(2026, 12, 19, 14, 31, tzinfo=UTC)
    eventos = achatar(RESPOSTA, capturado_em)

    assert len(eventos) == 2
    primeiro = eventos[0]
    assert primeiro == {
        "capturado_em": "2026-12-19T14:31:00+00:00",
        "hora_referencia": "11:30",
        "letreiro": "0001-10",
        "codigo_linha": 90001,
        "sentido": 1,
        "destino": "TERMINAL A",
        "origem": "TERMINAL B",
        "prefixo": "11433",
        "acessivel": True,
        "posicao_em": "2026-12-19T14:30:31+00:00",
        "latitude": -23.55,
        "longitude": -46.63,
    }
    # O prefixo vem como número ou texto na API; aqui sempre vira texto.
    assert eventos[1]["prefixo"] == "11434"


def test_achatar_tolera_resposta_vazia():
    assert achatar({"hr": "03:00", "l": None}, datetime.now(UTC)) == []
    assert achatar({}, datetime.now(UTC)) == []


def test_instante_utc():
    assert instante_utc("2026-12-19T14:30:31Z") == datetime(2026, 12, 19, 14, 30, 31, tzinfo=UTC)
    assert instante_utc(None) is None
    assert instante_utc("ontem") is None


def _cliente(tratador) -> ClienteOlhoVivo:
    return ClienteOlhoVivo(
        "token-de-teste", "https://api.exemplo/v2.1", transporte=httpx.MockTransport(tratador)
    )


def test_cliente_autentica_e_reaproveita_o_cookie():
    chamadas = []

    def tratador(req: httpx.Request) -> httpx.Response:
        chamadas.append((req.method, req.url.path, req.headers.get("cookie")))
        if req.url.path.endswith("/Login/Autenticar"):
            assert req.url.params["token"] == "token-de-teste"
            return httpx.Response(
                200, json=True, headers={"set-cookie": "apiCredentials=abc; Path=/"}
            )
        return httpx.Response(200, json=RESPOSTA)

    cliente = _cliente(tratador)
    assert cliente.posicoes() == RESPOSTA
    assert cliente.posicoes() == RESPOSTA

    assert [c[:2] for c in chamadas] == [
        ("POST", "/v2.1/Login/Autenticar"),
        ("GET", "/v2.1/Posicao"),
        ("GET", "/v2.1/Posicao"),
    ]
    assert chamadas[1][2] == "apiCredentials=abc"


def test_cliente_reautentica_quando_a_sessao_expira():
    respostas_posicao = iter([httpx.Response(401), httpx.Response(200, json=RESPOSTA)])
    logins = 0

    def tratador(req: httpx.Request) -> httpx.Response:
        nonlocal logins
        if req.url.path.endswith("/Login/Autenticar"):
            logins += 1
            return httpx.Response(200, json=True)
        return next(respostas_posicao)

    assert _cliente(tratador).posicoes() == RESPOSTA
    assert logins == 2


def test_posicoes_nulas_viram_erro_claro_e_refazem_o_login():
    # A API real às vezes responde 200 com corpo "null" entre capturas normais.
    respostas_posicao = iter(
        [
            httpx.Response(200, content=b"null"),
            httpx.Response(200, content=b""),
            httpx.Response(200, json=RESPOSTA),
        ]
    )
    logins = 0

    def tratador(req: httpx.Request) -> httpx.Response:
        nonlocal logins
        if req.url.path.endswith("/Login/Autenticar"):
            logins += 1
            return httpx.Response(200, json=True)
        return next(respostas_posicao)

    cliente = _cliente(tratador)
    for _ in range(2):  # "null" e corpo vazio
        with pytest.raises(RespostaSemPosicoes, match="sem posições"):
            cliente.posicoes()
    assert cliente.posicoes() == RESPOSTA
    assert logins == 3


def test_token_recusado():
    cliente = _cliente(lambda req: httpx.Response(200, json=False))
    with pytest.raises(ErroAutenticacao, match="recusou"):
        cliente.posicoes()


def test_login_com_erro_nao_expoe_o_token():
    transporte = httpx.MockTransport(lambda r: httpx.Response(503))
    cliente = ClienteOlhoVivo("SEGREDO-123", transporte=transporte)

    # Erro do servidor é passageiro: não cai na espera longa do token recusado.
    with pytest.raises(RespostaSemPosicoes, match="503") as erro:
        cliente.autenticar()
    assert "SEGREDO-123" not in str(erro.value)


def test_log_da_cli_nao_mostra_o_token(caplog):
    import logging

    from onibus.cli import configurar_log

    configurar_log()
    transporte = httpx.MockTransport(lambda r: httpx.Response(200, json=True))
    with caplog.at_level(logging.DEBUG):
        ClienteOlhoVivo("SEGREDO-123", transporte=transporte).autenticar()

    assert "Autenticado" in caplog.text
    assert "SEGREDO-123" not in caplog.text


def test_instante_utc_ignora_tipo_errado():
    assert instante_utc(1734700000) is None


def test_token_vazio():
    with pytest.raises(ErroAutenticacao, match="SPTRANS_TOKEN"):
        ClienteOlhoVivo("")
