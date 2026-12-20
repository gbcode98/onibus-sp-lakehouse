"""Do produtor até a tabela Iceberg, com Kafka em memória e catálogo local."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from conftest import GRAVACAO_EXEMPLO, MensagemFalsa

from onibus.bronze import (
    TABELA,
    GravadorBronze,
    garantir_tabela,
    mensagens_para_linhas,
)
from onibus.fontes import FonteGravacao
from onibus.produtor import Produtor, rodar
from onibus.resumo import resumo

AGORA = datetime(2026, 12, 20, 15, 0, tzinfo=UTC)


def _produtor(kafka, **kwargs) -> Produtor:
    return Produtor(
        FonteGravacao(GRAVACAO_EXEMPLO, relogio=lambda: AGORA), kafka, "onibus.posicoes", **kwargs
    )


def test_produtor_publica_por_veiculo_com_chave_e_horario(kafka):
    enviados = _produtor(kafka).ciclo()

    assert enviados == 11
    mensagem = kafka.enviadas[0]
    evento = json.loads(mensagem["valor"])
    assert mensagem["topico"] == "onibus.posicoes"
    assert mensagem["chave"] == evento["prefixo"].encode()
    assert mensagem["timestamp"] == int(AGORA.timestamp() * 1000)
    assert evento["capturado_em"] == AGORA.isoformat()


def test_produtor_descarta_posicao_repetida(kafka):
    produtor = _produtor(kafka)
    primeira, segunda = produtor.ciclo(), produtor.ciclo()

    # Na gravação de exemplo, dois veículos não transmitem entre a 1ª e a 2ª captura.
    assert (primeira, segunda) == (11, 9)
    assert (
        _produtor(kafka, deduplicar=False).ciclo() + _produtor(kafka, deduplicar=False).ciclo()
        == 22
    )


def test_rodar_sobrevive_a_falha_na_captura(kafka):
    class FonteInstavel:
        chamadas = 0

        def capturar(self):
            self.chamadas += 1
            raise ConnectionError("API fora do ar")

    fonte = FonteInstavel()
    produtor = Produtor(fonte, kafka, "t")
    rodar(produtor, 0, parar=lambda: fonte.chamadas >= 3, dormir=lambda _: None)
    assert fonte.chamadas == 3


def test_token_recusado_espera_cada_vez_mais_e_sem_traceback(kafka, caplog):
    from onibus.sptrans import ErroAutenticacao

    class FonteSemToken:
        chamadas = 0

        def capturar(self):
            self.chamadas += 1
            if self.chamadas >= 6:
                return AGORA, {"l": []}  # o token voltou a funcionar
            raise ErroAutenticacao("A API Olho Vivo recusou o token.")

    fonte = FonteSemToken()
    esperas: list[float] = []
    rodar(
        Produtor(fonte, kafka, "t"),
        30,
        parar=lambda: fonte.chamadas >= 7,
        dormir=esperas.append,
    )
    assert [round(e) for e in esperas] == [60, 120, 240, 480, 600, 30]
    recusas = [r for r in caplog.records if "recusou" in r.getMessage()]
    assert len(recusas) == 5
    assert all(r.exc_info is None for r in recusas)


def test_mensagens_invalidas_sao_contadas_e_ignoradas():
    bons = json.dumps({"prefixo": 7, "codigo_linha": "33", "latitude": "-23.5", "acessivel": "sim"})
    linhas, invalidas = mensagens_para_linhas(
        [
            MensagemFalsa(b"{quebrado"),
            MensagemFalsa(b"[1, 2]"),
            MensagemFalsa(bons.encode(), 2, 99),
        ],
        AGORA,
    )
    assert invalidas == 2
    [linha] = linhas
    assert linha["prefixo"] == "7"
    assert linha["codigo_linha"] == 33
    assert linha["latitude"] == -23.5
    assert linha["acessivel"] is None
    assert (linha["kafka_particao"], linha["kafka_offset"]) == (2, 99)
    assert linha["kafka_timestamp"] is None


def test_bronze_grava_no_iceberg_em_lotes(kafka, catalogo):
    produtor = _produtor(kafka)
    for _ in range(3):
        produtor.ciclo()  # 11 + 9 + 11 = 31 eventos; o consumidor falso entrega 10 por vez

    tabela = garantir_tabela(catalogo)
    assert (
        garantir_tabela(catalogo).metadata.table_uuid == tabela.metadata.table_uuid
    )  # idempotente

    gravador = GravadorBronze(kafka, tabela, max_mensagens=20, max_segundos=10_000)
    voltas = iter(range(4))
    gravador.rodar(parar=lambda: next(voltas, None) is None)

    tabela = catalogo.load_table(TABELA)
    numeros = resumo(tabela)
    assert numeros["registros"] == 31
    assert numeros["veiculos"] == 11
    assert numeros["linhas_de_onibus"] == 4
    assert numeros["primeira_captura"] == AGORA.isoformat()
    # Um lote cheio (20) e o resto (11) descarregado ao parar.
    assert kafka.commits == numeros["snapshots"] == 2

    dados = tabela.scan().to_arrow()
    assert dados["posicao_em"].type.tz is not None
    assert sorted(dados["kafka_offset"].to_pylist()) == list(range(31))
    assert tabela.spec().fields[0].name == "capturado_dia"
    assert len(tabela.inspect.partitions()) == 1  # todas as capturas no mesmo dia


def test_bronze_descarrega_por_tempo(kafka, catalogo):
    _produtor(kafka).ciclo()
    kafka.por_consumo = 100
    instantes = iter([0, 0, 1, 6])  # criação, 1ª mensagem, checagem (1 s), checagem (6 s)
    gravador = GravadorBronze(
        kafka,
        garantir_tabela(catalogo),
        max_mensagens=1_000,
        max_segundos=5,
        relogio=lambda: next(instantes),
    )
    voltas = iter(range(2))
    gravador.rodar(parar=lambda: next(voltas, None) is None)

    assert kafka.commits == 1
    assert gravador.linhas_gravadas == 11


def test_resumo_de_tabela_vazia(catalogo):
    assert resumo(garantir_tabela(catalogo))["registros"] == 0
