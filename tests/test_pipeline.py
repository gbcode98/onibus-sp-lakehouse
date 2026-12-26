"""Do produtor até a tabela Iceberg, com Kafka em memória e catálogo local."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from conftest import GRAVACAO_EXEMPLO, MensagemFalsa
from conftest import KafkaFalso as KafkaFalsoBase

from onibus.bronze import (
    ESQUEMA,
    TABELA,
    GravadorBronze,
    garantir_tabela,
    gravar_linhas,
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


def test_dois_onibus_de_mesmo_prefixo_alternando_nao_repetem_a_posicao(kafka):
    """A API às vezes mostra dois ônibus de mesmo prefixo, em linhas diferentes, um em cada
    consulta. A posição parada de um deles não pode ser publicada de novo a cada volta."""

    class FonteAlternada:
        def __init__(self):
            self.n = 0

        def capturar(self):
            self.n += 1
            if self.n % 2:  # A: GPS parado
                linha, ta = "1000-10", "2026-12-20T14:00:00Z"
            else:  # B: andando
                linha, ta = "2000-10", f"2026-12-20T14:{self.n:02d}:00Z"
            veiculo = {"p": 123, "a": True, "ta": ta, "py": -23.5, "px": -46.6}
            return AGORA, {"hr": "12:00", "l": [{"c": linha, "sl": 1, "vs": [veiculo]}]}

    produtor = Produtor(FonteAlternada(), kafka, "t")
    assert [produtor.ciclo() for _ in range(6)] == [1, 1, 0, 1, 0, 1]


def test_posicao_sem_horario_e_publicada(kafka):
    """Sem horário (``ta`` ausente), a posição vai para a bronze e a silver a põe na
    quarentena com o motivo; não pode ser confundida com uma já publicada."""

    class FonteSemHorario:
        def capturar(self):
            veiculo = {"p": 123, "py": -23.5, "px": -46.6}
            return AGORA, {"hr": "12:00", "l": [{"c": "1000-10", "sl": 1, "vs": [veiculo]}]}

    produtor = Produtor(FonteSemHorario(), kafka, "t")
    assert [produtor.ciclo(), produtor.ciclo()] == [1, 0]
    assert json.loads(kafka.enviadas[0]["valor"])["posicao_em"] is None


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


def test_resposta_sem_posicoes_vira_aviso_sem_traceback(kafka, caplog):
    from onibus.sptrans import RespostaSemPosicoes

    class FonteComNulo:
        chamadas = 0

        def capturar(self):
            self.chamadas += 1
            if self.chamadas == 1:
                raise RespostaSemPosicoes("A API Olho Vivo respondeu sem posições ('null').")
            return AGORA, {"l": []}

    fonte = FonteComNulo()
    esperas: list[float] = []
    rodar(Produtor(fonte, kafka, "t"), 30, parar=lambda: fonte.chamadas >= 2, dormir=esperas.append)
    [aviso] = [r for r in caplog.records if "sem posições" in r.getMessage()]
    assert aviso.levelname == "WARNING"
    assert aviso.exc_info is None
    assert [round(e) for e in esperas] == [30]  # o intervalo normal, sem espera maior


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


def test_mensagem_com_valores_estranhos_nao_trava_a_bronze(catalogo):
    estranhas = [
        b'{"capturado_em": 1734700000, "prefixo": "1"}',  # data como número
        b'{"sentido": Infinity, "prefixo": "2"}',  # int(inf) estoura
        b'{"codigo_linha": 3000000000, "prefixo": "3"}',  # não cabe no int32
        b'{"latitude": [1, 2], "prefixo": "4"}',
        b"null",
    ]
    linhas, invalidas = mensagens_para_linhas(
        [MensagemFalsa(m, _offset=i) for i, m in enumerate(estranhas)], AGORA
    )

    assert invalidas == 1  # só o "null" não é um objeto
    assert [linha["prefixo"] for linha in linhas] == ["1", "2", "3", "4"]
    assert linhas[0]["capturado_em"] is None
    assert linhas[1]["sentido"] is None
    assert linhas[2]["codigo_linha"] is None
    assert linhas[3]["latitude"] is None
    # E o lote grava no Iceberg sem estourar o esquema.
    tabela = garantir_tabela(catalogo)
    gravar_linhas(tabela, linhas)
    assert tabela.scan().to_arrow().num_rows == 4


def test_tabela_existente_ganha_as_colunas_novas(catalogo):
    from pyiceberg.schema import Schema

    catalogo.create_namespace("bronze")
    antiga = Schema(*ESQUEMA.fields[:3])
    catalogo.create_table(TABELA, schema=antiga)

    tabela = garantir_tabela(catalogo)

    assert [c.name for c in tabela.schema().fields] == [c.name for c in ESQUEMA.fields]


class KafkaQueFalha(KafkaFalsoBase):
    """Entrega com erro as mensagens enquanto ``falhar``. Como no confluent-kafka, o
    callback de entrega só roda no poll/flush, depois do produce."""

    falhar = True

    def __init__(self):
        super().__init__()
        self.pendentes = []

    def produce(self, topic, value, key, timestamp, on_delivery):
        super().produce(topic, value, key, timestamp, on_delivery)
        self.pendentes.append((on_delivery, key))

    def flush(self, timeout):
        for callback, chave in self.pendentes:
            callback("timeout" if self.falhar else None, MensagemComChave(chave))
        self.pendentes.clear()
        return 0


@dataclass
class MensagemComChave:
    chave: bytes

    def key(self) -> bytes:
        return self.chave


def test_posicao_com_entrega_falha_e_reenviada():
    kafka = KafkaQueFalha()
    produtor = _produtor(kafka)
    assert produtor.ciclo() == 11
    assert produtor.falhas_entrega == 11

    kafka.falhar = False
    # Sem a falha seriam 9 (dois ônibus não transmitem); como nada chegou, vão os 11.
    assert produtor.ciclo() == 11


def test_fila_cheia_nao_marca_a_posicao_como_enviada():
    class KafkaCheio(KafkaFalsoBase):
        cheio = True

        def produce(self, topic, value, key, timestamp, on_delivery):
            if self.cheio:
                raise BufferError("Local: Queue full")
            super().produce(topic, value, key, timestamp, on_delivery)

    kafka = KafkaCheio()
    produtor = _produtor(kafka)
    with pytest.raises(BufferError):
        produtor.ciclo()

    kafka.cheio = False
    assert produtor.ciclo() == 11


def _produtor_sem_token(monkeypatch):
    """Roda ``onibus produtor`` sem token e devolve o produtor montado (sem o laço)."""
    import confluent_kafka

    import onibus.produtor
    from onibus import cli

    monkeypatch.setenv("SPTRANS_TOKEN", "")
    monkeypatch.setattr(cli, "garantir_topico", lambda *a: None)
    monkeypatch.setattr(confluent_kafka, "Producer", lambda _: KafkaFalsoBase())
    rodados = []
    monkeypatch.setattr(
        onibus.produtor, "rodar", lambda produtor, *a, **k: rodados.append(produtor)
    )
    monkeypatch.chdir(GRAVACAO_EXEMPLO.parents[2])
    cli.main(["produtor", "--fonte", "api", "--gravacao", ""])
    [produtor] = rodados
    return produtor


def test_sem_token_o_produtor_simula_sobre_o_gtfs(monkeypatch, caplog):
    from test_simulacao import MEIO_DIA, _zip

    from onibus import gtfs
    from onibus.simulacao import FonteSimulacao

    urls = []
    monkeypatch.setenv("GTFS_URL", "https://exemplo/gtfs.zip")
    monkeypatch.setattr(gtfs, "baixar", lambda url: urls.append(url) or _zip())

    produtor = _produtor_sem_token(monkeypatch)

    assert isinstance(produtor._fonte, FonteSimulacao)
    assert urls == ["https://exemplo/gtfs.zip"]
    # O GTFS do teste só tem viagens das 4h às 26h: com o relógio de verdade, entre 2h e 4h
    # de São Paulo a frota fica vazia e o teste falharia conforme a hora em que roda.
    produtor._fonte._relogio = lambda: MEIO_DIA
    assert produtor.ciclo() > 0
    assert "SPTRANS_TOKEN vazio: simulando" in caplog.text


def test_sem_token_e_sem_gtfs_o_produtor_usa_a_gravacao_de_exemplo(monkeypatch, caplog):
    from onibus import cli

    def fora_do_ar():
        raise OSError("sem internet")

    monkeypatch.setattr(cli, "_simulacao", fora_do_ar)

    produtor = _produtor_sem_token(monkeypatch)

    assert produtor.ciclo() == 11
    assert "usando a gravação de exemplo" in caplog.text


def test_parada_interrompe_a_espera():
    import time

    from onibus.cli import Parada

    parada = Parada()
    parada._pedir()
    inicio = time.monotonic()
    parada.esperar(30)

    assert parada() and time.monotonic() - inicio < 1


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
    assert numeros["linhas_e_sentidos"] == 4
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


def test_gravar_desconta_o_tempo_da_captura(monkeypatch, tmp_path):
    # Cada captura leva 2 s: a espera seguinte é de 28 s, e o espaçamento gravado fica em
    # 30 s, o mesmo do produtor (senão a reprodução se adianta ao relógio).
    import argparse

    from onibus import cli

    relogio = {"t": 0.0}
    esperas: list[float] = []

    class FonteLenta:
        def capturar(self):
            relogio["t"] += 2
            return datetime(2026, 12, 19, 10, 0, tzinfo=UTC), {"hr": "07:00", "l": []}

    class ParadaFalsa:
        def __call__(self):
            return False

        def esperar(self, segundos):
            esperas.append(segundos)
            relogio["t"] += segundos

    monkeypatch.setattr(cli.time, "monotonic", lambda: relogio["t"])
    monkeypatch.setattr(cli, "_fonte", lambda *_: FonteLenta())
    monkeypatch.setattr(cli, "Parada", ParadaFalsa)

    saida = tmp_path / "g.jsonl"
    cli.cmd_gravar(argparse.Namespace(minutos=2, intervalo=30, saida=saida))

    assert esperas == [28.0, 28.0, 28.0, 28.0]
    assert len(saida.read_text(encoding="utf-8").splitlines()) == 4


def test_resumo_soma_os_lotes_sem_ler_tudo_de_uma_vez(catalogo):
    # Três gravações viram três arquivos, lidos em lotes: os números somam todos eles.
    import pyarrow as pa

    esquema = pa.schema(
        [
            ("prefixo", pa.string()),
            ("motivo", pa.string()),
            ("capturado_em", pa.timestamp("us", tz="UTC")),
        ]
    )
    catalogo.create_namespace_if_not_exists("silver")
    tabela = catalogo.create_table("silver.rejeitadas_teste", schema=esquema)
    lotes = [
        (["1", "2"], ["sem_prefixo", "json_invalido"], [AGORA, AGORA]),
        ([None, "2"], ["sem_prefixo", "sem_prefixo"], [AGORA, AGORA.replace(hour=16)]),
        (["3"], ["posicao_no_futuro"], [AGORA.replace(hour=9)]),
    ]
    for prefixos, motivos, capturas in lotes:
        tabela.append(
            pa.table({"prefixo": prefixos, "motivo": motivos, "capturado_em": capturas}, esquema)
        )

    numeros = resumo(catalogo.load_table("silver.rejeitadas_teste"))
    assert numeros["registros"] == 5
    assert numeros["snapshots"] == 3
    assert numeros["veiculos"] == 3  # o nulo não conta
    assert numeros["primeira_captura"] == AGORA.replace(hour=9).isoformat()
    assert numeros["ultima_captura"] == AGORA.replace(hour=16).isoformat()
    assert numeros["motivos"] == {"sem_prefixo": 3, "json_invalido": 1, "posicao_no_futuro": 1}
