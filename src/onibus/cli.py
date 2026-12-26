"""Linha de comando: ``onibus produtor | bronze | gtfs | gravar | resumo | painel | perguntar``."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from pathlib import Path

from onibus import config

log = logging.getLogger("onibus")


GRAVACAO_DE_EXEMPLO = "dados/exemplo/gravacao-sintetica.jsonl"


class Parada:
    """Vira ``True`` com Ctrl+C ou SIGTERM (``docker compose stop``).

    ``esperar`` dorme até o prazo ou até a parada, o que vier antes: o ``docker compose
    stop`` não fica esperando o fim de um intervalo de 30 s (e não precisa do SIGKILL).
    """

    def __init__(self) -> None:
        self._evento = threading.Event()
        signal.signal(signal.SIGINT, self._pedir)
        signal.signal(signal.SIGTERM, self._pedir)

    def _pedir(self, *_: object) -> None:
        log.info("Parada solicitada; terminando o ciclo atual")
        self._evento.set()

    @property
    def pedida(self) -> bool:
        return self._evento.is_set()

    def __call__(self) -> bool:
        return self.pedida

    def esperar(self, segundos: float) -> None:
        self._evento.wait(max(segundos, 0))


def _simulacao():
    """Fonte simulada sobre o GTFS (baixado agora; sem ele, não há o que simular)."""
    from onibus import gtfs
    from onibus.retentativas import com_retentativas
    from onibus.simulacao import FonteSimulacao

    url = config.texto("GTFS_URL") or gtfs.URL_PADRAO
    conteudo = com_retentativas(lambda: gtfs.baixar(url), "Download do GTFS", tentativas=5)
    return FonteSimulacao.do_gtfs(conteudo)


def _fonte(nome: str, gravacao: str):
    from onibus.fontes import FonteApi, FonteGravacao
    from onibus.sptrans import URL_PADRAO, ClienteOlhoVivo

    if nome == "api":
        cliente = ClienteOlhoVivo(
            config.texto("SPTRANS_TOKEN"), config.texto("SPTRANS_URL", URL_PADRAO)
        )
        return FonteApi(cliente)
    if nome == "gravacao":
        log.info("Reproduzindo a gravação %s", gravacao)
        return FonteGravacao(gravacao)
    if nome == "simulacao":
        log.info("Simulando os ônibus sobre as linhas e os trajetos do GTFS")
        return _simulacao()
    raise SystemExit(f"FONTE desconhecida: {nome!r} (use api, gravacao ou simulacao)")


def escolher_fonte(nome: str, gravacao: str | None):
    """A fonte pedida. Sem token, em vez de reiniciar sem parar, o pipeline roda com a
    simulação (a cidade inteira no painel); se nem o GTFS baixar, com a gravação de exemplo."""
    gravacao = gravacao or GRAVACAO_DE_EXEMPLO
    if nome == "api" and not config.texto("SPTRANS_TOKEN"):
        log.warning(
            "SPTRANS_TOKEN vazio: simulando os ônibus sobre o GTFS. Para dados ao vivo, gere "
            "um token em https://www.sptrans.com.br/desenvolvedores/ e coloque no .env."
        )
        nome = "simulacao"
        try:
            return _fonte(nome, gravacao)
        except Exception:
            log.exception("A simulação não começou; usando a gravação de exemplo")
            return _fonte("gravacao", gravacao)
    return _fonte(nome, gravacao)


def garantir_topico(brokers: str, topico: str, particoes: int) -> None:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": brokers})
    novo = NewTopic(topico, num_partitions=particoes, config={"retention.ms": str(7 * 86_400_000)})
    try:
        admin.create_topics([novo])[topico].result(timeout=30)
        log.info("Tópico %s criado com %d partições", topico, particoes)
    except KafkaException as erro:
        if erro.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def cmd_produtor(args: argparse.Namespace) -> None:
    from confluent_kafka import Producer

    from onibus.produtor import Produtor, rodar
    from onibus.retentativas import com_retentativas

    brokers, topico = config.kafka_brokers(), config.topico()
    com_retentativas(
        lambda: garantir_topico(brokers, topico, config.inteiro("PARTICOES", 3)), "Redpanda"
    )
    kafka = Producer(
        {
            "bootstrap.servers": brokers,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 50,
            # Com o Redpanda fora, a mensagem espera na fila até 1 h (o padrão são 5 min). A
            # API só devolve a última posição de cada ônibus: a que expirasse na fila não
            # voltaria mais.
            "message.timeout.ms": 3_600_000,
        }
    )
    parada = Parada()
    produtor = Produtor(escolher_fonte(args.fonte, args.gravacao), kafka, topico)
    rodar(produtor, args.intervalo, parada, dormir=parada.esperar)


def cmd_bronze(_: argparse.Namespace) -> None:
    from confluent_kafka import Consumer

    from onibus.bronze import GravadorBronze, garantir_tabela
    from onibus.catalogo import carregar_catalogo, garantir_bucket
    from onibus.retentativas import com_retentativas

    com_retentativas(garantir_bucket, "RustFS")
    tabela = com_retentativas(lambda: garantir_tabela(carregar_catalogo()), "Catálogo Iceberg")
    consumidor = Consumer(
        {
            "bootstrap.servers": config.kafka_brokers(),
            "group.id": config.texto("GRUPO_BRONZE", "bronze-iceberg"),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumidor.subscribe([config.topico()])
    gravador = GravadorBronze(
        consumidor,
        tabela,
        max_mensagens=config.inteiro("LOTE_MAX_MENSAGENS", 50_000),
        max_segundos=config.inteiro("LOTE_MAX_SEGUNDOS", 60),
    )
    try:
        gravador.rodar(Parada())
    finally:
        consumidor.close()


def cmd_gravar(args: argparse.Namespace) -> None:
    """Grava capturas reais da API num arquivo, para reproduzir depois sem token."""
    from onibus.fontes import abrir_para_gravar, anexar_captura

    fonte = _fonte("api", "")
    parar = Parada()
    fim = time.monotonic() + args.minutos * 60
    capturas = 0
    with abrir_para_gravar(args.saida) as arquivo:
        while time.monotonic() < fim and not parar():
            inicio = time.monotonic()
            try:
                capturado_em, resposta = fonte.capturar()
            except Exception:  # um timeout da API não perde a gravação toda
                log.exception("Falha na captura; tento de novo no próximo intervalo")
            else:
                anexar_captura(arquivo, capturado_em, resposta)
                arquivo.flush()
                capturas += 1
                log.info(
                    "Captura %d gravada (%s)", capturas, capturado_em.isoformat(timespec="seconds")
                )
            # Desconta o tempo da captura: o espaçamento gravado fica igual ao do produtor,
            # e a reprodução não se adianta ao relógio.
            parar.esperar(args.intervalo - (time.monotonic() - inicio))
    log.info("%d capturas em %s", capturas, args.saida)


def cmd_gtfs(args: argparse.Namespace) -> None:
    """Baixa o GTFS e carrega linhas, paradas, trajetos e frequências na camada silver."""
    from onibus import gtfs
    from onibus.catalogo import carregar_catalogo, garantir_bucket
    from onibus.retentativas import com_retentativas

    com_retentativas(garantir_bucket, "RustFS")
    catalogo = com_retentativas(carregar_catalogo, "Catálogo Iceberg")
    conteudo = com_retentativas(
        lambda: gtfs.baixar(args.url or gtfs.URL_PADRAO), "Download do GTFS", tentativas=5
    )
    gtfs.carregar(catalogo, conteudo, forcar=args.forcar)


def cmd_resumo(args: argparse.Namespace) -> None:
    from onibus.catalogo import carregar_catalogo
    from onibus.resumo import resumo

    dados = resumo(carregar_catalogo().load_table(args.tabela))
    if args.json:
        print(json.dumps(dados, ensure_ascii=False))
    else:
        for chave, valor in dados.items():
            print(f"{chave:>18}: {valor}")


def comando_painel(porta: int) -> list[str]:
    """Linha do ``streamlit run`` do painel (tema claro, sem telemetria)."""
    app = Path(__file__).parent / "painel" / "app.py"
    return [
        sys.executable, "-m", "streamlit", "run", str(app),
        "--server.port", str(porta),
        "--server.address", "0.0.0.0",
        "--server.headless", "true",
        "--browser.gatherUsageStats", "false",
        "--theme.base", "light",
        "--theme.primaryColor", "#257de0",
        "--client.toolbarMode", "minimal",
    ]  # fmt: skip


def cmd_painel(args: argparse.Namespace) -> None:
    linha = comando_painel(args.porta)
    # O streamlit assume o processo: recebe direto o SIGTERM do docker compose stop.
    os.execv(linha[0], linha)


def cmd_perguntar(args: argparse.Namespace) -> None:
    """Responde uma pergunta em linguagem natural com um SQL sobre a gold (modelo local)."""
    from onibus.perguntas.modelo import ModeloIndisponivel
    from onibus.perguntas.responder import cliente_padrao, conexao_padrao, perguntar

    modelo = cliente_padrao()
    try:
        resposta = perguntar(args.pergunta, modelo, conexao_padrao())
    except (ValueError, ModeloIndisponivel) as erro:
        raise SystemExit(f"Não deu para responder: {erro}") from erro
    finally:
        modelo.fechar()

    if args.json:
        dados = resposta.dados
        print(
            json.dumps(
                {
                    "pergunta": resposta.pergunta,
                    "explicacao": resposta.explicacao,
                    "sql": resposta.sql,
                    "resposta": resposta.resposta,
                    "tentativas": resposta.tentativas,
                    "erro": resposta.erro,
                    "linhas": None if dados is None else len(dados),
                    "dados": None if dados is None else dados.to_dict(orient="records"),
                },
                ensure_ascii=False,
                default=str,
            )
        )
    else:
        print(resposta.resposta or resposta.explicacao)
        if resposta.sql:
            print(f"\n{resposta.explicacao}\n\n{resposta.sql}")
        if resposta.dados is not None:
            print(f"\n{resposta.dados.to_string(index=False)}")
        if resposta.erro:
            print(f"\nErro: {resposta.erro}")
    if resposta.erro:
        raise SystemExit(1)


def configurar_log() -> None:
    logging.basicConfig(
        level=config.texto("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # O httpx registra cada requisição com a URL inteira, e o login da SPTrans leva o token
    # na URL. Em DEBUG, o httpcore mostraria ainda o cookie da sessão.
    for barulhento in ("httpx", "httpcore"):
        logging.getLogger(barulhento).setLevel(logging.WARNING)


def main(argv: list[str] | None = None) -> None:
    configurar_log()
    parser = argparse.ArgumentParser(prog="onibus", description=__doc__)
    sub = parser.add_subparsers(dest="comando", required=True)

    produtor = sub.add_parser("produtor", help="publica as posições no Redpanda")
    produtor.add_argument(
        "--fonte",
        default=config.texto("FONTE", "api"),
        choices=("api", "gravacao", "simulacao"),
    )
    produtor.add_argument("--gravacao", default=config.texto("GRAVACAO"))
    produtor.add_argument(
        "--intervalo", type=float, default=config.inteiro("INTERVALO_SEGUNDOS", 30)
    )
    produtor.set_defaults(funcao=cmd_produtor)

    bronze = sub.add_parser("bronze", help="grava o tópico na tabela Iceberg bronze.posicoes")
    bronze.set_defaults(funcao=cmd_bronze)

    gtfs = sub.add_parser("gtfs", help="carrega o GTFS da SPTrans nas tabelas silver")
    gtfs.add_argument("--url", default=config.texto("GTFS_URL", "") or None)
    gtfs.add_argument("--forcar", action="store_true", help="regrava mesmo sem mudanças")
    gtfs.set_defaults(funcao=cmd_gtfs)

    gravar = sub.add_parser("gravar", help="grava capturas reais da API num arquivo .jsonl(.gz)")
    gravar.add_argument("--minutos", type=float, default=10)
    gravar.add_argument("--intervalo", type=float, default=30)
    gravar.add_argument("--saida", type=Path, default=Path("dados/gravacoes/posicoes.jsonl.gz"))
    gravar.set_defaults(funcao=cmd_gravar)

    resumo = sub.add_parser("resumo", help="mostra os números de uma tabela do lakehouse")
    resumo.add_argument("--tabela", default="bronze.posicoes")
    resumo.add_argument("--json", action="store_true")
    resumo.set_defaults(funcao=cmd_resumo)

    painel = sub.add_parser("painel", help="abre o painel web com o mapa ao vivo")
    painel.add_argument("--porta", type=int, default=config.inteiro("PAINEL_PORTA", 8501))
    painel.set_defaults(funcao=cmd_painel)

    perguntar = sub.add_parser(
        "perguntar", help="responde uma pergunta sobre a gold com um modelo de linguagem local"
    )
    perguntar.add_argument("pergunta", help='ex.: "Quais as 5 linhas mais lentas agora?"')
    perguntar.add_argument("--json", action="store_true")
    perguntar.set_defaults(funcao=cmd_perguntar)

    args = parser.parse_args(argv)
    args.funcao(args)


if __name__ == "__main__":
    main()
