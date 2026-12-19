"""Configuração lida das variáveis de ambiente (veja .env.example)."""

from __future__ import annotations

import os


def texto(nome: str, padrao: str = "") -> str:
    return os.environ.get(nome, padrao).strip()


def inteiro(nome: str, padrao: int) -> int:
    valor = texto(nome)
    return int(valor) if valor else padrao


KAFKA_BROKERS = "KAFKA_BROKERS"
TOPICO = "TOPICO_POSICOES"
TOPICO_PADRAO = "onibus.posicoes"


def kafka_brokers() -> str:
    return texto(KAFKA_BROKERS, "localhost:19092")


def topico() -> str:
    return texto(TOPICO, TOPICO_PADRAO)
