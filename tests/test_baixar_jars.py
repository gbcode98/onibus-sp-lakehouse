"""Download dos jars do Spark: Maven Central, espelho do Google e novas tentativas."""

from __future__ import annotations

import importlib.util
import io
import urllib.error
import urllib.request
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).parents[1] / "docker" / "baixar_jars.py"
_spec = importlib.util.spec_from_file_location("baixar_jars", _SCRIPT)
baixar_jars = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(baixar_jars)

CAMINHO = "org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar"
CENTRAL = baixar_jars.MAVEN_CENTRAL + CAMINHO
ESPELHO = baixar_jars.ESPELHO + CAMINHO


def _erro(url: str, codigo: int, retry_after: str | None = None) -> urllib.error.HTTPError:
    cabecalhos = {"Retry-After": retry_after} if retry_after else {}
    return urllib.error.HTTPError(url, codigo, "erro", cabecalhos, None)


class Rede:
    """Imita ``urlopen``: cada fonte responde, em ordem, o que estiver na sua fila.

    Um ``int`` é um erro HTTP; ``bytes`` é o arquivo. A última resposta da fila se repete.
    """

    def __init__(self, respostas: dict[str, list]) -> None:
        self.respostas = respostas
        self.pedidos: list[str] = []

    def __call__(self, url: str, timeout: float):
        self.pedidos.append(url)
        fila = self.respostas[url]
        resposta = fila.pop(0) if len(fila) > 1 else fila[0]
        if isinstance(resposta, tuple):
            raise _erro(url, *resposta)
        if isinstance(resposta, int):
            raise _erro(url, resposta)
        return io.BytesIO(resposta)


@pytest.fixture
def esperas() -> list[float]:
    return []


def _baixar(monkeypatch, tmp_path, esperas, respostas) -> Rede:
    rede = Rede(respostas)
    monkeypatch.setattr(urllib.request, "urlopen", rede)
    baixar_jars.baixar(CENTRAL, str(tmp_path), dormir=esperas.append)
    return rede


def test_endereco_do_maven_central_tem_o_espelho_como_segunda_fonte():
    assert baixar_jars.fontes(CENTRAL) == [CENTRAL, ESPELHO]
    assert baixar_jars.fontes("https://exemplo.org/a.jar") == ["https://exemplo.org/a.jar"]


def test_central_responde_e_o_espelho_nem_e_procurado(monkeypatch, tmp_path, esperas):
    rede = _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [b"jar"], ESPELHO: [b"outro"]})
    assert rede.pedidos == [CENTRAL]
    assert (tmp_path / "kafka-clients-3.9.1.jar").read_bytes() == b"jar"
    assert esperas == []


def test_429_no_central_vai_ao_espelho_na_mesma_tentativa_sem_esperar(
    monkeypatch, tmp_path, esperas
):
    rede = _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [429], ESPELHO: [b"jar"]})
    assert rede.pedidos == [CENTRAL, ESPELHO]
    assert (tmp_path / "kafka-clients-3.9.1.jar").read_bytes() == b"jar"
    assert esperas == []


def test_as_duas_fontes_falham_espera_e_tenta_de_novo(monkeypatch, tmp_path, esperas):
    rede = _baixar(
        monkeypatch, tmp_path, esperas, {CENTRAL: [429, 503, b"jar"], ESPELHO: [503, 429]}
    )
    assert rede.pedidos == [CENTRAL, ESPELHO, CENTRAL, ESPELHO, CENTRAL]
    assert esperas == [5, 10]


def test_retry_after_maior_que_a_espera_e_respeitado(monkeypatch, tmp_path, esperas):
    _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [(429, "30"), b"jar"], ESPELHO: [503]})
    assert esperas == [30]


def test_404_numa_fonte_tira_so_ela_das_proximas_tentativas(monkeypatch, tmp_path, esperas):
    rede = _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [404], ESPELHO: [503, b"jar"]})
    assert rede.pedidos == [CENTRAL, ESPELHO, ESPELHO]
    assert esperas == [5]


def test_404_nas_duas_fontes_desiste_sem_esperar(monkeypatch, tmp_path, esperas):
    with pytest.raises(urllib.error.HTTPError) as erro:
        _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [404], ESPELHO: [404]})
    assert erro.value.code == 404
    assert esperas == []


def test_falhas_passageiras_ate_o_fim_desistem_depois_da_ultima_tentativa(
    monkeypatch, tmp_path, esperas
):
    with pytest.raises(urllib.error.HTTPError) as erro:
        _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [503], ESPELHO: [429]})
    assert erro.value.code == 429
    assert esperas == [5, 10, 20, 40, 80, 120, 120]


def test_central_passageiro_e_espelho_404_tambem_desiste_no_fim(monkeypatch, tmp_path, esperas):
    # Sem arquivo e sem erro seria o pior caso: o build seguiria sem o jar.
    with pytest.raises(urllib.error.HTTPError) as erro:
        _baixar(monkeypatch, tmp_path, esperas, {CENTRAL: [429], ESPELHO: [404]})
    assert erro.value.code == 429
    assert len(esperas) == baixar_jars.TENTATIVAS - 1
    assert not (tmp_path / "kafka-clients-3.9.1.jar").exists()
