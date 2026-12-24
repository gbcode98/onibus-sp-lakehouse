"""Tira os prints do README e o GIF do mapa a partir do painel no ar.

Roda no workflow "Imagens do painel", fora dos containers, com o Playwright (Chromium) e o
Pillow:

    python scripts/capturar_painel.py --url http://localhost:8501 --linha 8000-10 --saida imagens

Ordem: primeiro a cidade inteira (mapa e gráficos sem filtro), depois a linha escolhida
(mapa com o trajeto, diagrama espaço-tempo e os quadros do GIF) e, por último, uma pergunta
ao modelo, que fica fora da parte que se atualiza sozinha.
"""

import argparse
import time
from pathlib import Path

from PIL import Image
from playwright.sync_api import Locator, Page, sync_playwright

LARGURA = 1280
# Alto o bastante para a página inteira caber sem rolar: assim as coordenadas dos
# elementos valem para o print da página toda.
ALTURA = 6000
PERGUNTA = "Quais as 5 linhas mais lentas na última hora?"
# Esconde o cabeçalho do Streamlit (menu e botão de deploy), que fica por cima da página.
CSS = 'header[data-testid="stHeader"] { display: none !important; }'


def sem_repetidos(quadros: list[Image.Image]) -> list[Image.Image]:
    """Tira o quadro igual ao anterior: o mapa parado não precisa de dois quadros no GIF."""
    resultado = quadros[:1]
    for quadro in quadros[1:]:
        if quadro.tobytes() != resultado[-1].tobytes():
            resultado.append(quadro)
    return resultado


class Mapa:
    """Conta os pedidos em andamento ao mapa base da Carto (estilo, fontes e ladrilhos)."""

    def __init__(self, pagina: Page) -> None:
        self.pendentes: set = set()
        self.estilo_carregado = False
        pagina.on("request", self._comecou)
        pagina.on("requestfinished", self._terminou)
        pagina.on("requestfailed", self.pendentes.discard)

    def _comecou(self, pedido) -> None:
        if "cartocdn.com" in pedido.url:
            self.pendentes.add(pedido)

    def _terminou(self, pedido) -> None:
        self.pendentes.discard(pedido)
        if "cartocdn.com" in pedido.url and pedido.url.endswith("style.json"):
            self.estilo_carregado = True


def esperar_pronto(pagina: Page, mapa: Mapa, folga_ms: int = 2500) -> None:
    """Espera a atualização em andamento acabar e o mapa base e os gráficos desenharem.

    Durante uma execução, o Streamlit mostra o indicador "Running" e marca os elementos
    antigos com ``data-stale``, que ficam esmaecidos no print. O mapa base começa a
    carregar segundos depois da página (primeiro o estilo, depois os ladrilhos) e pede
    ladrilhos novos a cada mudança de centro ou de zoom: sem eles, o mapa sai em branco.
    """
    pagina.wait_for_function(
        """() => !document.querySelector('[data-testid="stStatusWidget"]')
                 && !document.querySelector('[data-stale="true"]')""",
        timeout=120_000,
        polling=250,
    )
    limite = time.monotonic() + 60
    while not mapa.estilo_carregado and time.monotonic() < limite:
        pagina.wait_for_timeout(250)
    quietos = 0
    while quietos < 4 and time.monotonic() < limite:  # 2 s seguidos sem pedido ao mapa
        pagina.wait_for_timeout(500)
        quietos = 0 if mapa.pendentes else quietos + 1
    pagina.wait_for_timeout(folga_ms)


def titulo(pagina: Page, texto: str) -> Locator:
    return pagina.get_by_role("heading", name=texto, exact=True)


def topo(elemento: Locator) -> float:
    caixa = elemento.bounding_box()
    if caixa is None:
        raise RuntimeError(f"elemento invisível: {elemento}")
    return caixa["y"]


def base(elemento: Locator) -> float:
    caixa = elemento.bounding_box()
    if caixa is None:
        raise RuntimeError(f"elemento invisível: {elemento}")
    return caixa["y"] + caixa["height"]


def recortar(pagina: Page, arquivo: Path, y0: float, y1: float, margem: int = 16) -> None:
    """Print da faixa vertical [y0, y1] da página, na largura do conteúdo mais a margem.

    O topo de um título já inclui o espaço acima dele: [título, próximo título] pega a
    seção inteira, sem pedaço da vizinha.
    """
    conteudo = pagina.locator('[data-testid="stMainBlockContainer"]').bounding_box()
    x0 = max(conteudo["x"] - margem, 0)
    largura = min(conteudo["width"] + 2 * margem, LARGURA - x0)
    pagina.screenshot(path=arquivo, clip={"x": x0, "y": y0, "width": largura, "height": y1 - y0})
    print(f"{arquivo.name}: {int(largura)}x{int(y1 - y0)}")


def escolher_linha(pagina: Page, linha: str) -> None:
    filtro = pagina.locator('[data-testid="stMultiSelect"]')
    filtro.locator("input").click()
    pagina.keyboard.type(linha)
    pagina.get_by_role("option", name=linha, exact=True).click()
    pagina.keyboard.press("Escape")
    # Fecha a lista de opções clicando fora dela, no título.
    pagina.locator("h1").first.click()


def capturar(
    url: str, linha: str, saida: Path, quadros: int, intervalo_s: int, canal: str | None
) -> None:
    saida.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        navegador = p.chromium.launch(channel=canal)
        pagina = navegador.new_page(
            viewport={"width": LARGURA, "height": ALTURA}, device_scale_factor=1
        )
        mapa_base = Mapa(pagina)
        pagina.goto(url)
        pagina.add_style_tag(content=CSS)
        titulo(pagina, "Saúde dos dados nas últimas 24 horas").wait_for(timeout=180_000)
        esperar_pronto(pagina, mapa_base)

        # 1. A cidade inteira: indicadores e mapa; gráficos da gold; saúde dos dados.
        h1 = pagina.locator("h1").first
        espaco_tempo = titulo(pagina, "Diagrama espaço-tempo")
        lentas = titulo(pagina, "Linhas mais lentas")
        saude = titulo(pagina, "Saúde dos dados nas últimas 24 horas")
        perguntas = titulo(pagina, "Pergunte aos dados")
        recortar(pagina, saida / "painel.png", topo(h1) - 16, topo(espaco_tempo))
        recortar(pagina, saida / "graficos.png", topo(lentas), topo(saude))
        divisoria = pagina.locator("hr").last  # entre a saúde dos dados e as perguntas
        recortar(pagina, saida / "saude.png", topo(saude), topo(divisoria) - 8)

        # 2. Uma linha: trajeto planejado, caminho de cada ônibus e diagrama espaço-tempo.
        escolher_linha(pagina, linha)
        pagina.get_by_text("Cada traço é um ônibus percorrendo").wait_for(timeout=120_000)
        esperar_pronto(pagina, mapa_base)
        filtros = pagina.locator('[data-testid="stMultiSelect"]')
        mapa = pagina.locator('[data-testid="stDeckGlJsonChart"]')
        recortar(pagina, saida / "linha.png", topo(filtros) - 16, topo(espaco_tempo))
        recortar(pagina, saida / "espaco-tempo.png", topo(espaco_tempo), topo(lentas))

        # 3. GIF: o mapa da linha a cada atualização automática do painel.
        legenda = pagina.get_by_text("Posição mais recente às")
        imagens = []
        for n in range(quadros):
            if n:
                time.sleep(intervalo_s)
                esperar_pronto(pagina, mapa_base)
            arquivo = saida / f"quadro-{n:02d}.png"
            recortar(pagina, arquivo, topo(legenda) - 4, base(mapa), margem=0)
            imagens.append(Image.open(arquivo).convert("RGB"))
        largura_gif = 960
        reduzidas = [
            img.resize((largura_gif, round(img.height * largura_gif / img.width)), Image.LANCZOS)
            for img in imagens
        ]
        # Todos os quadros com a mesma paleta: as cores do mapa não piscam entre eles.
        paleta = reduzidas[0].quantize(colors=255, method=Image.Quantize.MEDIANCUT)
        gif = sem_repetidos(
            [img.quantize(palette=paleta, dither=Image.Dither.NONE) for img in reduzidas]
        )
        gif[0].save(
            saida / "mapa.gif",
            save_all=True,
            append_images=gif[1:],
            duration=700,
            loop=0,
            optimize=True,
        )
        print(f"mapa.gif: {len(gif)} quadros diferentes de {len(imagens)}")

        # 4. Uma pergunta ao modelo local, com a tabela e o SQL abertos.
        pagina.get_by_role("button", name=PERGUNTA, exact=True).click()
        como = pagina.get_by_text("Como foi calculado", exact=True)
        como.wait_for(timeout=900_000)  # em CPU, o modelo leva alguns minutos
        como.click()
        sql = pagina.locator('[data-testid="stCode"]').last
        sql.wait_for()
        esperar_pronto(pagina, mapa_base)
        recortar(pagina, saida / "perguntas.png", topo(perguntas), base(sql) + 16)
        navegador.close()


def main() -> None:
    argumentos = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    argumentos.add_argument("--url", default="http://localhost:8501")
    argumentos.add_argument("--linha", required=True, help="letreiro, como 8000-10")
    argumentos.add_argument("--saida", type=Path, default=Path("imagens"))
    argumentos.add_argument("--quadros", type=int, default=12, help="quadros do GIF")
    argumentos.add_argument(
        "--intervalo",
        type=int,
        default=60,
        help="segundos entre os quadros do GIF (as posições do mapa mudam a cada minuto)",
    )
    argumentos.add_argument(
        "--canal", help='navegador instalado, como "chrome" (padrão: o Chromium do Playwright)'
    )
    a = argumentos.parse_args()
    capturar(a.url, a.linha, a.saida, a.quadros, a.intervalo, a.canal)


if __name__ == "__main__":
    main()
