"""O que o modelo de linguagem enxerga da gold: tabelas, colunas e o significado de cada uma.

É também a lista de tabelas que o validador aceita. O CI confere que as colunas daqui
existem de verdade na gold (``scripts/conferir_perguntas.py``).
"""

from __future__ import annotations

from dataclasses import dataclass

ESQUEMA = "gold"


@dataclass(frozen=True)
class Coluna:
    nome: str
    tipo: str
    descricao: str


@dataclass(frozen=True)
class Tabela:
    nome: str
    descricao: str
    colunas: tuple[Coluna, ...]


_LINHA = (
    Coluna("letreiro", "texto", "código da linha na SPTrans, ex.: '8000-10', '917H-10'"),
    Coluna("sentido", "inteiro", "1 = ida, 2 = volta"),
    Coluna("nome_linha", "texto", "nome da linha no GTFS, ex.: 'Term. Lapa - Pça. Ramos'"),
)
_HORA = (
    Coluna("data", "data", "dia, no horário de São Paulo"),
    Coluna("hora", "inteiro", "hora do dia (0 a 23), no horário de São Paulo"),
    Coluna(
        "inicio_hora",
        "timestamp com fuso",
        "início da hora em UTC; use para filtrar períodos recentes",
    ),
)

TABELAS: dict[str, Tabela] = {
    t.nome: t
    for t in (
        Tabela(
            "velocidade_linha_hora",
            "Velocidade dos ônibus por linha, sentido e hora.",
            (
                *_LINHA,
                *_HORA,
                Coluna("deslocamentos", "inteiro", "trechos entre duas posições seguidas"),
                Coluna("veiculos", "inteiro", "ônibus diferentes da linha e sentido na hora"),
                Coluna("km_percorridos", "decimal", "quilômetros rodados somando os ônibus"),
                Coluna("velocidade_media_kmh", "decimal", "velocidade média em km/h"),
                Coluna("velocidade_mediana_kmh", "decimal", "mediana das velocidades em km/h"),
                Coluna("pct_parado", "decimal", "% dos trechos abaixo de 5 km/h (0 a 100)"),
            ),
        ),
        Tabela(
            "velocidade_grade_hora",
            "Velocidade por região da cidade (células de cerca de 1 km) e hora, todas as "
            "linhas juntas.",
            (
                Coluna("latitude_celula", "decimal", "latitude do centro da célula"),
                Coluna("longitude_celula", "decimal", "longitude do centro da célula"),
                *_HORA,
                Coluna("deslocamentos", "inteiro", "trechos entre duas posições seguidas"),
                Coluna(
                    "veiculos",
                    "inteiro",
                    "ônibus diferentes que passaram na célula (o mesmo ônibus passa por "
                    "várias células: não some entre células)",
                ),
                Coluna("linhas", "inteiro", "linhas diferentes que passaram na célula"),
                Coluna("velocidade_media_kmh", "decimal", "velocidade média em km/h"),
                Coluna("pct_parado", "decimal", "% dos trechos abaixo de 5 km/h (0 a 100)"),
            ),
        ),
        Tabela(
            "headway_linha_hora",
            "Intervalo entre ônibus da mesma linha (headway) por linha, sentido e hora, "
            "comparado ao intervalo planejado pela SPTrans.",
            (
                *_LINHA,
                *_HORA,
                Coluna("intervalos", "inteiro", "intervalos medidos entre ônibus seguidos"),
                Coluna("headway_medio_min", "decimal", "intervalo médio observado, em minutos"),
                Coluna("headway_mediano_min", "decimal", "mediana do intervalo, em minutos"),
                Coluna("headway_planejado_min", "decimal", "intervalo planejado, em minutos"),
                Coluna(
                    "coeficiente_variacao",
                    "decimal",
                    "regularidade: perto de 0 = ônibus bem espaçados",
                ),
                Coluna("comboios", "inteiro", "intervalos menores que 1/4 do planejado"),
                Coluna("buracos", "inteiro", "intervalos maiores que o dobro do planejado"),
            ),
        ),
        Tabela(
            "qualidade_hora",
            "Saúde dos dados por hora: posições recebidas e recusadas. Cada motivo de recusa é "
            "uma coluna com a contagem daquela hora.",
            (
                *_HORA,
                Coluna("posicoes_validas", "inteiro", "posições aceitas"),
                Coluna("posicoes_rejeitadas", "inteiro", "posições recusadas"),
                Coluna("pct_rejeitadas", "decimal", "% de posições recusadas"),
                Coluna("pct_com_gtfs", "decimal", "% das válidas com a linha achada no GTFS"),
                Coluna(
                    "defasagem_mediana_s",
                    "decimal",
                    "atraso mediano entre a posição e a captura, em segundos",
                ),
                Coluna("json_invalido", "inteiro", "recusadas por JSON inválido"),
                Coluna("sem_prefixo", "inteiro", "recusadas sem o número do ônibus"),
                Coluna("sem_horario_da_posicao", "inteiro", "recusadas sem horário"),
                Coluna(
                    "coordenada_fora_da_regiao",
                    "inteiro",
                    "recusadas com coordenada fora da Grande São Paulo",
                ),
                Coluna("posicao_no_futuro", "inteiro", "recusadas com horário no futuro"),
                Coluna("posicao_desatualizada", "inteiro", "recusadas com posição antiga demais"),
            ),
        ),
    )
}


def descrever() -> str:
    """As tabelas em texto, para o prompt."""
    blocos = []
    for tabela in TABELAS.values():
        colunas = "\n".join(f"  - {c.nome} ({c.tipo}): {c.descricao}" for c in tabela.colunas)
        blocos.append(f"{ESQUEMA}.{tabela.nome}: {tabela.descricao}\n{colunas}")
    return "\n\n".join(blocos)
