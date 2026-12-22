from __future__ import annotations

import io
import zipfile

import httpx

from onibus import gtfs
from onibus.resumo import resumo

# Recorte do GTFS da SPTrans, com as mesmas aspas, BOM e campos vazios do arquivo real.
ARQUIVOS = {
    "routes.txt": (
        '\ufeff"route_id","agency_id","route_short_name","route_long_name","route_type",'
        '"route_color","route_text_color"\n'
        '"8000-10","1","8000-10","Term. Lapa - Pça. Ramos De Azevedo","3","509E2F","FFFFFF"\n'
        '"L1","1","L1","Linha de metrô","1","","FFFFFF"\n'
    ),
    "trips.txt": (
        '"route_id","service_id","trip_id","trip_headsign","direction_id","shape_id"\n'
        '"8000-10","USD","8000-10-0","Pça. Ramos De Azevedo","0","70236"\n'
        '"8000-10","USD","8000-10-1","Term. Lapa","1","70237"\n'
        '"L1","USD","L1-0","Centro","0",""\n'
    ),
    "stops.txt": (
        'stop_id,"stop_name","stop_desc",stop_lat,stop_lon\n'
        '18848,"Clínicas","",-23.554007,-46.671097\n'
    ),
    "shapes.txt": (
        '"shape_id","shape_pt_lat","shape_pt_lon","shape_pt_sequence","shape_dist_traveled"\n'
        '"70236","-23.520000","-46.700000","1","0"\n'
        '"70236","-23.530000","-46.690000","2",""\n'
    ),
    "frequencies.txt": (
        '"trip_id","start_time","end_time","headway_secs"\n'
        '"8000-10-0","04:00:00","04:59:00","900"\n'
        '"8000-10-0","24:00:00","24:59:00","1800"\n'
    ),
}


def _zip(arquivos: dict[str, str] = ARQUIVOS) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as arquivo:
        for nome, conteudo in arquivos.items():
            arquivo.writestr(nome, conteudo.encode("utf-8"))
    return buffer.getvalue()


def test_linhas_ligam_letreiro_e_sentido_da_api_ao_gtfs():
    linhas = gtfs.montar_tabelas(_zip())["linhas"].to_pylist()

    assert linhas[0] == {
        "letreiro": "8000-10",
        "sentido": 1,
        "trip_id": "8000-10-0",
        "nome": "Term. Lapa - Pça. Ramos De Azevedo",
        "destino": "Pça. Ramos De Azevedo",
        "modo": "onibus",
        "cor": "#509E2F",
        "shape_id": "70236",
        "servico": "USD",
    }
    assert (linhas[1]["sentido"], linhas[1]["trip_id"]) == (2, "8000-10-1")
    assert (linhas[2]["modo"], linhas[2]["cor"], linhas[2]["shape_id"]) == ("metro", None, None)


def test_caixa_trocada_do_gtfs_da_sptrans_e_corrigida():
    assert gtfs.corrigir_caixa("Jd. âNgela - Metrô Pça. Da áRvore") == (
        "Jd. Ângela - Metrô Pça. Da Árvore"
    )
    assert gtfs.corrigir_caixa("Term. áGua Espraiada") == "Term. Água Espraiada"
    # O que já está certo não muda: acento no meio da palavra, sigla, nulo.
    assert gtfs.corrigir_caixa("Jd. Guairacá - Metrô Tamanduateí") == (
        "Jd. Guairacá - Metrô Tamanduateí"
    )
    assert gtfs.corrigir_caixa("Cptm Itaim Paulista - CrUSP") == "Cptm Itaim Paulista - CrUSP"
    assert gtfs.corrigir_caixa(None) is None


def test_tipos_e_campos_vazios():
    tabelas = gtfs.montar_tabelas(_zip())

    assert tabelas["paradas"].to_pylist() == [
        {"parada_id": "18848", "nome": "Clínicas", "latitude": -23.554007, "longitude": -46.671097}
    ]
    trajeto = tabelas["trajetos"].to_pylist()
    assert trajeto[0]["sequencia"] == 1
    assert trajeto[1]["distancia_m"] is None
    # Horários do GTFS passam de 24h (viagens da madrugada): ficam como texto.
    assert tabelas["frequencias"]["inicio"].to_pylist() == ["04:00:00", "24:00:00"]
    assert tabelas["frequencias"]["intervalo_s"].to_pylist() == [900, 1800]


def test_carga_so_regrava_quando_o_arquivo_muda(catalogo):
    conteudo = _zip()

    assert gtfs.carregar(catalogo, conteudo) == {
        "paradas": 1,
        "trajetos": 2,
        "frequencias": 2,
        "linhas": 3,
    }
    assert gtfs.carregar(catalogo, conteudo) == {}
    assert gtfs.carregar(catalogo, conteudo, forcar=True)["linhas"] == 3

    linhas = catalogo.load_table("silver.linhas")
    assert resumo(linhas)["registros"] == 3  # a carga forçada substitui, não duplica
    assert linhas.properties[gtfs.PROPRIEDADE_SHA] == gtfs.sha_carregado(catalogo)

    novo = dict(ARQUIVOS)
    novo["stops.txt"] += '18849,"Vila Madalena","",-23.546498,-46.691141\n'
    assert gtfs.carregar(catalogo, _zip(novo))["paradas"] == 2


def test_baixar_segue_redirecionamento():
    def tratador(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/latest.zip":
            return httpx.Response(302, headers={"location": "https://arquivos.exemplo/gtfs.zip"})
        return httpx.Response(200, content=b"zip")

    url = "https://espelho.exemplo/latest.zip"
    assert gtfs.baixar(url, transporte=httpx.MockTransport(tratador)) == b"zip"
