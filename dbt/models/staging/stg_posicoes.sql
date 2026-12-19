select
    prefixo,
    posicao_em,
    capturado_em,
    defasagem_s,
    letreiro,
    sentido,
    codigo_linha,
    nome_linha,
    modo,
    trip_id,
    shape_id,
    linha_no_gtfs,
    latitude,
    longitude,
    processado_em
from {{ source('silver', 'posicoes') }}
