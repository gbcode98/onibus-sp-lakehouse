select
    letreiro,
    sentido,
    trip_id,
    nome as nome_linha,
    destino,
    modo,
    cor,
    shape_id
from {{ source('silver', 'linhas') }}
