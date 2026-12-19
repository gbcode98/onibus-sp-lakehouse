select
    shape_id,
    sequencia,
    latitude,
    longitude,
    distancia_m
from {{ source('silver', 'trajetos') }}
where distancia_m is not null
