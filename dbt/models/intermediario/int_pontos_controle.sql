-- Um ponto de controle por trajeto: o ponto do traçado oficial mais próximo da metade
-- da extensão. É onde o intervalo entre ônibus (headway) é medido.
with trajetos as (
    select
        shape_id,
        latitude,
        longitude,
        distancia_m,
        max(distancia_m) over (partition by shape_id) as extensao_m
    from {{ ref('stg_trajetos') }}
),

ordenados as (
    select
        *,
        row_number() over (
            partition by shape_id order by abs(distancia_m - extensao_m / 2), distancia_m
        ) as ordem
    from trajetos
    where extensao_m > 0
)

select shape_id, latitude, longitude, distancia_m as distancia_do_inicio_m, extensao_m
from ordenados
where ordem = 1
