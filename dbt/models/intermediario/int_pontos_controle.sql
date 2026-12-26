-- Dois pontos por trajeto, tirados do traçado oficial (GTFS shapes):
-- * o ponto de controle, o mais próximo da metade da extensão, onde o intervalo entre
--   ônibus (headway) é medido;
-- * o início, de onde o ônibus parte. É a saída dele dali que diz a hora de partida.
-- Incremental por shape_id: um trajeto que sai do GTFS continua aqui, e as posições
-- antigas dele (ainda na janela de reprocessamento das passagens) não perdem o ponto. Um
-- `dbt build --full-refresh` também não recria a tabela: refeita só com o GTFS atual, ela
-- perderia os pontos dos trajetos antigos, e com eles as passagens que ainda estão na silver.
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='shape_id',
        full_refresh=false,
        on_schema_change='append_new_columns',
    )
}}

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
        ) as ordem_meio,
        row_number() over (partition by shape_id order by distancia_m) as ordem_inicio
    from trajetos
    where extensao_m > 0
)

select
    m.shape_id,
    m.latitude,
    m.longitude,
    m.distancia_m as distancia_do_inicio_m,
    m.extensao_m,
    i.latitude as latitude_inicio,
    i.longitude as longitude_inicio
from ordenados as m
inner join ordenados as i
    on m.shape_id = i.shape_id
   and i.ordem_inicio = 1
where m.ordem_meio = 1
