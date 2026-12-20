-- Cada linha é o trecho que um ônibus percorreu entre duas posições seguidas de GPS.
-- Incremental: a cada execução, recalcula e substitui a janela de reprocessamento (mais
-- que o atraso máximo aceito pela silver, para incluir as posições que chegam atrasadas).
-- As posições começam 5 min antes da janela, para o primeiro trecho dela ter a anterior.
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'posicao_em'},
        on_schema_change='append_new_columns',
        properties={'partitioning': "ARRAY['day(posicao_em)']"},
    )
}}

with posicoes as (
    select prefixo, posicao_em, letreiro, sentido, trip_id, latitude, longitude
    from {{ ref('stg_posicoes') }}
    where linha_no_gtfs
    {% if is_incremental() %}
        and posicao_em >= {{ inicio_da_janela('posicao_em', this) }} - interval '5' minute
    {% endif %}
),

com_anterior as (
    select
        *,
        lag(posicao_em) over (partition by prefixo order by posicao_em) as posicao_anterior_em,
        lag(latitude) over (partition by prefixo order by posicao_em) as latitude_anterior,
        lag(longitude) over (partition by prefixo order by posicao_em) as longitude_anterior,
        lag(trip_id) over (partition by prefixo order by posicao_em) as trip_id_anterior
    from posicoes
),

medidas as (
    select
        prefixo,
        posicao_em,
        posicao_anterior_em,
        letreiro,
        sentido,
        trip_id,
        latitude,
        longitude,
        date_diff('millisecond', posicao_anterior_em, posicao_em) / 1e3 as intervalo_s,
        great_circle_distance(latitude_anterior, longitude_anterior, latitude, longitude)
            * 1e3 as distancia_m
    from com_anterior
    -- Mesmo veículo, mesma viagem; troca de linha ou de sentido não é deslocamento.
    where posicao_anterior_em is not null
      and trip_id_anterior = trip_id
)

select
    prefixo,
    posicao_em,
    posicao_anterior_em,
    letreiro,
    sentido,
    trip_id,
    latitude,
    longitude,
    intervalo_s,
    round(distancia_m, 1) as distancia_m,
    round(distancia_m / intervalo_s * 3.6, 2) as velocidade_kmh,
    distancia_m / intervalo_s * 3.6 <= {{ var('velocidade_maxima_kmh') }} as velocidade_plausivel
from medidas
-- Intervalos muito curtos amplificam o erro do GPS; muito longos escondem o trajeto real.
where intervalo_s between 10 and 300
{% if is_incremental() %}
  and posicao_em >= {{ inicio_da_janela('posicao_em', this) }}
{% endif %}
