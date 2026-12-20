-- Passagens de cada ônibus pelo ponto de controle do seu trajeto.
-- Uma "visita" é uma sequência de posições dentro do raio; a passagem é o momento de
-- maior aproximação. Se o mesmo ônibus volta depois de 20 min, é outra passagem.
-- Incremental: recalcula as passagens da janela de reprocessamento. As posições começam
-- 30 min antes da janela, para a visita que estiver em andamento no início dela ficar inteira.
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'passagem_em'},
        properties={'partitioning': "ARRAY['day(passagem_em)']"},
    )
}}

with proximas as (
    select
        p.prefixo,
        p.letreiro,
        p.sentido,
        p.trip_id,
        p.shape_id,
        p.posicao_em,
        great_circle_distance(p.latitude, p.longitude, c.latitude, c.longitude) * 1e3
            as distancia_m
    from {{ ref('stg_posicoes') }} as p
    inner join {{ ref('int_pontos_controle') }} as c
        on p.shape_id = c.shape_id
    -- Pré-filtro barato antes da distância exata: 0,005° ≈ 550 m.
    where abs(p.latitude - c.latitude) < 0.005
      and abs(p.longitude - c.longitude) < 0.005
    {% if is_incremental() %}
      and p.posicao_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '30' minute
    {% endif %}
),

no_raio as (
    select *
    from proximas
    where distancia_m <= {{ var('raio_passagem_m') }}
),

marcadas as (
    select
        *,
        case
            when lag(posicao_em) over (partition by prefixo, shape_id order by posicao_em)
                > posicao_em - interval '20' minute
                then 0
            else 1
        end as nova_visita
    from no_raio
),

visitas as (
    select
        *,
        sum(nova_visita) over (
            partition by prefixo, shape_id order by posicao_em rows unbounded preceding
        ) as visita
    from marcadas
),

ordenadas as (
    select
        *,
        -- Empate na distância (mesma coordenada repetida): vale a posição mais antiga.
        row_number() over (
            partition by prefixo, shape_id, visita order by distancia_m, posicao_em
        ) as ordem,
        count(*) over (partition by prefixo, shape_id, visita) as posicoes_no_raio
    from visitas
)

select
    prefixo,
    letreiro,
    sentido,
    trip_id,
    shape_id,
    posicao_em as passagem_em,
    round(distancia_m, 1) as distancia_minima_m,
    posicoes_no_raio
from ordenadas
where ordem = 1
{% if is_incremental() %}
  and posicao_em >= {{ inicio_da_janela('passagem_em', this) }}
{% endif %}
