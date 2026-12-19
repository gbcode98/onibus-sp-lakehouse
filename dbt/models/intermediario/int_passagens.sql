-- Passagens de cada ônibus pelo ponto de controle do seu trajeto.
-- Uma "visita" é uma sequência de posições dentro do raio; a passagem é o momento de
-- maior aproximação. Se o mesmo ônibus volta depois de 20 min, é outra passagem.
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
    where p.posicao_em >= current_timestamp - interval '{{ var("dias_headway") }}' day
      -- Pré-filtro barato antes da distância exata: 0,005° ≈ 550 m.
      and abs(p.latitude - c.latitude) < 0.005
      and abs(p.longitude - c.longitude) < 0.005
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
)

select
    prefixo,
    letreiro,
    sentido,
    trip_id,
    shape_id,
    min_by(posicao_em, distancia_m) as passagem_em,
    round(min(distancia_m), 1) as distancia_minima_m,
    count(*) as posicoes_no_raio
from visitas
group by prefixo, letreiro, sentido, trip_id, shape_id, visita
