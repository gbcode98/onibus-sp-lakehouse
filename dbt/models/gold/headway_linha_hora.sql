-- Intervalo entre ônibus (headway) observado no ponto de controle, comparado ao planejado
-- no GTFS. Comboio: intervalo menor que 1/4 do planejado (ônibus colados). Buraco: maior
-- que o dobro (passageiro esperando demais).
with passagens as (
    select
        p.*,
        p.passagem_em at time zone '{{ var("fuso") }}' as passagem_local,
        date_diff(
            'second',
            lag(p.passagem_em) over (partition by p.shape_id order by p.passagem_em),
            p.passagem_em
        ) as headway_s
    from {{ ref('int_passagens') }} as p
),

planejado as (
    select trip_id, hora, avg(intervalo_s) as headway_planejado_s
    from {{ ref('stg_frequencias') }}
    group by trip_id, hora
),

intervalos as (
    select
        p.letreiro,
        p.sentido,
        p.trip_id,
        cast(p.passagem_local as date) as data,
        hour(p.passagem_local) as hora,
        p.headway_s,
        pl.headway_planejado_s
    from passagens as p
    left join planejado as pl
        on p.trip_id = pl.trip_id
       and hour(p.passagem_local) = pl.hora
    -- Mais de 2 h sem ônibus é pausa de operação, não intervalo.
    where p.headway_s is not null
      and p.headway_s <= 7200
)

select
    i.letreiro,
    i.sentido,
    l.nome_linha,
    i.data,
    i.hora,
    count(*) as intervalos,
    round(avg(i.headway_s) / 60e0, 1) as headway_medio_min,
    round(approx_percentile(i.headway_s, 0.5) / 60e0, 1) as headway_mediano_min,
    round(max(i.headway_planejado_s) / 60e0, 1) as headway_planejado_min,
    -- Regularidade: desvio padrão / média. 0 = ônibus perfeitamente espaçados.
    round(stddev_samp(i.headway_s) / nullif(avg(i.headway_s), 0), 2) as coeficiente_variacao,
    count_if(i.headway_s < 0.25 * i.headway_planejado_s) as comboios,
    count_if(i.headway_s > 2 * i.headway_planejado_s) as buracos
from intervalos as i
left join {{ ref('stg_linhas') }} as l
    on i.trip_id = l.trip_id
group by i.letreiro, i.sentido, l.nome_linha, i.data, i.hora
