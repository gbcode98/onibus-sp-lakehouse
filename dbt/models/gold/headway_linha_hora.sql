-- Intervalo entre ônibus (headway) observado no ponto de controle, comparado ao planejado
-- no GTFS. Comboio: intervalo menor que 1/4 do planejado (ônibus colados). Buraco: maior
-- que o dobro (passageiro esperando demais).
-- O planejado é o da hora em que o ônibus partiu do início do traçado, porque é assim que o
-- GTFS define a frequência. Sem a partida observada, vale a hora da passagem.
-- O sentido é o da viagem no GTFS, não o da API: numa linha circular a API troca de
-- sentido no meio da volta, perto do ponto de controle, mas é uma viagem só.
-- Incremental: só as horas da janela de reprocessamento são recalculadas. As passagens
-- começam 2 h antes da janela, para a primeira passagem dela ter a anterior.
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'inicio_hora'},
        properties={'partitioning': "ARRAY['day(inicio_hora)']"},
    )
}}

with passagens as (
    select
        p.*,
        date_trunc('hour', p.passagem_em) as inicio_hora,
        p.passagem_em at time zone '{{ var("fuso") }}' as passagem_local,
        coalesce(p.partida_em, p.passagem_em) at time zone '{{ var("fuso") }}' as partida_local,
        date_diff(
            'second',
            lag(p.passagem_em) over (partition by p.shape_id order by p.passagem_em),
            p.passagem_em
        ) as headway_s
    from {{ ref('int_passagens') }} as p
    {% if is_incremental() %}
        where p.passagem_em >= {{ inicio_da_janela('inicio_hora', this) }} - interval '2' hour
    {% endif %}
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
        p.inicio_hora,
        p.headway_s,
        pl.headway_planejado_s
    from passagens as p
    left join planejado as pl
        on p.trip_id = pl.trip_id
       and hour(p.partida_local) = pl.hora
    -- Mais de 2 h sem ônibus é pausa de operação, não intervalo.
    where p.headway_s is not null
      and p.headway_s <= 7200
    {% if is_incremental() %}
      and p.passagem_em >= {{ inicio_da_janela('inicio_hora', this) }}
    {% endif %}
)

select
    i.letreiro,
    coalesce(l.sentido, i.sentido) as sentido,
    l.nome_linha,
    i.data,
    i.hora,
    i.inicio_hora,
    count(*) as intervalos,
    round(avg(i.headway_s) / 60e0, 1) as headway_medio_min,
    round(approx_percentile(i.headway_s, 0.5) / 60e0, 1) as headway_mediano_min,
    -- Média: na virada da faixa horária, ônibus da mesma hora partiram com planos diferentes.
    round(avg(i.headway_planejado_s) / 60e0, 1) as headway_planejado_min,
    -- Regularidade: desvio padrão / média. 0 = ônibus perfeitamente espaçados.
    round(stddev_samp(i.headway_s) / nullif(avg(i.headway_s), 0), 2) as coeficiente_variacao,
    -- Sem planejado na hora, comboio e buraco ficam sem dado, e não zero (linha "regular").
    case
        when count(i.headway_planejado_s) > 0
            then count_if(i.headway_s < 0.25 * i.headway_planejado_s)
    end as comboios,
    case
        when count(i.headway_planejado_s) > 0
            then count_if(i.headway_s > 2 * i.headway_planejado_s)
    end as buracos
from intervalos as i
left join {{ ref('stg_linhas') }} as l
    on i.trip_id = l.trip_id
group by i.letreiro, coalesce(l.sentido, i.sentido), l.nome_linha, i.data, i.hora, i.inicio_hora
