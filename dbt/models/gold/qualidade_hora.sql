-- Saúde dos dados por hora de captura: quanto chegou, quanto foi recusado e por quê.
-- Incremental: só as horas da janela de reprocessamento são recalculadas.
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'inicio_hora'},
        properties={'partitioning': "ARRAY['day(inicio_hora)']"},
    )
}}

with validas as (
    select
        date_trunc('hour', capturado_em) as inicio_hora,
        count(*) as posicoes_validas,
        count_if(linha_no_gtfs) as com_gtfs,
        approx_percentile(defasagem_s, 0.5) as defasagem_mediana_s
    from {{ ref('stg_posicoes') }}
    {% if is_incremental() %}
        where capturado_em >= {{ inicio_da_janela('inicio_hora', this) }}
    {% endif %}
    group by 1
),

rejeitadas as (
    select
        date_trunc('hour', capturado_em) as inicio_hora,
        count(*) as posicoes_rejeitadas,
        {%- for motivo in var('motivos_rejeicao') %}
        count_if(motivo = '{{ motivo }}') as {{ motivo }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ ref('stg_rejeitadas') }}
    {% if is_incremental() %}
        where capturado_em >= {{ inicio_da_janela('inicio_hora', this) }}
    {% endif %}
    group by 1
),

horas as (
    select
        coalesce(v.inicio_hora, r.inicio_hora) as inicio_hora,
        v.posicoes_validas,
        v.com_gtfs,
        v.defasagem_mediana_s,
        r.posicoes_rejeitadas,
        {%- for motivo in var('motivos_rejeicao') %}
        r.{{ motivo }}{{ "," if not loop.last }}
        {%- endfor %}
    from validas as v
    full outer join rejeitadas as r
        on v.inicio_hora = r.inicio_hora
)

select
    cast(inicio_hora at time zone '{{ var("fuso") }}' as date) as data,
    hour(inicio_hora at time zone '{{ var("fuso") }}') as hora,
    inicio_hora,
    coalesce(posicoes_validas, 0) as posicoes_validas,
    coalesce(posicoes_rejeitadas, 0) as posicoes_rejeitadas,
    round(
        coalesce(posicoes_rejeitadas, 0) * 100e0
        / nullif(coalesce(posicoes_validas, 0) + coalesce(posicoes_rejeitadas, 0), 0),
        2
    ) as pct_rejeitadas,
    round(com_gtfs * 100e0 / nullif(posicoes_validas, 0), 1) as pct_com_gtfs,
    round(defasagem_mediana_s, 1) as defasagem_mediana_s,
    {%- for motivo in var('motivos_rejeicao') %}
    coalesce({{ motivo }}, 0) as {{ motivo }}{{ "," if not loop.last }}
    {%- endfor %}
from horas
