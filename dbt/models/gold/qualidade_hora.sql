-- Saúde dos dados por hora de captura: quanto chegou, quanto foi recusado e por quê.
with validas as (
    select
        cast(capturado_em at time zone '{{ var("fuso") }}' as date) as data,
        hour(capturado_em at time zone '{{ var("fuso") }}') as hora,
        count(*) as posicoes_validas,
        count_if(linha_no_gtfs) as com_gtfs,
        approx_percentile(defasagem_s, 0.5) as defasagem_mediana_s
    from {{ ref('stg_posicoes') }}
    group by 1, 2
),

rejeitadas as (
    select
        cast(capturado_em at time zone '{{ var("fuso") }}' as date) as data,
        hour(capturado_em at time zone '{{ var("fuso") }}') as hora,
        count(*) as posicoes_rejeitadas,
        {%- for motivo in var('motivos_rejeicao') %}
        count_if(motivo = '{{ motivo }}') as {{ motivo }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ ref('stg_rejeitadas') }}
    group by 1, 2
)

select
    coalesce(v.data, r.data) as data,
    coalesce(v.hora, r.hora) as hora,
    coalesce(v.posicoes_validas, 0) as posicoes_validas,
    coalesce(r.posicoes_rejeitadas, 0) as posicoes_rejeitadas,
    round(
        coalesce(r.posicoes_rejeitadas, 0) * 100e0
        / nullif(coalesce(v.posicoes_validas, 0) + coalesce(r.posicoes_rejeitadas, 0), 0),
        2
    ) as pct_rejeitadas,
    round(v.com_gtfs * 100e0 / nullif(v.posicoes_validas, 0), 1) as pct_com_gtfs,
    round(v.defasagem_mediana_s, 1) as defasagem_mediana_s,
    {%- for motivo in var('motivos_rejeicao') %}
    coalesce(r.{{ motivo }}, 0) as {{ motivo }}{{ "," if not loop.last }}
    {%- endfor %}
from validas as v
full outer join rejeitadas as r
    on v.data = r.data
   and v.hora = r.hora
