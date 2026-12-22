-- Velocidade operacional por linha, sentido e hora (horário de São Paulo), só com os
-- ônibus em operação na hora (veja metros_andando_na_hora).
-- Incremental: cada execução recalcula só as horas da janela de reprocessamento e substitui
-- essas horas na tabela (macros/incremental_por_periodo.sql).
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'inicio_hora'},
        properties={'partitioning': "ARRAY['day(inicio_hora)']"},
    )
}}

with deslocamentos as (
    select
        d.*,
        date_trunc('hour', d.posicao_em) as inicio_hora,
        d.posicao_em at time zone '{{ var("fuso") }}' as posicao_local,
        -- Quanto o ônibus andou de verdade na hora (trechos a 5 km/h ou mais). Parado na
        -- garagem ou no terminal com o GPS ligado, o ruído dá trechos de 0,1 a 1 km/h, que
        -- puxariam a velocidade da linha para perto de zero: abaixo do mínimo, o ônibus
        -- está fora de operação e não entra.
        sum(case when d.velocidade_kmh >= 5 then d.distancia_m else 0 end) over (
            partition by d.prefixo, date_trunc('hour', d.posicao_em)
        ) as metros_andando_na_hora
    from {{ ref('int_deslocamentos') }} as d
    where d.velocidade_plausivel
    {% if is_incremental() %}
        and d.posicao_em >= {{ inicio_da_janela('inicio_hora', this) }}
    {% endif %}
)

select
    d.letreiro,
    d.sentido,
    l.nome_linha,
    cast(d.posicao_local as date) as data,
    hour(d.posicao_local) as hora,
    d.inicio_hora,
    count(*) as deslocamentos,
    count(distinct d.prefixo) as veiculos,
    round(sum(d.distancia_m) / 1e3, 2) as km_percorridos,
    -- Distância total / tempo total: um trecho longo pesa mais que um curto.
    round(sum(d.distancia_m) / sum(d.intervalo_s) * 3.6, 1) as velocidade_media_kmh,
    round(approx_percentile(d.velocidade_kmh, 0.5), 1) as velocidade_mediana_kmh,
    round(count_if(d.velocidade_kmh < 5) * 100e0 / count(*), 1) as pct_parado
from deslocamentos as d
left join {{ ref('stg_linhas') }} as l
    on d.trip_id = l.trip_id
where d.metros_andando_na_hora >= {{ var('minimo_andando_por_hora_m') }}
group by
    d.letreiro,
    d.sentido,
    l.nome_linha,
    cast(d.posicao_local as date),
    hour(d.posicao_local),
    d.inicio_hora
