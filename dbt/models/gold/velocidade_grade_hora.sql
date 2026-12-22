-- Velocidade por região: grade de 0,01° (cerca de 1,1 km x 1 km) e hora.
-- Mostra onde o trânsito trava, independentemente da linha. Como em velocidade_linha_hora,
-- só entram os ônibus em operação na hora (senão a garagem vira a região mais lenta) e só
-- as horas da janela de reprocessamento são recalculadas.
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
    round(latitude, 2) as latitude_celula,
    round(longitude, 2) as longitude_celula,
    cast(posicao_local as date) as data,
    hour(posicao_local) as hora,
    inicio_hora,
    count(*) as deslocamentos,
    count(distinct prefixo) as veiculos,
    count(distinct letreiro) as linhas,
    round(sum(distancia_m) / sum(intervalo_s) * 3.6, 1) as velocidade_media_kmh,
    round(count_if(velocidade_kmh < 5) * 100e0 / count(*), 1) as pct_parado
from deslocamentos
where metros_andando_na_hora >= {{ var('minimo_andando_por_hora_m') }}
group by
    round(latitude, 2),
    round(longitude, 2),
    cast(posicao_local as date),
    hour(posicao_local),
    inicio_hora
