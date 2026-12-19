-- Velocidade por região: grade de 0,01° (cerca de 1,1 km x 1 km) e hora.
-- Mostra onde o trânsito trava, independentemente da linha.
with deslocamentos as (
    select
        d.*,
        d.posicao_em at time zone '{{ var("fuso") }}' as posicao_local
    from {{ ref('int_deslocamentos') }} as d
    where d.velocidade_plausivel
)

select
    round(latitude, 2) as latitude_celula,
    round(longitude, 2) as longitude_celula,
    cast(posicao_local as date) as data,
    hour(posicao_local) as hora,
    count(*) as deslocamentos,
    count(distinct prefixo) as veiculos,
    count(distinct letreiro) as linhas,
    round(sum(distancia_m) / sum(intervalo_s) * 3.6, 1) as velocidade_media_kmh,
    round(count_if(velocidade_kmh < 5) * 100e0 / count(*), 1) as pct_parado
from deslocamentos
group by
    round(latitude, 2),
    round(longitude, 2),
    cast(posicao_local as date),
    hour(posicao_local)
