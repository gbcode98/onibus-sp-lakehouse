-- Velocidade operacional por linha, sentido e hora (horário de São Paulo).
with deslocamentos as (
    select
        d.*,
        d.posicao_em at time zone '{{ var("fuso") }}' as posicao_local
    from {{ ref('int_deslocamentos') }} as d
    where d.velocidade_plausivel
)

select
    d.letreiro,
    d.sentido,
    l.nome_linha,
    cast(d.posicao_local as date) as data,
    hour(d.posicao_local) as hora,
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
group by d.letreiro, d.sentido, l.nome_linha, cast(d.posicao_local as date), hour(d.posicao_local)
