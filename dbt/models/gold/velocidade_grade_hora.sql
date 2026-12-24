-- Velocidade por região: grade de 0,01° (cerca de 1,1 km x 1 km) e hora.
-- Mostra onde o trânsito trava, independentemente da linha. Como em velocidade_linha_hora,
-- só entra o tempo em que o ônibus está rodando (senão o terminal e a garagem viram as
-- regiões mais lentas) e só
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
    -- Sem parada longa (fim de linha, garagem) e sem ônibus fora de operação: veja
    -- macros/em_operacao.sql.
    {{ deslocamentos_em_operacao() }}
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
group by
    round(latitude, 2),
    round(longitude, 2),
    cast(posicao_local as date),
    hour(posicao_local),
    inicio_hora
