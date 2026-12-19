-- No GTFS da SPTrans cada janela de frequência ocupa uma hora cheia (04:00:00 a 04:59:00).
-- Horários de 24h em diante são a madrugada do dia seguinte.
select
    trip_id,
    cast(split_part(inicio, ':', 1) as integer) % 24 as hora,
    intervalo_s
from {{ source('silver', 'frequencias') }}
where intervalo_s > 0
