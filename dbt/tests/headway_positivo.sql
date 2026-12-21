-- Intervalo entre ônibus é sempre positivo.
select *
from {{ ref('headway_linha_hora') }}
where headway_medio_min <= 0
  and inicio_hora >= current_timestamp - interval '{{ var("dias_testados") }}' day
