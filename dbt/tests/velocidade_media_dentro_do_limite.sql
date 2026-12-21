-- Depois de descartar os saltos de GPS, nenhuma média por linha e hora pode passar do limite.
select *
from {{ ref('velocidade_linha_hora') }}
where inicio_hora >= current_timestamp - interval '{{ var("dias_testados") }}' day
  and (
      velocidade_media_kmh < 0
      or velocidade_media_kmh > {{ var('velocidade_maxima_kmh') }}
  )
