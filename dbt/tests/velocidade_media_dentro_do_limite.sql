-- Depois de descartar os saltos de GPS, nenhuma média por linha e hora pode passar do limite.
select *
from {{ ref('velocidade_linha_hora') }}
where velocidade_media_kmh < 0
   or velocidade_media_kmh > {{ var('velocidade_maxima_kmh') }}
