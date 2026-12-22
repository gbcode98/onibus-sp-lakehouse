-- Intervalo entre ônibus nunca é negativo. Zero acontece: dois ônibus passando juntos pelo
-- ponto de controle (comboio), visto com a API ao vivo; a média arredondada fica em 0,0 min.
select *
from {{ ref('headway_linha_hora') }}
where headway_medio_min < 0
  and inicio_hora >= current_timestamp - interval '{{ var("dias_testados") }}' day
