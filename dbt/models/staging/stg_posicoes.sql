-- Uma linha por veículo e horário de GPS. A silver já deduplica dentro da marca d'água
-- (10 min de captura); uma posição antiga publicada de novo depois disso (por exemplo, pelo
-- produtor reiniciado) chega duas vezes, e aqui fica a da primeira captura. O filtro de
-- posicao_em de quem lê a view passa pela janela (é coluna da partição dela) e continua
-- lendo só os dias pedidos.
select
    prefixo,
    posicao_em,
    capturado_em,
    defasagem_s,
    letreiro,
    sentido,
    codigo_linha,
    nome_linha,
    modo,
    trip_id,
    shape_id,
    linha_no_gtfs,
    latitude,
    longitude,
    processado_em
from (
    select
        *,
        row_number() over (
            partition by prefixo, posicao_em order by capturado_em, processado_em
        ) as ordem
    from {{ source('silver', 'posicoes') }}
)
where ordem = 1
