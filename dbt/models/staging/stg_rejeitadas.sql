select
    motivo,
    prefixo,
    -- O timestamp da mensagem no Kafka é o horário da captura (definido pelo produtor).
    kafka_timestamp as capturado_em,
    processado_em
from {{ source('silver', 'posicoes_rejeitadas') }}
