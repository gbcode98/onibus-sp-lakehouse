{#-
  deslocamentos_em_operacao(): os trechos de int_deslocamentos que contam na velocidade,
  com `inicio_hora` e `posicao_local`. Usada por velocidade_linha_hora e
  velocidade_grade_hora. Ficam de fora:

  - Parada longa: mais de `parada_longa_min` minutos seguidos sem andar (cada trecho abaixo
    de `parada_kmh`). É o ônibus esperando a próxima viagem no fim da linha, ou na garagem;
    no semáforo e no ponto ele fica bem menos. Vista na API ao vivo: com essas esperas, linhas
    inteiras apareciam a menos de 1 km/h. A espera continua quando o ônibus troca de sentido no
    terminal: o trecho da troca não existe em int_deslocamentos, mas o seguinte começa até 5 min
    depois e a menos de 50 m. Fora disso, um buraco no GPS separa duas paradas.
  - Ônibus fora de operação na hora, naquela linha e sentido: andou menos de
    `minimo_andando_por_hora_m` em trechos a 5 km/h ou mais. Parado com o GPS ligado, o ruído
    dá trechos de 0,1 a 1 km/h e, de vez em quando, um salto que quebraria a parada longa em
    pedaços. É por viagem e sentido da API, e não só por ônibus: na API ao vivo, o ônibus que
    acabou de chegar e espera já no sentido de volta deixava a volta da linha a 0,6 km/h. Na
    linha circular, os dois sentidos da API são a mesma viagem do GTFS, e cada um conta à parte.

  Incremental: lê o dobro de `parada_longa_min` antes da janela. Uma parada cortada nesse
  limite já tem mais que `parada_longa_min` dentro do que foi lido (a folga cobre os buracos
  curtos que ela atravessa), então cada trecho da janela é classificado como no full refresh.
-#}
{% macro deslocamentos_em_operacao() %}
    {%- set parada_kmh = var('parada_kmh') -%}
    {%- set parada_longa_min = var('parada_longa_min') -%}
    with trechos as (
        select
            d.*,
            lag(d.posicao_em) over (partition by d.prefixo order by d.posicao_em)
                as fim_do_anterior_em,
            lag(d.latitude) over (partition by d.prefixo order by d.posicao_em)
                as latitude_do_anterior,
            lag(d.longitude) over (partition by d.prefixo order by d.posicao_em)
                as longitude_do_anterior
        from {{ ref('int_deslocamentos') }} as d
        {% if is_incremental() %}
            where d.posicao_em >= {{ inicio_da_janela('inicio_hora', this) }}
                - interval '{{ 2 * parada_longa_min }}' minute
        {% endif %}
    ),

    -- 1 = começa uma parada nova: o ônibus andou, ou o trecho não continua o anterior (nem
    -- emenda nele, nem começa pouco depois no mesmo lugar, como na troca de sentido).
    quebras as (
        select
            *,
            case
                when velocidade_kmh >= {{ parada_kmh }} then 1
                when posicao_anterior_em = fim_do_anterior_em then 0
                when date_diff('second', fim_do_anterior_em, posicao_anterior_em) <= 300
                    and great_circle_distance(
                        latitude_do_anterior, longitude_do_anterior, latitude, longitude
                    ) * 1e3 < 50 then 0
                else 1
            end as quebra
        from trechos
    ),

    paradas as (
        select
            *,
            sum(quebra) over (
                partition by prefixo order by posicao_em
                rows between unbounded preceding and current row
            ) as parada
        from quebras
    ),

    com_duracao as (
        select
            *,
            sum(case when velocidade_kmh < {{ parada_kmh }} then intervalo_s else 0 end) over (
                partition by prefixo, parada
            ) as segundos_parado_seguidos
        from paradas
    ),

    em_movimento as (
        select
            *,
            date_trunc('hour', posicao_em) as inicio_hora,
            posicao_em at time zone '{{ var("fuso") }}' as posicao_local
        from com_duracao
        where velocidade_plausivel
          and not (
              velocidade_kmh < {{ parada_kmh }}
              and segundos_parado_seguidos > {{ parada_longa_min }} * 60
          )
        {% if is_incremental() %}
          and posicao_em >= {{ inicio_da_janela('inicio_hora', this) }}
        {% endif %}
    ),

    com_operacao as (
        select
            *,
            sum(case when velocidade_kmh >= 5 then distancia_m else 0 end) over (
                partition by prefixo, trip_id, sentido, inicio_hora
            ) as metros_andando_na_hora
        from em_movimento
    )

    select * from com_operacao
    where metros_andando_na_hora >= {{ var('minimo_andando_por_hora_m') }}
{% endmacro %}
