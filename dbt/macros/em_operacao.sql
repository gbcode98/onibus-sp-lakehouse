{#-
  deslocamentos_em_operacao(): os trechos de int_deslocamentos que contam na velocidade,
  com `inicio_hora` e `posicao_local`. Usada por velocidade_linha_hora e
  velocidade_grade_hora. Ficam de fora:

  - Parada longa: mais de `parada_longa_min` minutos seguidos sem andar (cada trecho abaixo
    de `parada_kmh`). É o ônibus esperando a próxima viagem no fim da linha, ou na garagem;
    no semáforo e no ponto ele fica bem menos. Vista na API ao vivo: com essas esperas, linhas
    inteiras apareciam a menos de 1 km/h. Um buraco no GPS (trecho que não emenda no anterior)
    separa duas paradas.
  - Ônibus fora de operação na hora: andou menos de `minimo_andando_por_hora_m` em trechos a
    5 km/h ou mais. Parado com o GPS ligado, o ruído dá trechos de 0,1 a 1 km/h e, de vez em
    quando, um salto que quebraria a parada longa em pedaços.

  Incremental: lê `parada_longa_min` minutos antes da janela. Uma parada cortada nesse limite
  já tem mais que isso dentro do que foi lido, então cada trecho da janela é classificado
  como no full refresh.
-#}
{% macro deslocamentos_em_operacao() %}
    {%- set parada_kmh = var('parada_kmh') -%}
    {%- set parada_longa_min = var('parada_longa_min') -%}
    with trechos as (
        select
            d.*,
            -- 1 = começa uma parada nova: o ônibus andou, ou o trecho não emenda no anterior.
            case
                when d.velocidade_kmh >= {{ parada_kmh }} then 1
                when d.posicao_anterior_em is distinct from lag(d.posicao_em) over (
                    partition by d.prefixo order by d.posicao_em
                ) then 1
                else 0
            end as quebra
        from {{ ref('int_deslocamentos') }} as d
        {% if is_incremental() %}
            where d.posicao_em >= {{ inicio_da_janela('inicio_hora', this) }}
                - interval '{{ parada_longa_min }}' minute
        {% endif %}
    ),

    paradas as (
        select
            *,
            sum(quebra) over (
                partition by prefixo order by posicao_em
                rows between unbounded preceding and current row
            ) as parada
        from trechos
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
                partition by prefixo, inicio_hora
            ) as metros_andando_na_hora
        from em_movimento
    )

    select * from com_operacao
    where metros_andando_na_hora >= {{ var('minimo_andando_por_hora_m') }}
{% endmacro %}
