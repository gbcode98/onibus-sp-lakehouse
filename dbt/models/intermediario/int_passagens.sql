-- Passagens de cada ônibus pelo ponto de controle do seu trajeto.
--
-- Uma "visita" é o tempo em que o ônibus fica dentro do raio do ponto; a passagem é o
-- momento de maior aproximação. Se o mesmo ônibus volta depois de 20 min, é outra visita,
-- a não ser que ele não tenha sido visto em lugar nenhum nesse meio-tempo (até 2 h): aí o
-- GPS só ficou mudo com o ônibus parado no ponto, e ele não saiu dali.
-- O GPS manda uma posição a cada 30 s ou mais, e um ônibus rápido pode cruzar o raio entre
-- duas delas: por isso também conta o ponto do trecho entre duas posições seguidas que passa
-- mais perto do ponto de controle, com o momento interpolado.
--
-- A partida é a última vez que o ônibus esteve no início do traçado antes da passagem (até
-- 3 h antes). O GTFS planeja a frequência pela hora de partida, e é ela que a gold usa.
--
-- Salto de GPS: de vez em quando a API põe o ônibus, por uma posição só, num terminal da
-- linha (o início do traçado ou, na circular, o meio da volta, onde ela troca de sentido), a
-- quilômetros de onde ele está. Chegar ali e sair dali exigiria mais que a velocidade máxima:
-- essa posição não conta nem como passagem nem como partida.
--
-- Incremental: recalcula as passagens da janela de reprocessamento. As posições começam
-- 30 min antes da janela, para a visita em andamento no início dela ficar inteira. Uma
-- visita que continua uma já gravada antes da janela (ônibus parado perto do ponto por mais
-- tempo que isso, ou com o GPS mudo) não vira passagem nova, por mais horas que dure: as
-- posições do ônibus desde a passagem gravada mostram se ele saiu do raio. A passagem
-- anterior, para a partida, também pode estar gravada antes da janela.
{%- set raio = var('raio_passagem_m') %}
{{
    config(
        materialized='incremental',
        incremental_strategy='substituir_periodo',
        views_enabled=false,
        meta={'coluna_periodo': 'passagem_em'},
        on_schema_change='append_new_columns',
        properties={'partitioning': "ARRAY['day(passagem_em)']"},
        pre_hook=[
            "alter table if exists {{ this }} add column if not exists partida_em timestamp(6) with time zone",
            "alter table if exists {{ this }} add column if not exists visita_inicio_em timestamp(6) with time zone",
            "alter table if exists {{ this }} add column if not exists visita_fim_em timestamp(6) with time zone",
        ],
    )
}}

with
{%- if is_incremental() %}

-- Passagens já gravadas antes da janela, do último dia: a visita da janela pode continuar
-- uma delas, e a última é a passagem anterior do ônibus para a partida.
gravadas as (
    select prefixo, shape_id, passagem_em, visita_fim_em
    from {{ this }}
    where passagem_em < {{ inicio_da_janela('passagem_em', this) }}
      and passagem_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '1' day
),

ultimas_gravadas as (
    select prefixo, shape_id, max(passagem_em) as passagem_em
    from gravadas
    group by prefixo, shape_id
),
{%- endif %}

pontos as (
    select
        shape_id,
        latitude,
        longitude,
        latitude_inicio,
        longitude_inicio,
        111320 * cos(radians(latitude)) as metros_por_grau_lon
    from {{ ref('int_pontos_controle') }}
),

-- Velocidade para chegar a cada posição e para sair dela, pelas posições vizinhas do ônibus
-- na mesma linha. As duas acima da máxima: salto de GPS. Na mesma linha porque a API às vezes
-- mostra dois ônibus de mesmo prefixo, em linhas diferentes, um em cada consulta.
vizinhas as (
    select
        prefixo,
        letreiro,
        sentido,
        trip_id,
        shape_id,
        posicao_em,
        latitude,
        longitude,
        great_circle_distance(
            lag(latitude) over w, lag(longitude) over w, latitude, longitude
        ) * 1e3 * 3600
            / nullif(date_diff('millisecond', lag(posicao_em) over w, posicao_em), 0)
            as chegada_kmh,
        great_circle_distance(
            latitude, longitude, lead(latitude) over w, lead(longitude) over w
        ) * 1e3 * 3600
            / nullif(date_diff('millisecond', posicao_em, lead(posicao_em) over w), 0)
            as saida_kmh
    from {{ ref('stg_posicoes') }}
    {% if is_incremental() %}
    -- O início do traçado é procurado até 210 min antes da janela.
    where posicao_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '210' minute
    {% endif %}
    window w as (partition by prefixo, letreiro order by posicao_em)
),

-- vista_antes_em: quando foi a posição anterior do ônibus no mesmo traçado, perto do ponto
-- ou não (e onde, para saber se ela já estava no raio).
posicoes as (
    select
        prefixo,
        letreiro,
        sentido,
        trip_id,
        shape_id,
        posicao_em,
        latitude,
        longitude,
        lag(posicao_em) over a as vista_antes_em,
        lag(latitude) over a as latitude_antes,
        lag(longitude) over a as longitude_antes
    from vizinhas
    where not coalesce(
        chegada_kmh > {{ var('velocidade_maxima_kmh') }}
        and saida_kmh > {{ var('velocidade_maxima_kmh') }},
        false
    )
    window a as (partition by prefixo, shape_id order by posicao_em)
),

-- Posições perto do ponto de controle, em metros a partir dele (x para leste, y para o
-- norte). A 1 km do ponto, tratar a superfície como plana erra menos de 1 m.
perto as (
    select
        p.prefixo,
        p.letreiro,
        p.sentido,
        p.trip_id,
        p.shape_id,
        p.posicao_em,
        p.vista_antes_em,
        sqrt(
            power((p.longitude_antes - c.longitude) * c.metros_por_grau_lon, 2)
            + power((p.latitude_antes - c.latitude) * 110574, 2)
        ) <= {{ raio }} as antes_no_raio,
        (p.longitude - c.longitude) * c.metros_por_grau_lon as x,
        (p.latitude - c.latitude) * 110574 as y
    from posicoes as p
    inner join pontos as c
        on p.shape_id = c.shape_id
    -- Pré-filtro barato antes da conta: 0,01° ≈ 1,1 km, folga para o trecho que cruza o
    -- raio entre duas posições.
    where abs(p.latitude - c.latitude) < 0.01
      and abs(p.longitude - c.longitude) < 0.01
    {% if is_incremental() %}
      and p.posicao_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '30' minute
    {% endif %}
),

trechos as (
    select
        *,
        lag(posicao_em) over (partition by prefixo, shape_id order by posicao_em) as anterior_em,
        lag(x) over (partition by prefixo, shape_id order by posicao_em) as x0,
        lag(y) over (partition by prefixo, shape_id order by posicao_em) as y0
    from perto
),

-- Onde o trecho entre duas posições seguidas passa mais perto do ponto: a projeção do ponto
-- na reta (t = 0 na posição anterior, 1 na atual). Só trechos de até 5 min (mais que isso
-- esconde o caminho real) e com velocidade plausível (salto de GPS não é trecho).
projecoes as (
    select
        *,
        -(x0 * (x - x0) + y0 * (y - y0)) / ((x - x0) * (x - x0) + (y - y0) * (y - y0)) as t
    from trechos
    where anterior_em is not null
      and date_diff('second', anterior_em, posicao_em) between 1 and 300
      and (x - x0) * (x - x0) + (y - y0) * (y - y0) > 0
      and sqrt((x - x0) * (x - x0) + (y - y0) * (y - y0))
          / date_diff('millisecond', anterior_em, posicao_em) * 3600
          <= {{ var('velocidade_maxima_kmh') }}
),

candidatos as (
    -- A própria posição...
    select
        prefixo,
        letreiro,
        sentido,
        trip_id,
        shape_id,
        posicao_em as momento,
        vista_antes_em,
        antes_no_raio,
        sqrt(x * x + y * y) as distancia_m,
        true as na_amostra
    from perto
    union all
    -- ...e o ponto mais próximo no meio do trecho, quando não é uma das pontas.
    select
        prefixo,
        letreiro,
        sentido,
        trip_id,
        shape_id,
        date_add(
            'millisecond',
            cast(round(t * date_diff('millisecond', anterior_em, posicao_em)) as bigint),
            anterior_em
        ) as momento,
        anterior_em as vista_antes_em,
        false as antes_no_raio,
        sqrt(power(x0 + t * (x - x0), 2) + power(y0 + t * (y - y0), 2)) as distancia_m,
        false as na_amostra
    from projecoes
    where t > 0 and t < 1
),

no_raio as (
    select *
    from candidatos
    where distancia_m <= {{ raio }}
),

marcadas as (
    select
        *,
        case
            when lag(momento) over w > momento - interval '20' minute then 0
            -- Nenhuma posição do ônibus desde a anterior no raio: o GPS ficou mudo, mas o
            -- ônibus não saiu dali.
            when lag(momento) over w > momento - interval '2' hour
                and vista_antes_em <= lag(momento) over w
                then 0
            else 1
        end as nova_visita
    from no_raio
    window w as (partition by prefixo, shape_id order by momento)
),

visitas as (
    select
        *,
        sum(nova_visita) over (
            partition by prefixo, shape_id order by momento rows unbounded preceding
        ) as visita
    from marcadas
),

resumidas as (
    select
        *,
        -- Empate na distância (mesma coordenada repetida): vale o momento mais antigo.
        row_number() over (
            partition by prefixo, shape_id, visita order by distancia_m, momento
        ) as ordem,
        count_if(na_amostra) over (partition by prefixo, shape_id, visita) as posicoes_no_raio,
        min(momento) over (partition by prefixo, shape_id, visita) as visita_inicio_em,
        max(momento) over (partition by prefixo, shape_id, visita) as visita_fim_em,
        -- A última posição do ônibus antes da visita.
        first_value(vista_antes_em) over (
            partition by prefixo, shape_id, visita order by momento, vista_antes_em
        ) as vista_antes_da_visita,
        first_value(antes_no_raio) over (
            partition by prefixo, shape_id, visita order by momento, vista_antes_em
        ) as antes_da_visita_no_raio
    from visitas
),

passagens as (
    select
        prefixo,
        letreiro,
        sentido,
        trip_id,
        shape_id,
        momento as passagem_em,
        distancia_m,
        posicoes_no_raio,
        visita_inicio_em,
        visita_fim_em,
        vista_antes_da_visita,
        -- A visita começou antes das posições lidas: a posição anterior do ônibus, até 2 h
        -- antes, já estava no raio. Só acontece no incremental; do zero, ela seria da visita.
        coalesce(
            antes_da_visita_no_raio
            and vista_antes_da_visita > visita_inicio_em - interval '2' hour,
            false
        ) as continua_de_antes,
        lag(momento) over (partition by prefixo, shape_id order by momento)
            as passagem_anterior_em
    from resumidas
    where ordem = 1
),

anteriores as (
    select
        pa.*,
        {%- if is_incremental() %}
        -- A passagem anterior pode já estar gravada, de antes das posições lidas.
        case
            when pa.passagem_anterior_em is null then ug.passagem_em
            when ug.passagem_em is null then pa.passagem_anterior_em
            else greatest(pa.passagem_anterior_em, ug.passagem_em)
        end as anterior_em
        {%- else %}
        pa.passagem_anterior_em as anterior_em
        {%- endif %}
    from passagens as pa
    {%- if is_incremental() %}
    left join ultimas_gravadas as ug
        on ug.prefixo = pa.prefixo
       and ug.shape_id = pa.shape_id
    {%- endif %}
),

-- Posições no início do traçado: a última antes da passagem é a saída do ônibus de lá.
inicio as (
    select p.prefixo, p.shape_id, p.posicao_em
    from posicoes as p
    inner join pontos as c
        on p.shape_id = c.shape_id
    where abs(p.latitude - c.latitude_inicio) < 0.005
      and abs(p.longitude - c.longitude_inicio) < 0.005
      and great_circle_distance(p.latitude, p.longitude, c.latitude_inicio, c.longitude_inicio)
          * 1e3 <= {{ raio }}
    {% if is_incremental() %}
      and p.posicao_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '210' minute
    {% endif %}
),

com_partida as (
    select
        pa.prefixo,
        pa.letreiro,
        pa.sentido,
        pa.trip_id,
        pa.shape_id,
        pa.passagem_em,
        pa.distancia_m,
        pa.posicoes_no_raio,
        pa.visita_inicio_em,
        pa.visita_fim_em,
        pa.vista_antes_da_visita,
        pa.continua_de_antes,
        max(i.posicao_em) as partida_em
    from anteriores as pa
    -- Depois da passagem anterior do mesmo ônibus: numa linha circular, a saída da volta
    -- anterior não conta.
    left join inicio as i
        on i.prefixo = pa.prefixo
       and i.shape_id = pa.shape_id
       and i.posicao_em < pa.visita_inicio_em
       and i.posicao_em > pa.passagem_em - interval '3' hour
       and (pa.anterior_em is null or i.posicao_em > pa.anterior_em)
    group by
        pa.prefixo,
        pa.letreiro,
        pa.sentido,
        pa.trip_id,
        pa.shape_id,
        pa.passagem_em,
        pa.distancia_m,
        pa.posicoes_no_raio,
        pa.visita_inicio_em,
        pa.visita_fim_em,
        pa.vista_antes_da_visita,
        pa.continua_de_antes
)

{% if is_incremental() %}
,

-- Visita da janela que começou antes das posições lidas: ela continua a da última passagem
-- gravada se o ônibus não saiu do raio desde então. Vale a mesma regra das visitas, nas
-- posições dele do último dia: entre duas seguidas no raio, até 20 min, ou até 2 h sem
-- nenhuma posição em outro lugar (GPS mudo).
cortadas as (
    select c.prefixo, c.shape_id, c.visita_inicio_em, ug.passagem_em as gravada_em
    from com_partida as c
    inner join ultimas_gravadas as ug
        on ug.prefixo = c.prefixo
       and ug.shape_id = c.shape_id
    where c.continua_de_antes
),

caminho as (
    select
        k.prefixo,
        k.shape_id,
        k.visita_inicio_em,
        p.posicao_em,
        great_circle_distance(p.latitude, p.longitude, pc.latitude, pc.longitude) * 1e3
            <= {{ raio }} as no_raio
    from cortadas as k
    inner join {{ ref('stg_posicoes') }} as p
        on p.prefixo = k.prefixo
       and p.shape_id = k.shape_id
       and p.posicao_em > k.gravada_em
       and p.posicao_em < k.visita_inicio_em
    inner join pontos as pc
        on pc.shape_id = k.shape_id
    where p.posicao_em >= {{ inicio_da_janela('passagem_em', this) }} - interval '1' day
    union all
    -- As pontas: a passagem gravada e o começo da visita, as duas no raio.
    select prefixo, shape_id, visita_inicio_em, gravada_em, true from cortadas
    union all
    select prefixo, shape_id, visita_inicio_em, visita_inicio_em, true from cortadas
),

-- fora_ate: a última posição fora do raio até ali.
caminho_no_raio as (
    select
        *,
        lag(posicao_em) over (
            partition by prefixo, shape_id, visita_inicio_em order by posicao_em
        ) as anterior_no_raio_em
    from (
        select
            *,
            max(case when not no_raio then posicao_em end) over (
                partition by prefixo, shape_id, visita_inicio_em
                order by posicao_em
                rows unbounded preceding
            ) as fora_ate
        from caminho
    )
    where no_raio
),

continuadas as (
    select prefixo, shape_id, visita_inicio_em
    from caminho_no_raio
    group by prefixo, shape_id, visita_inicio_em
    having bool_and(
        anterior_no_raio_em is null
        or posicao_em <= anterior_no_raio_em + interval '20' minute
        or (
            posicao_em <= anterior_no_raio_em + interval '2' hour
            and coalesce(fora_ate <= anterior_no_raio_em, true)
        )
    )
)
{% endif %}

select
    c.prefixo,
    c.letreiro,
    c.sentido,
    c.trip_id,
    c.shape_id,
    c.passagem_em,
    round(c.distancia_m, 1) as distancia_minima_m,
    c.posicoes_no_raio,
    c.partida_em,
    c.visita_inicio_em,
    c.visita_fim_em
from com_partida as c
{% if is_incremental() %}
where c.passagem_em >= {{ inicio_da_janela('passagem_em', this) }}
  and not exists (
      select 1
      from gravadas as g
      where g.prefixo = c.prefixo
        and g.shape_id = c.shape_id
        and (
            g.visita_fim_em >= c.visita_inicio_em - interval '20' minute
            or (
                g.visita_fim_em >= c.visita_inicio_em - interval '2' hour
                and c.vista_antes_da_visita <= g.visita_fim_em
            )
        )
  )
  and not exists (
      select 1
      from continuadas as k
      where k.prefixo = c.prefixo
        and k.shape_id = c.shape_id
        and k.visita_inicio_em = c.visita_inicio_em
  )
{% endif %}
