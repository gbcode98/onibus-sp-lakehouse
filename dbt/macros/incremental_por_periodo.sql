{#-
  Reprocessamento por janela de tempo, usado pelos modelos incrementais.

  inicio_da_janela(coluna, relacao): início da hora em que começa o reprocessamento, ou
  seja, o maior valor de `coluna` já gravado menos `janela_reprocessamento_min`. Tabela
  vazia: desde o começo. A janela cobre as posições que chegam atrasadas (a silver aceita
  até 60 min de atraso). Como parte do que já está gravado, ela se ajusta sozinha quando
  uma execução falha: na seguinte, a janela começa onde a tabela parou.

  Estratégia "substituir_periodo": apaga da tabela tudo a partir do início do período
  recalculado (o menor `meta.coluna_periodo` do lote novo) e insere o lote. Ao contrário do
  MERGE, também some o grupo que deixou de existir no período. O lote tem de ser uma tabela
  temporária (views_enabled=false): uma view seria reavaliada depois do DELETE.
-#}
{% macro inicio_da_janela(coluna, relacao) -%}
    coalesce(
        date_trunc(
            'hour',
            (select max({{ coluna }}) from {{ relacao }})
                - interval '{{ var("janela_reprocessamento_min") }}' minute
        ),
        timestamp '1970-01-01 00:00:00 UTC'
    )
{%- endmacro %}


{% macro get_incremental_substituir_periodo_sql(arg_dict) %}
    {%- set coluna = (config.get('meta') or {}).get('coluna_periodo') -%}
    {%- if not coluna -%}
        {{ exceptions.raise_compiler_error("substituir_periodo precisa de meta.coluna_periodo") }}
    {%- endif -%}
    {%- if config.get('views_enabled', true) -%}
        {{ exceptions.raise_compiler_error("substituir_periodo precisa de views_enabled=false") }}
    {%- endif -%}
    {%- set alvo = arg_dict['target_relation'] -%}
    {%- set lote = arg_dict['temp_relation'] -%}
    {%- set colunas = get_quoted_csv(arg_dict['dest_columns'] | map(attribute='name')) -%}

    delete from {{ alvo }}
    where {{ coluna }} >= (select min({{ coluna }}) from {{ lote }});

    insert into {{ alvo }} ({{ colunas }})
    (
        select {{ colunas }}
        from {{ lote }}
    )
{% endmacro %}
