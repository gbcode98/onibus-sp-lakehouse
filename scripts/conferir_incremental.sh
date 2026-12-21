#!/usr/bin/env bash
# Confere que as tabelas incrementais do dbt, montadas execução a execução, ficaram iguais
# a uma reconstrução do zero (dbt build --full-refresh).
#
# 1. copia as tabelas como estão para o schema conferencia;
# 2. reconstrói todas com --full-refresh;
# 3. compara cópia e reconstrução linha a linha (EXCEPT ALL nos dois sentidos: uma linha
#    duplicada de um lado também conta como diferença) e o número de linhas.
#
# As medianas (approx_percentile) ficam de fora da comparação: são aproximadas e podem
# variar com a ordem em que o Trino lê os arquivos.
set -euo pipefail

TABELAS=(
  intermediario.int_deslocamentos
  intermediario.int_passagens
  gold.velocidade_linha_hora
  gold.velocidade_grade_hora
  gold.headway_linha_hora
  gold.qualidade_hora
)
APROXIMADAS="'velocidade_mediana_kmh', 'headway_mediano_min', 'defasagem_mediana_s'"

trino() {
  docker compose exec -T trino trino --catalog lakehouse --output-format TSV --execute "$1"
}

trino "CREATE SCHEMA IF NOT EXISTS conferencia"
for tabela in "${TABELAS[@]}"; do
  nome=${tabela#*.}
  trino "DROP TABLE IF EXISTS conferencia.$nome"
  trino "CREATE TABLE conferencia.$nome AS SELECT * FROM $tabela"
done

# Todas as tabelas comparadas precisam ser reconstruídas; a qualidade_hora não depende
# das intermediárias e entra pelo nome.
docker compose run --rm dbt build --full-refresh \
  --select int_deslocamentos+ int_passagens+ qualidade_hora

falhou=0
for tabela in "${TABELAS[@]}"; do
  schema=${tabela%.*}
  nome=${tabela#*.}
  colunas=$(trino "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ', ')
                   FROM information_schema.columns
                   WHERE table_schema = '$schema' AND table_name = '$nome'
                     AND column_name NOT IN ($APROXIMADAS)")
  incremental=$(trino "SELECT count(*) FROM conferencia.$nome")
  reconstruida=$(trino "SELECT count(*) FROM $tabela")
  so_incremental="SELECT $colunas FROM conferencia.$nome EXCEPT ALL SELECT $colunas FROM $tabela"
  so_reconstruida="SELECT $colunas FROM $tabela EXCEPT ALL SELECT $colunas FROM conferencia.$nome"
  diferentes=$(trino "SELECT count(*) FROM (($so_incremental) UNION ALL ($so_reconstruida))")
  echo "$tabela: $incremental linhas (incremental), $reconstruida (do zero), $diferentes diferentes"
  if [ "$reconstruida" -eq 0 ]; then
    echo "  ERRO: tabela vazia, a comparação não prova nada"
    falhou=1
  fi
  if [ "$incremental" -ne "$reconstruida" ]; then
    echo "  ERRO: número de linhas diferente"
    falhou=1
  fi
  if [ "$diferentes" -ne 0 ]; then
    echo "  ERRO: só no incremental:"
    trino "$so_incremental LIMIT 10"
    echo "  só na reconstrução:"
    trino "$so_reconstruida LIMIT 10"
    falhou=1
  fi
done
exit $falhou
