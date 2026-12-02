#!/usr/bin/env bash
# Situação de cada S1 na VM: estado do contêiner, o ZONES com que subiu e as
# últimas linhas do log (inclui o resumo periódico: quadros/s, publicadas,
# latência). Uso: bash nuvem/status.sh [linhas do log, padrão 4]
read -r -a DOCKER <<< "${DOCKER:-sudo docker}"
LINHAS="${1:-4}"
"${DOCKER[@]}" ps -a --filter name=s1- --format 'table {{.Names}}\t{{.Status}}'
for c in $("${DOCKER[@]}" ps -a --filter name=s1- --format '{{.Names}}'); do
  echo "== $c"
  "${DOCKER[@]}" logs "$c" 2>&1 | grep -m1 "ZONES " || true
  "${DOCKER[@]}" logs --tail "$LINHAS" "$c" 2>&1
done
echo "== CPU e memória"
"${DOCKER[@]}" stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' $("${DOCKER[@]}" ps --filter name=s1- --format '{{.Names}}') 2>/dev/null || true
