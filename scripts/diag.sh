#!/usr/bin/env bash
# Samples DB pool pressure, outbox backlog and CPU every 5s. Usage: scripts/diag.sh [samples]
PG=$(docker ps -qf name=postgres | head -1)
for i in $(seq 1 "${1:-30}"); do
  echo "== $(date +%T)"
  for p in 8091 8092 8093 8094; do
    printf "hikari %s: " "$p"
    curl -s "localhost:$p/actuator/prometheus" | grep -E '^hikaricp_connections_(active|pending)\{' | sed -E 's/.*_(active|pending)\{.*\} /\1=/' | tr '\n' ' '
    echo
  done
  for d in orders inventory payments notifications; do
    echo "outbox backlog $d: $(docker exec -i "$PG" psql -U postgres -d "$d" -At -c 'SELECT count(*) FROM outbox WHERE published_at IS NULL' 2>&1 | head -1)"
  done
  docker stats --no-stream --format 'docker {{.Name}} cpu={{.CPUPerc}}'
  top -l 2 -n 6 -o cpu -stats pid,command,cpu | tail -7
  sleep 3
done
