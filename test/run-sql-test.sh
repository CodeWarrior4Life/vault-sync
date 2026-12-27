#!/usr/bin/env bash
# Runs q.sql against a throwaway loopback-free database (no published port, no network) and compares with expected.txt.
set -u; cd "$(dirname "$0")"; N=vs3cdd-2b61-sql
podman container exists $N && { echo "name in use, STOP"; exit 4; }
trap 'podman rm -f $N >/dev/null 2>&1; podman container exists $N && echo "container STILL THERE" || echo "container gone"' EXIT
podman run -d --pull=never --network none --name $N --memory 512m --memory-swap 512m --cpus 1 -e POSTGRES_PASSWORD=test -e POSTGRES_DB=nexus docker.io/pgvector/pgvector:pg16 >/dev/null || exit 6
k=0; for i in $(seq 40); do podman exec $N psql -U postgres -h 127.0.0.1 -d nexus -c 'select 1' >/dev/null 2>&1 && k=$((k+1)) || k=0; [ $k -ge 2 ] && break; sleep 1; done
podman exec -i $N psql -X -q -v ON_ERROR_STOP=1 -U postgres -d nexus < fixture.sql || exit 7
podman exec -i -e "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=60000" $N psql -X -A -t -F '|' -q -U postgres -d nexus < ../kit/q.sql > out.txt 2>&1
grep -vE '^(S[0-9] |SQL-END)' out.txt | diff - expected.txt && echo "SQL TEST PASS, errors $(grep -c ERROR out.txt)" || { echo "SQL TEST FAIL"; exit 1; }
