#!/usr/bin/env bash
# TKT-eff51d5d, READ-ONLY, counts only. Streamed once over ssh by login_frame.sh; nothing is copied to the host.
# A: six logging settings and the statement counters of the live database (read-only session, 30 s per statement).
# B: the container's own log, at most 168 h, through a parser that prints counts per hour and database user.
# Prints no statement parameter, no row, no address, no password.
set -u; export LC_ALL=C.UTF-8 PATH=/usr/local/bin:/usr/bin:/bin
renice -n 19 -p $$ >/dev/null 2>&1; ionice -c3 -p $$ 2>/dev/null
echo "BEGIN login_read $(date -u +%FT%TZ) load $(cut -d' ' -f1-3 /proc/loadavg)"
echo "== A database"
timeout 150 docker exec -i -e PGCONNECT_TIMEOUT=5 -e "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=30000 -c lock_timeout=2000" nexus-postgres timeout -k 2 140 psql -X -A -t -F '|' -q -v ON_ERROR_STOP=0 -U postgres -d nexus <<'SQLEOF_LOGIN' 2>&1
\echo L1 logging settings
SELECT name, setting FROM pg_settings WHERE name IN ('log_connections','log_disconnections','log_statement','log_min_duration_statement','log_line_prefix','logging_collector') ORDER BY 1;
\echo L2 table vault_subscribers: rows now|not revoked|deleted since counters began|counters began|server started
SELECT (SELECT count(*) FROM public.vault_subscribers), (SELECT count(*) FROM public.vault_subscribers WHERE revoked_at IS NULL),
 (SELECT n_tup_del FROM pg_stat_all_tables WHERE relid='public.vault_subscribers'::regclass),
 (SELECT stats_reset FROM pg_stat_database WHERE datname='nexus'), pg_postmaster_start_time();
\echo L3 statement counters: reset at|entries thrown out since|entries now
SELECT stats_reset, dealloc, (SELECT count(*) FROM pg_stat_statements) FROM pg_stat_statements_info;
\echo L4 statements that delete from vault_subscribers, any database: database|user|by host only|calls|rows
SELECT d.datname, r.rolname, s.query ~* 'where\s+host\s*(=|in\y)', sum(s.calls), sum(s.rows)
FROM pg_stat_statements s LEFT JOIN pg_roles r ON r.oid=s.userid LEFT JOIN pg_database d ON d.oid=s.dbid
WHERE s.query ~* '^\s*delete\s+from\s+(public\.)?vault_subscribers\y' GROUP BY 1,2,3 ORDER BY 1,2,3;
\echo L5 positive control, statements that touch vault_subscribers at all: entries|calls
SELECT count(*), coalesce(sum(calls),0) FROM pg_stat_statements WHERE query ~* '\yvault_subscribers\y';
\echo SQL-END
SQLEOF_LOGIN
A=$?
echo "== B log"
P=$(cat <<'PYEOF_LOGIN'
# READ-ONLY. TKT-eff51d5d. Reads the Postgres log on stdin, prints counts only: no statement, no address, no unknown name.
import re, sys, collections
KNOWN = {"nexus_admin", "nexus_app", "nexus_ro", "postgres", "nexus", "test", "root"}
TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d):(\d\d):\d\d(?:\.\d+)? (\S+)")
RULES = [("refused_password", re.compile(r'FATAL:\s+password authentication failed for user "([^"]*)"')),
         ("refused_other", re.compile(r'FATAL:\s+(?:role|database) "([^"]*)" does not exist|FATAL:\s+no pg_hba')),
         ("accepted", re.compile(r"LOG:\s+connection authorized: user=(\S+)")),
         ("received", re.compile(r"LOG:\s+connection received:"))]
hour = collections.Counter(); minute = collections.Counter(); first = last = zone = None; n = nots = other = deletes = 0
for raw in sys.stdin.buffer:
    s = raw.decode("utf-8", "replace"); n += 1; m = TS.match(s)
    if not m: nots += 1; continue
    h, mi, z = m.groups(); last = h + ":" + mi; first = first or last; zone = zone or (z if z.isalpha() else "?")
    if re.search(r"(statement|duration|execute)[^\n]*\bDELETE\s+FROM\b", s, re.I): deletes += 1
    for k, r in RULES:
        g = r.search(s)
        if not g: continue
        u = (g.group(1) if r.groups else None) or "-"
        if u != "-" and u not in KNOWN: u = "other"
        hour[(h, k, u)] += 1; minute[(h + ":" + mi, k, u)] += 1; break
print(f"LOG lines={n} without_time={nots} first={first} last={last} zone={zone} lines_showing_a_delete={deletes}")
print("LOG per hour: hour|kind|user|count")
for (h, k, u), c in sorted(hour.items()): print(f"{h}h|{k}|{u}|{c}")
print("LOG per minute, 2026-12-27 20:30 to 20:45: minute|kind|user|count")
for (m, k, u), c in sorted(minute.items()):
    if "2026-12-27 20:30" <= m <= "2026-12-27 20:45": print(f"{m}|{k}|{u}|{c}")
print("LOG-END")
PYEOF_LOGIN
)
timeout 240 docker logs --since 168h nexus-postgres 2>&1 | python3 -I -c "$P" 2>&1
B="${PIPESTATUS[*]}"
echo "END login_read sql $A log $B $(date -u +%FT%TZ)"
[ "$A" = 0 ] && [ "$B" = "0 0" ]
