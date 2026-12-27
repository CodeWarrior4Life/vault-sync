#!/usr/bin/env bash
# TKT-2b6125ff step 0, SERVER READ. READ-ONLY. Streamed once over ssh by srv_frame.sh; nothing is copied to the host.
# Part A database (read-only session, 60 s per statement, 180 s for S5), part B disk read of the server copy (11 known pairs, names
# only), part C the two mirror timers and the on/off value of one named setting. No file body, no key, no other env value.
set -u; export LC_ALL=C.UTF-8 PATH=/usr/local/bin:/usr/bin:/bin
renice -n 19 -p $$ >/dev/null 2>&1; ionice -c3 -p $$ 2>/dev/null
echo "BEGIN srv_read $(date -u +%FT%TZ) load $(cut -d' ' -f1-3 /proc/loadavg)"
echo "== A database"
timeout 500 docker exec -i -e PGCONNECT_TIMEOUT=5 -e "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=60000 -c lock_timeout=2000 -c max_parallel_workers_per_gather=0" nexus-postgres timeout -k 2 490 psql -X -A -t -F '|' -q -v ON_ERROR_STOP=0 -U postgres -d nexus <<'SQLEOF_2B61' 2>&1
\echo S1 server spelling counts per pair: pair|side|live md notes|other rows|chunk rows
WITH p(n,side,pre) AS (VALUES
 (1,'A','02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/'),
 (1,'B','02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/Research/'),
 (2,'A','02_Projects/Lattice/lattice-model-agency/Reviews/'),
 (2,'B','02_Projects/Lattice/lattice-model-agency/reviews/'),
 (3,'A','02_Projects/Lattice/Pitboss/Memory/_next_session_prompt.pitboss.md'),
 (3,'B','02_Projects/Lattice/Pitboss/Memory/_next_session_prompt.Pitboss.md'),
 (4,'A','02_Projects/Lattice/Pitboss/Memory/_session_summary.pitboss.md'),
 (4,'B','02_Projects/Lattice/Pitboss/Memory/_session_summary.Pitboss.md'),
 (5,'A','02_Projects/Protocols/reviews/'),
 (5,'B','02_Projects/Protocols/Reviews/'))
SELECT p.n, p.side,
 count(*) FILTER (WHERE v.path LIKE '%.md' AND v.path NOT LIKE '%#chunk\_%'),
 count(*) FILTER (WHERE v.path IS NOT NULL AND v.path NOT LIKE '%.md' AND v.path NOT LIKE '%#chunk\_%'),
 count(*) FILTER (WHERE v.path LIKE '%#chunk\_%')
FROM p LEFT JOIN public.vault_notes v ON starts_with(v.path, p.pre) GROUP BY 1,2 ORDER BY 1,2;
\echo S2 every folder on the server with more than one spelling (live md): spellings
WITH n AS (SELECT string_to_array(path,'/') a FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'),
 d AS (SELECT DISTINCT array_to_string(a[1:i],'/') f FROM n, generate_series(1, cardinality(a)-1) i)
SELECT string_agg(f,' <> ' ORDER BY f COLLATE "C") FROM d GROUP BY lower(f) HAVING count(*)>1 ORDER BY lower(f) COLLATE "C" LIMIT 60;
\echo S3 notes that differ only in case (0 expected, the index forbids it)
SELECT count(*) FROM (SELECT 1 FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%' GROUP BY lower(path) HAVING count(*)>1) x;
\echo S4 open delete records: all|with a live note at another spelling|of those in pairs 1 to 5
WITH t AS (SELECT DISTINCT path FROM public.vault_deleted_notes WHERE restored_at IS NULL),
 l AS (SELECT path, lower(path) lp FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'),
 h AS (SELECT t.path FROM t JOIN l ON l.lp=lower(t.path) AND l.path<>t.path
       WHERE NOT EXISTS (SELECT 1 FROM l l2 WHERE l2.path=t.path))
SELECT (SELECT count(*) FROM t), count(*),
 count(*) FILTER (WHERE lower(path) ~ '^02_projects/(passive income portfolio/trendybuys4u etsy automation/research/|lattice/lattice-model-agency/reviews/|lattice/pitboss/memory/_(next_session_prompt|session_summary)\.pitboss\.md$|protocols/reviews/)') FROM h;
\echo S6 other rows (not md, not canvas, not chunks): total|without change number|under _resources|under any _attachments
SELECT count(*), count(*) FILTER (WHERE change_seq IS NULL), count(*) FILTER (WHERE path LIKE '\_resources/%'), count(*) FILTER (WHERE path LIKE '%/\_attachments/%' OR path LIKE '\_attachments/%')
FROM public.vault_notes WHERE path NOT LIKE '%.md' AND path NOT LIKE '%.canvas' AND path NOT LIKE '%#chunk\_%';
\echo S7 blob lane tables: attachments|blobs|bytes
SELECT (SELECT count(*) FROM public.vault_attachments), count(*), coalesce(sum(size_bytes),0) FROM public.vault_blobs;
\echo S8 clients not revoked, no id and no host: position|mode|pull_attachments|fetch policy|version|seen in 24 h
SELECT row_number() OVER (ORDER BY materializer_mode, daemon_version, coalesce(last_event_at,'epoch'::timestamptz)), materializer_mode, pull_attachments, left(attachment_fetch_policy::text,160), coalesce(daemon_version,'none'), coalesce(last_event_at > now()-interval '24 hours', false)
FROM public.vault_subscribers WHERE revoked_at IS NULL ORDER BY 1;
\echo S5 mentions of the names that go, in live md notes: pair|top folders|notes|notes with a clickable link
SET statement_timeout=180000;
WITH v AS MATERIALIZED (SELECT path, body FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'
   AND body ~ 'Etsy Automation/Research/|lattice-model-agency/reviews/|_next_session_prompt\.Pitboss|_session_summary\.Pitboss|Protocols/Reviews/'),
 k(n,s) AS (VALUES (1,'TrendyBuys4u Etsy Automation/Research/'),(2,'lattice-model-agency/reviews/'),(3,'_next_session_prompt.Pitboss'),(4,'_session_summary.Pitboss'),(5,'Protocols/Reviews/'))
SELECT k.n, split_part(v.path,'/',1)||'/'||split_part(v.path,'/',2)||'/'||CASE WHEN split_part(v.path,'/',4)<>'' THEN split_part(v.path,'/',3) ELSE '-' END, count(*),
 count(*) FILTER (WHERE v.body ~ ('\[\[[^]|]*'||replace(k.s,'.','\.')))
FROM v JOIN k ON strpos(v.body,k.s)>0 GROUP BY 1,2 ORDER BY 1,3 DESC,2;
\echo SQL-END
SQLEOF_2B61
A=$?
echo "== B server copy"
timeout 120 python3 - /srv/vault/Mainframe <<'PYEOF_2B61' 2>&1
# READ-ONLY. TKT-2b6125ff step 0. usage: python3 - <vault root> [all]   (script on stdin)
# For each of the 11 known pairs: is spelling A (stays) and/or B (goes) on this disk, and how many files does each hold.
# Opens no file, follows no link, writes nothing. Prints pair numbers, never the names. "all" adds a names-only count of
# every case-only pair under the root (names of folders print, file pairs print as a count).
import os, sys, time
root = sys.argv[1]; full = len(sys.argv) > 2 and sys.argv[2] == "all"
P = "02_Projects/"; T = "Passive Income Portfolio/TrendyBuys4u Etsy Automation/"; M = P + "Lattice/Pitboss/Memory/"
N = P + "Operations/_attachments/Priscilla/name-index/2026-07-25 "; R = "_resources/"
PAIRS = [
 (1, P+T+"research", P+T+"Research"),
 (2, P+"Lattice/lattice-model-agency/Reviews", P+"Lattice/lattice-model-agency/reviews"),
 (3, M+"_next_session_prompt.pitboss.md", M+"_next_session_prompt.Pitboss.md"),
 (4, M+"_session_summary.pitboss.md", M+"_session_summary.Pitboss.md"),
 (5, P+"Protocols/reviews", P+"Protocols/Reviews"),
 (6, N+"COLLINS-MURLIN.png", N+"Collins-Murlin.png"),
 (7, N+"COLLINS-THEODORE.png", N+"Collins-Theodore.png"),
 (8, "_archive/nexus-sync-deleted/"+P+T+"research", "_archive/nexus-sync-deleted/"+P+T+"Research"),
 (9, R+"@FinanceLancelot - If everyone is selling U.S. Treasuries at fire sale prices, the U.S. will.resources", R+"@FinanceLancelot - If everyone is selling U.S. treasuries at fire sale prices, the U.S. will.resources"),
 (10, R+"@RakibulSha36928 - @grok @Bot কোন সঠিক উত্তর দিতেই পাচ্ছে না এমনকি অন্যান্য meta AI Google jiminai.resources", R+"@RakibulSha36928 - @grok @bot কোন সঠিক উত্তর দিতেই পাচ্ছে না এমনকি অন্যান্য meta AI Google jiminai.resources"),
 (11, R+"@paleochristcon - @CivilWarComing So raise taxes Correct.resources", R+"@paleochristcon - @CivilWarComing So raise taxes correct.resources"),
]
import unicodedata
nf = lambda s: unicodedata.normalize("NFC", s)
def files(p):
    if not os.path.isdir(p): return 1, int(p.endswith(".md"))
    n = m = 0
    for _, _, fs in os.walk(p):
        n += len(fs); m += sum(f.endswith(".md") for f in fs)
    return n, m
bad = 0
print("BEGIN disk_read", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
if not os.path.isdir(root): print("END disk_read root=missing exit=3"); sys.exit(3)
print("pair|A_stays|A_files|A_md|B_goes|B_files|B_md|other_spellings")
cache = {}
for i, a, b in PAIRS:
    d = os.path.join(root, os.path.dirname(a))
    try:
        if d not in cache: cache[d] = os.listdir(d)
    except OSError as e:
        print(f"{i}|parent unreadable: {type(e).__name__}"); bad += not isinstance(e, FileNotFoundError); continue
    an, bn = nf(os.path.basename(a)), nf(os.path.basename(b)); row = {"A": None, "B": None}; other = 0
    for e in cache[d]:
        x = nf(e)
        if x == an: row["A"] = files(os.path.join(d, e))
        elif x == bn: row["B"] = files(os.path.join(d, e))
        elif x.casefold() == an.casefold(): other += 1
    f = lambda v: f"yes|{v[0]}|{v[1]}" if v else "no|0|0"
    print(f"{i}|{f(row['A'])}|{f(row['B'])}|{other}")
if full:
    dp = fp = 0; t = time.time(); cut = False
    for base, ds, fs in os.walk(root):
        if time.time() - t > 480: cut = True; break
        for kind, names in (("d", ds), ("f", fs)):
            seen = {}
            for n in names: seen.setdefault(nf(n).casefold(), []).append(n)
            for v in seen.values():
                if len(v) > 1:
                    if kind == "d":
                        dp += 1
                        if dp <= 40: print("DIRPAIR|" + os.path.relpath(base, root) + "|" + " <> ".join(sorted(v)))
                    else: fp += 1
    print(f"ALL dir_pairs={dp} file_pairs={fp} cut_by_time={'yes' if cut else 'no'} secs={int(time.time()-t)}")
    bad += cut
print(f"END disk_read errors={bad} exit={1 if bad else 0}"); sys.exit(1 if bad else 0)
PYEOF_2B61
B=$?
echo "== C mirrors and setting"
export XDG_RUNTIME_DIR=/run/user/$(id -u)
C=0
for t in vault-binary-mirror vault-tree-mirror; do
  timeout 10 systemctl --user show "$t.timer" -p ActiveState -p UnitFileState -p LastTriggerUSec -p NextElapseUSecRealtime </dev/null | tr '\n' ' ' || C=1
  timeout 10 systemctl --user show "$t.service" -p Result -p ExecMainExitTimestamp </dev/null | tr '\n' ' ' || C=1
  echo "<- $t"
  timeout 10 systemctl --user show "$t.timer" -p TimersCalendar </dev/null | cut -c1-160
done
for c in nexus nexus-reconciler; do
  v=$(timeout 10 docker exec "$c" printenv NEXUS_BLOB_LANE_ENABLED </dev/null 2>/dev/null); r=$?
  case "$r:$v" in 1:) v=unset;; 0:1|0:0|0:true|0:false|0:on|0:off|0:) ;; *) v="other rc=$r"; C=1;; esac
  echo "setting blob lane in $c: ${v:-empty}"
done
X=0; [ $A = 0 ] && [ $B = 0 ] && [ $C = 0 ] || X=1
echo "END srv_read a_rc=$A b_rc=$B c_rc=$C $(date -u +%FT%TZ) exit=$X"
exit $X
