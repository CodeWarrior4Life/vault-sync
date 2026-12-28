#!/usr/bin/env python3
"""mk.py SENDLIST CONTROLNOTE > far.sh : one-time server read after step A line 1. Numbers only."""
import sys,os,base64,json
P=[os.fsdecode(x.split(b"\t",3)[3]) for x in open(sys.argv[1],"rb").read().split(b"\0")[:-1] if x.count(b"\t")>=3]
C=sys.argv[2]; b=base64.b64encode(json.dumps(P).encode()).decode(); c=base64.b64encode(C.encode()).decode()
q=lambda s:"convert_from(decode('%s','hex'),'UTF8')"%s.encode("utf-8","surrogateescape").hex()
V=",".join("(%s,0)"%q(p) for p in P)+",(%s,1)"%q(C)
T=[("notes table","public.vault_notes","path"),("version table","public.vault_note_versions","path"),("search index, vault part","vector.chunks","note_path"),("second index table","vector.reference_chunk_windows","chunk_id")]
sql="".join("""\\echo %s: files met|rows|control rows
WITH v(p,k) AS MATERIALIZED (VALUES %s), n AS MATERIALIZED (SELECT %s x FROM %s),
m AS (SELECT p,k FROM n JOIN v ON n.x=v.p UNION ALL SELECT p,k FROM n JOIN v ON split_part(n.x,'#',1)=v.p WHERE n.x<>v.p)
SELECT count(DISTINCT p) FILTER (WHERE k=0), count(*) FILTER (WHERE k=0), count(*) FILTER (WHERE k=1) FROM m;
"""%(n,V,col,t) for n,t,col in T)
print(r'''#!/usr/bin/env bash
# TKT-dfbd1580 step A, what the server did with the files of line 1. READ-ONLY, numbers only. Streamed once over ssh.
set -u; export LC_ALL=C.UTF-8 PATH=/usr/local/bin:/usr/bin:/bin
renice -n 19 -p $$ >/dev/null 2>&1; ionice -c3 -p $$ 2>/dev/null
echo "BEGIN step_a_after files=%d $(date -u +%%FT%%TZ) load $(cut -d' ' -f1-3 /proc/loadavg)"
timeout 130 docker exec -i nexus timeout -k 2 120 nice -n 19 python3 -I - ${AFTER_DB:-} <<'PYEOF_AFTER' 2>/dev/null
import sqlite3,os,sys,json,base64,time
P=json.loads(base64.b64decode("%s")); C=base64.b64decode("%s").decode()
db=sys.argv[1] if len(sys.argv)>1 else os.path.join(os.environ.get("NEXUS_REFERENCES_DIR","/app/references"),"_graph.sqlite")
c=sqlite3.connect("file:"+db+"?mode=ro",uri=True,timeout=5); c.execute("PRAGMA query_only=1"); t=time.monotonic()
c.set_progress_handler(lambda: 1 if time.monotonic()-t>100 else 0,20000); bad=0
def rows(p):
    r=[]
    for q in (p,"vault:"+p): r+=[x[0] for x in c.execute("SELECT rowid FROM chunks WHERE id=?",(q,))]
    for pre in (p+"#","vault:"+p+"#"): r+=[x[0] for x in c.execute("SELECT rowid FROM chunks WHERE id>=? AND id<?",(pre,pre[:-1]+"$"))]
    return r
try:
    R=[rows(p) for p in P]; ids=[i for r in R for i in r]
    print("main search index: files met=%%d rows=%%d control rows=%%d"%%(sum(bool(r) for r in R),len(ids),len(rows(C))))
    print("vector jobs of these rows: %%d"%%sum(c.execute("SELECT count(*) FROM embed_queue WHERE chunk_rowid=?",(i,)).fetchone()[0] for i in ids))
    print("vector jobs, all, by state: "+" ".join("%%s=%%d"%%x for x in c.execute("SELECT state,count(*) FROM embed_queue GROUP BY state ORDER BY 1")))
except Exception as e: bad=1; print("INDEX READ FAILED "+type(e).__name__)
sys.exit(bad)
PYEOF_AFTER
A=$?
timeout 200 docker exec -i -e PGCONNECT_TIMEOUT=5 -e "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=45000 -c lock_timeout=2000 -c max_parallel_workers_per_gather=0" nexus-postgres timeout -k 2 190 psql -X -A -t -F '|' -q -v ON_ERROR_STOP=0 -v VERBOSITY=terse -U postgres -d nexus <<'SQLEOF_AFTER' 2>&1
%sSQLEOF_AFTER
B=$?; X=0; [ $A = 0 ] && [ $B = 0 ] || X=1
echo "END step_a_after a_rc=$A b_rc=$B $(date -u +%%FT%%TZ) exit=$X"
exit $X'''%(len(P),b,c,sql))
