#!/bin/bash
# far.sh against one throwaway database, container without network, docker replaced by a shim. ~20 s
set -u; D=$(cd "$(dirname "$0")" && pwd); T=$(mktemp -d); N=vs3cdd-after-pg; cd $T
podman container exists $N && exit 4; trap 'podman rm -f $N >/dev/null 2>&1; rm -rf $T' EXIT
python3 - <<'P'
import sqlite3
open('l','wb').write(b"".join(b"1\t1\t1\t"+x.encode()+b"\0" for x in ("d/clean one.pdf","d/ind'exed.txt","d/é#x.png")))
c=sqlite3.connect('g.sqlite'); c.execute("CREATE TABLE chunks(id TEXT PRIMARY KEY,content TEXT)"); c.execute("CREATE TABLE embed_queue(chunk_rowid INTEGER PRIMARY KEY,state TEXT)")
c.executemany("INSERT INTO chunks VALUES(?,'')",[("d/ind'exed.txt",),("d/ind'exed.txt#1",),("d/ind'exed.txtx",),("n/control.md#chunk_0",),("z",)]); c.execute("INSERT INTO embed_queue VALUES(2,'pending')"); c.execute("INSERT INTO embed_queue VALUES(5,'failed')"); c.commit()
P
python3 $D/mk.py l n/control.md > far.sh
podman run -d --pull=never --name $N --network none --memory 1g -e POSTGRES_PASSWORD=test docker.io/pgvector/pgvector:pg16 >/dev/null || exit 6
for i in $(seq 40); do podman exec $N psql -U postgres -h 127.0.0.1 -c 'select 1' >/dev/null 2>&1 && break; sleep 1; done
podman exec -i $N psql -q -U postgres -c 'CREATE DATABASE nexus'; podman exec -i $N psql -q -U postgres -d nexus <<'S'
CREATE SCHEMA vector; CREATE TABLE vault_notes(path text); CREATE TABLE vault_note_versions(path text); CREATE TABLE vector.chunks(note_path text); CREATE TABLE vector.reference_chunk_windows(chunk_id text);
INSERT INTO vault_notes VALUES ('n/control.md'),('d/é#x.png'),('q'); INSERT INTO vector.chunks VALUES ('n/control.md'),('n/control.md'),('d/ind''exed.txt#chunk_1'),('d/ind''exed.txt#chunk_2');
S
cat > docker <<S
#!/bin/bash
if [[ " \$* " == *" nexus-postgres "* ]]; then exec podman exec -i $N psql -X -A -t -F '|' -q -U postgres -d nexus; else exec python3 -I - "\$AFTER_DB"; fi
S
chmod +x docker; sed -i "s#PATH=/usr/local/bin#PATH=$T:/usr/local/bin#" far.sh; AFTER_DB=$T/g.sqlite bash far.sh
echo "EXPECT index files 1 rows 2 control 1; jobs 1; all failed=1 pending=1; notes 1|1|1; version 0|0|0; vault index 1|2|2; second 0|0|0"
