#!/usr/bin/env bash
# frame.sh against throwaway folders, no ssh. usage: test_frame.sh NEWDIR ONE_DISK_PY
set -u; T=$1; OD=$2; K=$(cd "$(dirname "$0")" && pwd); f=0; cd "$T" || exit 9
ok(){ if eval "$2"; then echo "ok   $1"; else echo "FAIL $1"; f=1; fi; }
mkdir -p "A b/docs" srv/Mainframe home; echo hello > "A b/docs/new one.pdf"; head -c 5000000 /dev/urandom > "A b/big.bin"
python3 -I "$OD" list "A b" 2>/dev/null > raw; tr '\0' '\n' < raw | grep -v '^END' | tr '\n' '\0' > l; S=$(sha256sum l | cut -c1-64)
export HOME=$T/home UP_OUT=$T/o UP_TO="bash -c" UP_FROM="bash -c" UP_DEST=$T/srv UP_ROOT="$T/A b" UP_HEALTH=-
F="bash $K/frame.sh"
ok "bad list sum" '! $F link dry r1 100 9 $T/l 00 >x && grep -q "nothing run" x'
ok "low floor" '! $F link dry r1 99 9 $T/l $S >x && grep -q "FLOOR UNDER" x'
ok "dry" '$F link dry r1 100 9 $T/l $S >x && grep -q "would_write=2/" x && grep -q "may_write=True" x && [ -z "$(ls srv/Mainframe)" ] && [ ! -e home/.step-a-r1-link.receipt ]'; cat x
ok "no name on screen" '! grep -q "new one" x'
ok "same line twice refused" '! $F link dry r1 100 9 $T/l $S >x && grep -q "OUTPUT EXISTS" x'
ok "write" '$F link write r1 100 9 $T/l $S >x && grep -q "written=2/" x && cmp "A b/big.bin" srv/Mainframe/big.bin && cmp "A b/docs/new one.pdf" "srv/Mainframe/docs/new one.pdf"'
ok "staging gone, receipt closed" '[ ! -e srv/.step-a-r1-link ] && [ "$(stat -c %a home/.step-a-r1-link.receipt)" = 600 ]'
rm srv/Mainframe/big.bin; UP_LIMIT=0.001 $F link write r2 100 9 $T/l $S >x; ok "time limit is told" '[ $? != 99 ] && grep -q "recv=124" x && [ ! -e srv/Mainframe/big.bin ]'
UP_FROM=false $F link write r3 100 9 $T/l $S >x; ok "dead source is told, nothing placed" 'grep -q "STREAM" x && [ ! -e srv/Mainframe/big.bin ] && [ ! -e srv/.step-a-r3-link ]'
[ $f = 0 ] && echo "ALL OK" || echo FAILURES; exit $f
