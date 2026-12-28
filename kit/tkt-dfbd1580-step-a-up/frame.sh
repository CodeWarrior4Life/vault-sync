#!/usr/bin/env bash
# TKT-dfbd1580 step A, small run. Typed on link, once per SRC and MODE. No retry inside.
#   frame.sh SRC dry|write RUN FLOOR_GIB MAX_GIB LIST LISTSUM     SRC = link | icarus | trinity
# up.py and the list travel inside the ssh streams; nothing is installed on any host.
# File names never reach the screen: they stay in LIST and in the receipt on the server (0600).
set -u -o pipefail; umask 077
cd "$(dirname "$0")" || exit 9
W=6141b7d92eec3467b101984a0472d050457c8988cfad6b01f68b1ed16af5e82d
no(){ echo "== FRAME $1, nothing run"; exit 9; }
[ $# = 7 ] || no "WRONG ARGUMENTS"
SRC=$1 MODE=$2 RUN=$3 FLOOR=$4 MAX=$5 LIST=$6 SUM=$7
case $MODE in dry|write) ;; *) no "BAD MODE";; esac
[[ $RUN =~ ^[a-z0-9]{1,12}$ && $FLOOR =~ ^[0-9]{1,5}$ && $MAX =~ ^[0-9]{1,3}$ ]] || no "BAD NUMBER"
[ "$FLOOR" -ge 100 ] || no "FLOOR UNDER 100 GiB"
[ "$(sha256sum up.py | cut -c1-64)" = "$W" ] || no "SUM MISMATCH up.py"
[ "$(sha256sum "$LIST" | cut -c1-64)" = "$SUM" ] || no "SUM MISMATCH list"
S="ssh -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=15 -o ServerAliveCountMax=4"
HEALTH=${UP_HEALTH:-http://localhost:5555/api/health}; DEST=${UP_DEST:-/srv/vault}; TO=${UP_TO:-$S cypher}
case $SRC in
  link) FROM=${UP_FROM:-bash -c}; ROOT='$(readlink -f ~/vaults/Mainframe)'; NICE='nice -n 19 ionice -c 3';;
  icarus) FROM=${UP_FROM:-$S icarus}; ROOT='$(readlink -f ~/vaults/Mainframe)'; NICE='nice -n 19 ionice -c 3';;
  trinity) FROM=${UP_FROM:-$S trinity}; ROOT=/Users/cyril/Vaults/Mainframe; NICE='nice -n 19';;
  *) no "BAD SRC";;
esac
ROOT=${UP_ROOT:-$ROOT}
O="${UP_OUT:-$HOME/.cache/vault-sync-3cdd97b1/stepa}"; mkdir -p "$O"; L="$O/$RUN.$SRC.$MODE"
[ ! -e "$L.send" ] && [ ! -e "$L.recv" ] || no "OUTPUT EXISTS"
N=$(stat -c %s up.py)
# reads exactly N bytes of code from stdin, checks the sum, leaves the rest of stdin to it
B="import sys,hashlib;b=sys.stdin.buffer.read($N);hashlib.sha256(b).hexdigest()==\"$W\" or sys.exit(\"END CODE SUM MISMATCH\");exec(compile(b,\"up\",\"exec\"))"
[ -z "${UP_FROM:-}${UP_TO:-}${UP_DEST:-}${UP_ROOT:-}${UP_OUT:-}${UP_LIMIT:-}${UP_HEALTH:-}" ] || echo "== TEST SETTINGS IN USE, not a real run"
echo "== FRAME start $(date -u +%FT%TZ) src=$SRC mode=$MODE run=$RUN floor=$FLOOR max=$MAX"
{ cat up.py; cat up.py "$LIST" | $FROM "$NICE python3 -I -c '$B' send \"$ROOT\"" 2> "$L.send"; } |
  timeout "${UP_LIMIT:-3000}" $TO "nice -n 19 ionice -c 3 python3 -I -c '$B' recv $DEST/Mainframe $DEST/.step-a-$RUN-$SRC \$HOME/.step-a-$RUN-$SRC.receipt $FLOOR $MAX $MODE $HEALTH" 2> "$L.recv"
R=("${PIPESTATUS[@]}")
echo "== FRAME rc send=${R[0]} recv=${R[1]} end $(date -u +%FT%TZ)"
grep -aE '^(END|recv mode|staging_parent)' "$L.send" "$L.recv" | sed 's/^[^:]*\.\(send\|recv\):/\1: /'
exit $(( R[1] ? R[1] : R[0] ))
