#!/usr/bin/env bash
# TKT-dfbd1580 step A. Typed ONCE on link. Checks one_disk.py, streams it over one ssh, list comes back. No retry.
set -u; umask 077
cd "$(dirname "$0")" || exit 9
O="$HOME/.cache/vault-sync-3cdd97b1/onedisk"
W=1c06c6f335c3462148afe7858c39747882cc5ceca6f59cf3cab89ff0ef8d8533
[ "$(sha256sum one_disk.py | cut -c1-64)" = "$W" ] || { echo "== FRAME SUM MISMATCH, nothing run"; exit 9; }
[ ! -e "$O/server.bin" ] && [ ! -e "$O/server.err" ] || { echo "== OUTPUT EXISTS, nothing run"; exit 9; }
echo "== FRAME start $(date -u +%FT%TZ)"
timeout 1500 ssh -o BatchMode=yes -o ConnectTimeout=20 cypher 'nice -n 19 ionice -c 3 python3 -I - list /srv/vault/Mainframe 1400 1' < one_disk.py > "$O/server.bin" 2> "$O/server.err"; R=$?
echo "== FRAME ssh rc $R end $(date -u +%FT%TZ) bytes $(stat -c %s "$O/server.bin")"; tail -n 1 "$O/server.err"; exit $R
