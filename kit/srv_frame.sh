#!/usr/bin/env bash
# TKT-2b6125ff step 0 server read. Typed ONCE on link. Checks srv_far.sh, streams it over one ssh. No retry.
set -u; umask 077
cd "$(dirname "$0")" || exit 9
W=0e49e036fab2dd5c5f7c9aca894a7703d47cd6707d7ab020becee3615fca22e4
[ "$(sha256sum srv_far.sh | cut -c1-64)" = "$W" ] || { echo "== FRAME SUM MISMATCH, nothing run"; exit 9; }
[ ! -e srv_out.txt ] || { echo "== OUTPUT EXISTS, nothing run"; exit 9; }
echo "== FRAME start $(date -u +%FT%TZ)"
timeout 780 ssh -o BatchMode=yes -o ConnectTimeout=20 cypher 'bash -s' < srv_far.sh > srv_out.txt 2>&1; R=$?
echo "== FRAME ssh rc $R end $(date -u +%FT%TZ) bytes $(wc -c < srv_out.txt) sql_errors $(grep -c 'ERROR:' srv_out.txt) sum $(sha256sum srv_out.txt | cut -c1-16)"
tail -n 1 srv_out.txt; exit $R
