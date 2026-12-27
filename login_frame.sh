#!/usr/bin/env bash
# TKT-eff51d5d login read. Typed ONCE on link. Checks login_far.sh, streams it over one ssh. No retry.
set -u; umask 077
cd "$(dirname "$0")" || exit 9
W=6a8340eafb16705150b15cfae691fa62c24c1b73c0447d38c30c6c0feeef38ce
[ "$(sha256sum login_far.sh | cut -c1-64)" = "$W" ] || { echo "== FRAME SUM MISMATCH, nothing run"; exit 9; }
[ ! -e login_out.txt ] || { echo "== OUTPUT EXISTS, nothing run"; exit 9; }
echo "== FRAME start $(date -u +%FT%TZ)"
timeout 480 ssh -o BatchMode=yes -o ConnectTimeout=20 cypher 'bash -s' < login_far.sh > login_out.txt 2>&1; R=$?
echo "== FRAME ssh rc $R end $(date -u +%FT%TZ) bytes $(wc -c < login_out.txt) sql_errors $(grep -c 'ERROR:' login_out.txt) sum $(sha256sum login_out.txt | cut -c1-16)"
tail -n 1 login_out.txt; exit $R
