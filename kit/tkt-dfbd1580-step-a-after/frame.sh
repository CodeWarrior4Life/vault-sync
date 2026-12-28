#!/usr/bin/env bash
# TKT-dfbd1580 step A: one read, one hour after line 1. Typed ONCE on link. No retry.
set -u; umask 077
cd "$(dirname "$0")" || exit 9
W=@W
[ "$(sha256sum far.sh | cut -c1-64)" = "$W" ] || { echo "== FRAME SUM MISMATCH, nothing run"; exit 9; }
[ ! -e out.txt ] || { echo "== OUTPUT EXISTS, nothing run"; exit 9; }
echo "== FRAME start $(date -u +%FT%TZ)"
timeout 360 ssh -o BatchMode=yes -o ConnectTimeout=20 cypher 'bash -s' < far.sh > out.txt 2>&1; R=$?
echo "== FRAME ssh rc $R end $(date -u +%FT%TZ) bytes $(wc -c < out.txt) errors $(grep -cE 'ERROR:|FAILED' out.txt)"
cat out.txt; exit $R
