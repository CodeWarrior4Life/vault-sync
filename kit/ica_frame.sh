#!/usr/bin/env bash
# TKT-2b6125ff step 0 icarus read. Typed ONCE on link. Checks disk_read.py, streams it over one ssh. No retry.
set -u; umask 077
cd "$(dirname "$0")" || exit 9
W=2ab396d5448b7f7b7c302488150f33b3f56f44f9c582730c6ce1579c16178b0f
[ "$(sha256sum disk_read.py | cut -c1-64)" = "$W" ] || { echo "== FRAME SUM MISMATCH, nothing run"; exit 9; }
[ ! -e ica_out.txt ] || { echo "== OUTPUT EXISTS, nothing run"; exit 9; }
echo "== FRAME start $(date -u +%FT%TZ)"
timeout 600 ssh -o BatchMode=yes -o ConnectTimeout=20 icarus 'PYTHONIOENCODING=utf-8 nice -n 19 ionice -c3 python3 - /home/cyril/vaults/Mainframe all' < disk_read.py > ica_out.txt 2>&1; R=$?
echo "== FRAME ssh rc $R end $(date -u +%FT%TZ) bytes $(wc -c < ica_out.txt) sum $(sha256sum ica_out.txt | cut -c1-16)"
tail -n 1 ica_out.txt; exit $R
