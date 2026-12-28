#!/usr/bin/env bash
# Throwaway-folder tests for up.py. usage: test_up.sh NEWDIR ONE_DISK_PY
set -u; T=$1; OD=$2; UP=$(cd "$(dirname "$0")" && pwd)/up.py; f=0; cd "$T" || exit 9
ok(){ if eval "$2"; then echo "ok   $1"; else echo "FAIL $1"; f=1; fi; }
mk(){ mkdir -p "$(dirname "$1")"; printf '%s' "$2" > "$1"; }
mkdir S A B
mk S/docs/have.pdf server; mk S/Pics/x.png x
mk A/docs/have.pdf localdiff; mk A/docs/new.pdf new1; mk A/deep/er/é.pdf accent; mk A/pics/y.png y; mk A/hold/p.pdf secret; mk A/gone.pdf bye
mk A/care/Zoë/scan.pdf s; mk A/differ.bin 1; mk B/differ.bin 22; mk A/Case/a.bin a; mk B/case/b.bin b; mk B/onlyb.bin bb; mk A/big.bin "$(head -c 3000 /dev/zero | tr '\0' z)"; mk B/docs/new.pdf new1
mk A/.trash/gone.pdf bye; ln -s /etc/passwd A/link.pdf; truncate -s 600M A/huge.iso; mk A/$'nl\nname.bin' n
mk A/Lab_Results-7/x.pdf l; mk A/docs/Care-Plan.pdf c; mk A/keyfile.txt k
mk A/Pics2/Zz_Clinic/plain.png c; printf '%064d  x\n' 7 > priv
{ printf '```json\n'; python3 -c 'import json,sys;print(json.dumps(dict(rows=["never/here"],allowed_inside_row_10=["x"],clippings_folder_patterns=["*zzq*"],patterns_anywhere=["*zzp*"],folder_words=["*clinic*"],private_file_sha256=sys.argv[1])))' $(sha256sum priv | cut -c1-64); printf '```\n'; } > care.md; CS=$(sha256sum care.md | cut -c1-64)
for h in S A B; do python3 -I "$OD" list $h > $h.bin 2>/dev/null; done
mkdir d; (cd d; python3 -I "$OD" diff 0 ../S.bin A=../A.bin B=../B.bin >/dev/null)
python3 -I "$UP" trash A > tr.bin 2>/dev/null; echo "hold" > hold.txt; printf "sha20:%s\n" "$(printf "care/Zoë" | sha256sum | cut -c1-20)" >> hold.txt; printf 'glob:*lab result*\nglob:*care plan*\nfile:keyfile.txt\n' >> hold.txt
python3 -I "$UP" pick out hold.txt tr.bin care.md $CS priv A=d/A.missing_new_plain.list B=d/B.missing_new_plain.list > pick.txt; ok "pick ends ok" 'grep -q "END pick ok" pick.txt'
has(){ tr '\0' '\n' < "$1" 2>/dev/null | cut -f4 | grep -qxF "$2"; }
ok "held: hold list" 'has out/held.hold_list.list hold/p.pdf'; ok "held: trash" 'has out/held.in_a_trash.list gone.pdf'
ok "held: by hash" 'has out/held.hold_list.list care/Zoë/scan.pdf && ! has out/send.A.list care/Zoë/scan.pdf && grep -q "hashes_met=1" pick.txt'
ok "held: pattern in folder and file name" 'has out/held.hold_pattern.list Lab_Results-7/x.pdf && has out/held.hold_pattern.list docs/Care-Plan.pdf && grep -q "patterns_met=2" pick.txt'
ok "held: over 512 MB" 'has out/held.over_512MB.list huge.iso && ! has out/send.A.list huge.iso'
ok "held: care word" 'has out/held.care_folder_word.list Pics2/Zz_Clinic/plain.png'
ok "care list with another sum: nothing picked" '! python3 -I "$UP" pick out3 hold.txt tr.bin care.md 00 priv A=d/A.missing_new_plain.list 2>/dev/null && [ ! -e out3 ]'
ok "held: scan" 'has out/held.credential_scan.list keyfile.txt'
echo 'a*/b' > h2; ok "bare pattern refused" '! python3 -I "$UP" pick out2 h2 tr.bin care.md $CS priv A=d/A.missing_new_plain.list 2>/dev/null'
ok "held: hosts differ" 'has out/held.hosts_differ_in_size.list differ.bin'; ok "held: two spellings" 'has out/held.two_spellings.list Case/a.bin && has out/held.two_spellings.list case/b.bin'
ok "same file once" 'has out/send.A.list docs/new.pdf && ! has out/send.B.list docs/new.pdf'
before=$(cd S; find . -type f -exec sha256sum {} + | sort)
python3 -I "$UP" send A < out/send.A.list > a.str 2> a.err; ok "send clean" 'grep -q "^END send" a.err'
python3 -I "$UP" recv S st r0 0 1 dry - < a.str 2> dry.err; ok "dry writes nothing" '[ "$before" = "$(cd S; find . -type f -exec sha256sum {} + | sort)" ] && [ ! -e r0 ] && [ ! -e st ] && grep -q "would_write=" dry.err'
python3 -I "$UP" recv S st r1 0 1 write - < a.str 2> w.err; ok "write rc 0" '[ $? = 0 ] && grep -q "END recv ok" w.err'; cat w.err
ok "arrived same bytes" 'cmp -s S/docs/new.pdf A/docs/new.pdf && cmp -s S/deep/er/é.pdf A/deep/er/é.pdf && cmp -s S/big.bin A/big.bin && cmp -s S/$'"'nl\nname.bin'"' A/$'"'nl\nname.bin'"''
ok "mtime kept" '[ $(stat -c %Y S/docs/new.pdf) = $(stat -c %Y A/docs/new.pdf) ]'; ok "old file untouched" '[ "$(cat S/docs/have.pdf)" = server ]'
ok "no other-spelling folder" '[ ! -e S/pics ]'; ok "staging gone" '[ ! -e st ]'; ok "link not sent" '[ ! -e S/link.pdf ]'
python3 -I "$UP" recv S st r2 0 1 write - < a.str 2> w2.err; ok "second run writes 0" '! grep -q " written=" w2.err && grep -q already_there w2.err'
rm S/big.bin; head -c 900 a.str > cut.str; python3 -I "$UP" recv S st r3 0 1 write - < cut.str 2> cut.err; ok "cut stream told, no part file" '[ $? != 0 ] && grep -q "STREAM CUT\|STREAM BROKEN" cut.err && [ ! -e S/big.bin ] && [ ! -e st ]'
python3 - <<'P'
b=bytearray(open('a.str','rb').read()); i=b.index(b'zzzzzz'); b[i]=65; open('bad.str','wb').write(b)
P
python3 -I "$UP" recv S st r4 0 1 write - < bad.str 2> bad.err; ok "bad sum not placed" 'grep -q bad_sum=1 bad.err && [ ! -e S/big.bin ]'
python3 -I "$UP" recv S st r5 99999999 1 write - < a.str 2> fl.err; ok "floor stops" 'grep -q "FLOOR REACHED" fl.err && [ ! -e S/big.bin ]'
python3 -I "$UP" recv S st r6 0 0.000001 write - < a.str 2> mx.err; ok "maximum stops" 'grep -q "MAXIMUM REACHED" mx.err && [ ! -e S/big.bin ]'
printf 'F 1 1 10\n../esc.binx' > ev.str; python3 -c "import hashlib,sys;sys.stdout.buffer.write(hashlib.sha256(b'x').digest()+b'E 1\n')" >> ev.str
python3 -I "$UP" recv S st r7 0 1 write - < ev.str 2> ev.err; ok "escape refused" 'grep -q bad_path=1 ev.err && [ ! -e esc.bin ]'
mkdir outside; ln -s "$T/outside" S/lnk; printf 'F 1 1 7\nlnk/x.bx' > ln.str; tail -c +$((1+$(printf 'F 1 1 10\n../esc.binx'|wc -c))) ev.str >> ln.str
python3 -I "$UP" recv S st r8 0 1 write - < ln.str 2> ln.err; ok "linked folder refused" 'grep -q parent_not_a_plain_folder=1 ln.err && [ -z "$(ls outside)" ]'
cat > hs.py <<'P'
import http.server,sys
n=[0]; good=int(sys.argv[2])
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(s): n[0]+=1; s.send_response(200 if n[0]<=good else 503); s.end_headers()
    def log_message(s,*a): pass
http.server.HTTPServer(("127.0.0.1",int(sys.argv[1])),H).serve_forever()
P
python3 hs.py 38471 999 & h1=$!; python3 hs.py 38472 1 & h2p=$!; sleep 1
rm -f S/big.bin; python3 -I "$UP" recv S st r9 0 1 write http://127.0.0.1:38471/ < a.str 2> h.err; ok "healthy service: runs" 'grep -q "service_healthy=True" h.err && grep -q "END recv ok" h.err && [ -e S/big.bin ]'
rm -f S/big.bin; python3 -I "$UP" recv S st r10 0 1 write http://127.0.0.1:38473/ < a.str 2> h.err; ok "dead service: nothing written" '[ $? != 99 ] && grep -q "NOT HEALTHY, nothing" h.err && [ ! -e S/big.bin ] && [ ! -e r10 ]'
(head -c 700 a.str; sleep 21; tail -c +701 a.str) | python3 -I "$UP" recv S st r11 0 1 write http://127.0.0.1:38472/ 2> h.err; ok "service falls sick midway: stops after the file in hand, staging gone" 'grep -q "END recv SERVICE NOT HEALTHY seen=1 written=1/" h.err && cmp -s S/big.bin A/big.bin && [ ! -e st ]'; tail -1 h.err
kill $h1 $h2p
echo changed >> A/docs/new.pdf; python3 -I "$UP" send A < out/send.A.list 2> ch.err >/dev/null; ok "changed file skipped" 'grep -q changed_since_list=1 ch.err'
[ $f = 0 ] && echo "ALL OK" || echo "FAILURES"; exit $f
