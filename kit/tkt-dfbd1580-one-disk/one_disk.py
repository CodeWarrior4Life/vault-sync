#!/usr/bin/env python3
"""TKT-dfbd1580 step A counts. Read-only, standard library only.

  one_disk.py list ROOT [MAXSEC] [STALL]        list to STDOUT, counts to STDERR
  one_disk.py diff CUTOFF SERVERLIST HOST=LIST...   counts to STDOUT; names to
                                                HOST.up.txt etc. (new, 0600) in the current folder

list: one NUL-ended record per non-note file: size, mtime, ctime, relative path.
  The last record is "END<TAB>count". No file is opened, no symlink followed.
  STALL=1: stop when io or memory stall (some, avg10) reaches 10.
diff: "new" = made, changed or moved here at or after CUTOFF (epoch seconds):
  the later of mtime and ctime, because a downloaded file can keep an old mtime."""
import fnmatch, os, sys, time, unicodedata
from collections import Counter, defaultdict

SKIP_DIRS = {".obsidian", ".nexus", ".trash", ".nexus-trash", ".git"}
BIG = 512 * 1024 * 1024
G = 2 ** 30
CRED = [".env", ".env.*", "*.env", "*.pem", "*.key", "*.p12", "*.pfx", "*.keystore", "*.jks", "*.asc", "*.gpg",
        "id_rsa*", "id_ed25519*", "id_ecdsa*", "*.ppk", "token-*.bin", "*.token", "*token.json", "*credential*",
        "*secret*", ".netrc", ".pgpass", "*.kdbx", "*.bwdata"]
JUNKF = [".ds_store", "._*", "*.tmp", "*.partial", "*.log", "*.ldb", "*.db", "*.sqlite", "*.sqlite3", "*.lock", "*.pid",
         "*.sock", "*.pyc", "*.pyo", "*.bak", "*.bak-*", "*.bak_*", "*.retired-*", "*.conflict-from-*", "*.pre-merge*",
         "*.tombstone*", ".sync-conflict-*", "*_state.json", "*-state.json", "*.poll-snapshot.json"]
JUNKD = {"node_modules", "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".venv", "venv", "target", "dist",
         "build", ".next", ".cache", ".stfolder", ".stversions"}

def carried(name):
    l = name.lower()
    return not (l.endswith((".md", ".canvas")) or "#chunk_" in l or ".deleted-" in l)

def stalled():
    for k in ("io", "memory"):
        try:
            with open(f"/proc/pressure/{k}") as f: v = float(f.readline().split("avg10=")[1].split()[0])
        except (OSError, IndexError, ValueError): continue
        if v >= 10: return f"{k} {v}"
    return ""

def make(root, maxsec, stall):
    if not os.path.isdir(root): print("END list ROOT NOT A FOLDER", file=sys.stderr); return 3
    t0 = tl = time.time(); n = b = big = bigb = err = links = other = 0; cut = ""
    out = sys.stdout.buffer; root = os.fsencode(root); stack = [root]
    while stack:
        now = time.time()
        if now - t0 > maxsec: cut = "time"; break
        if stall and now - tl > 2:
            tl = now; cut = stalled()
            if cut: break
        d = stack.pop()
        try:
            with os.scandir(d) as it: ents = list(it)
        except OSError: err += 1; continue
        for e in ents:
            name = os.fsdecode(e.name)
            try:
                if e.is_symlink(): links += 1; continue
                if e.is_dir(follow_symlinks=False):
                    if name not in SKIP_DIRS: stack.append(e.path)
                    continue
                if not e.is_file(follow_symlinks=False): other += 1; continue
                if not carried(name): continue
                s = e.stat(follow_symlinks=False)
            except OSError: err += 1; continue
            out.write(b"%d\t%d\t%d\t%s\0" % (s.st_size, int(s.st_mtime), int(s.st_ctime), os.path.relpath(e.path, root)))
            n += 1; b += s.st_size
            if s.st_size > BIG: big += 1; bigb += s.st_size
    out.write(b"END\t%d\0" % n); out.flush()
    print(f"END list files={n} GiB={b/G:.2f} over512MB={big}/{bigb/G:.2f}GiB symlinks={links} other={other} "
          f"errors={err} cut_short={cut or 'no'} sec={time.time()-t0:.0f}", file=sys.stderr)
    return 2 if cut or err else 0

def load(p):
    recs = open(p, "rb").read().split(b"\0")
    if len(recs) < 2 or recs[-1] != b"" or recs[-2] != b"END\t%d" % (len(recs) - 2):
        raise SystemExit(f"END diff BAD LIST {os.path.basename(p)}")
    r = {}
    for x in recs[:-2]:
        s, m, c, rel = x.split(b"\t", 3); r[os.fsdecode(rel)] = (int(s), int(m), int(c))
    return r

def nfc(p): return unicodedata.normalize("NFC", p)
def fold(p): return nfc(p).casefold()

def kind(rel):
    parts = rel.lower().split("/"); f = parts[-1]
    if any(fnmatch.fnmatchcase(x, g) for x in parts for g in CRED): return "credential_shape"
    if any(x in JUNKD or x.endswith(".egg-info") for x in parts[:-1]) or any(fnmatch.fnmatchcase(f, g) for g in JUNKF): return "junk_shape"
    if any(x in ("06_archive", "_archive") or x.startswith("_backups") for x in parts[:-1]): return "archive"
    return "plain"

def diff(cutoff, srv, hosts):
    S = load(srv); SN = {nfc(p): v for p, v in S.items()}; SF = {fold(p) for p in S}
    print(f"SERVER files={len(S)} GiB={sum(v[0] for v in S.values())/G:.2f}")
    tops = defaultdict(lambda: [0, 0, 0])
    for p, v in S.items():
        t = tops[p.split("/", 1)[0] if "/" in p else "(top level)"]; t[0] += 1; t[1] += v[0]; t[2] += v[0] > BIG
    for t, (n, b, g) in sorted(tops.items()): print(f"SERVER-FOLDER {t}: files={n} GiB={b/G:.2f} over512MB={g}")
    H = {h: load(p) for h, p in hosts}; where = defaultdict(set)
    for h, L in H.items():
        for p in L: where[nfc(p)].add(h)
    seen = {}
    for h, L in H.items():
        c = Counter(); b = Counter(); names = defaultdict(list)
        for p, (s, m, ct) in L.items():
            q = nfc(p); new = "new" if max(m, ct) >= cutoff else "old"
            if q in SN:
                z, sm, _ = SN[q]
                k = "same_size" if z == s and m <= sm + 2 else "same_size_newer_here" if z == s else \
                    "other_size_newer_here" if m > sm + 2 else "other_size_not_newer"
            elif fold(p) in SF: k = f"missing_{new}_but_other_spelling"
            else:
                k = f"missing_{new}_{kind(p)}"; one = len(where[q]) == 1
                if s > BIG: c[f"  of these over512MB_{new}"] += 1; b[f"  of these over512MB_{new}"] += s
                if one: c[f"  of these on_{h}_only_{new}"] += 1; b[f"  of these on_{h}_only_{new}"] += s
                if new == "new": seen[q] = max(s, seen.get(q, 0))
            c[k] += 1; b[k] += s
            if k not in ("same_size",): names[k].append((s, m, ct, p))
        print(f"HOST {h} files={len(L)} GiB={sum(v[0] for v in L.values())/G:.2f}")
        for k in sorted(c, key=lambda k: (k.startswith(" "), k)): print(f"{h} {k}={c[k]}/{b[k]/G:.3f}GiB")
        for k, rows in names.items():
            fd = os.open(f"{h}.{k}.list", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as f:
                for s, m, ct, p in sorted(rows, key=lambda r: r[3]): f.write(b"%d\t%d\t%d\t%s\0" % (s, m, ct, os.fsencode(p)))
    print(f"UNION missing on server, new, all hosts together: files={len(seen)} GiB={sum(seen.values())/G:.3f}")
    print("END diff ok"); return 0

if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["list"] and 2 <= len(a) <= 4:
        sys.exit(make(a[1], int(a[2]) if len(a) > 2 else 1200, len(a) > 3 and a[3] == "1"))
    if a[:1] == ["diff"] and len(a) >= 4 and all("=" in x for x in a[3:]):
        sys.exit(diff(int(a[1]), a[2], [x.split("=", 1) for x in a[3:]]))
    print(__doc__, file=sys.stderr); sys.exit(64)
