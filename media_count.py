#!/usr/bin/env python3
"""Read-only media count for TKT-dfbd1580. Standard library only.

  media_count.py list    ROOT OUTFILE [MAXSEC]       (host with the full set)
  media_count.py compare LISTFILE ROOT [ROOT2] [MAXSEC=n]   (host to measure)

list: walks ROOT, writes one NUL-ended record "size<TAB>relative path" per
  carried non-note file to OUTFILE (new file, mode 0600). Prints counts only.
compare: does NOT walk. One lstat per listed path under ROOT, and, only for
  paths not found there, under ROOT2 if given. Writes nothing. Prints counts
  and bytes only, never a path (top-level folder names only).
Neither mode opens a vault file or follows a symlink."""
import os, stat, sys, time

SKIP_DIRS = {".obsidian", ".trash", ".nexus-trash", ".git"}
BIG = 512 * 1024 * 1024
G = 2 ** 30

def carried(name):
    l = name.lower()
    return not (l.endswith((".md", ".canvas")) or "#chunk_" in l or ".deleted-" in l)

def make(root, out, maxsec):
    t0 = time.time(); n = b = big = bigb = err = links = other = 0; cut = False
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    root = os.fsencode(root); stack = [root]
    with os.fdopen(fd, "wb") as f:
        while stack:
            if time.time() - t0 > maxsec: cut = True; break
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
                    s = e.stat(follow_symlinks=False).st_size
                except OSError: err += 1; continue
                f.write(b"%d\t%s\0" % (s, os.path.relpath(e.path, root)))
                n += 1; b += s
                if s > BIG: big += 1; bigb += s
    print(f"LIST files={n} bytes={b} GiB={b/G:.2f} over512MB={big} over512MB_GiB={bigb/G:.2f}")
    print(f"END list symlinks_skipped={links} other_skipped={other} errors={err} cut_short={'yes' if cut else 'no'} sec={time.time()-t0:.0f}")
    return 2 if cut or err else 0

def compare(lst, roots, maxsec):
    t0 = time.time(); recs = open(lst, "rb").read().split(b"\0")
    if recs[-1] != b"": print("END compare BAD LIST: last record is incomplete"); return 3
    recs.pop()
    for r in roots:
        if not os.path.isdir(r): print("END compare ROOT NOT A FOLDER"); return 3
    keys = ["same", "othersize", "root2_same", "root2_othersize", "missing", "notfile"]
    tot = {}; big = {}; err = done = 0; cut = False
    for r in recs:
        if done % 500 == 0 and time.time() - t0 > maxsec: cut = True; break
        done += 1
        sz, rel = r.split(b"\t", 1); sz = int(sz); st = None; which = 0; bad = False
        if rel.startswith(b"/") or b".." in rel.split(b"/"): err += 1; continue
        for i, root in enumerate(roots):
            try: st = os.lstat(os.path.join(os.fsencode(root), rel)); which = i; break
            except (FileNotFoundError, NotADirectoryError): pass
            except OSError: bad = True; break
        if bad: err += 1; continue
        if st is None: k = "missing"
        elif not stat.S_ISREG(st.st_mode): k = "notfile"
        else: k = ("root2_" if which else "") + ("same" if st.st_size == sz else "othersize")
        top = os.fsdecode(rel.split(b"/", 1)[0]) if b"/" in rel else "(top level)"
        for d, key in ((tot, (top, k)), (tot, ("TOTAL", k))) + (((big, k),) if sz > BIG else ()):
            c = d.setdefault(key, [0, 0]); c[0] += 1; c[1] += sz
    for top in sorted({t for t, _ in tot} - {"TOTAL"}) + ["TOTAL"]:
        print(top, " ".join(f"{k}={tot.get((top,k),[0,0])[0]}/{tot.get((top,k),[0,0])[1]/G:.2f}GiB" for k in keys))
    print("OVER512MB", " ".join(f"{k}={big.get(k,[0,0])[0]}/{big.get(k,[0,0])[1]/G:.2f}GiB" for k in keys))
    for r in roots:
        v = os.statvfs(r); print(f"FREE GiB={v.f_bavail*v.f_frsize/G:.1f}")
    print(f"END compare listed={len(recs)} checked={done} errors={err} cut_short={'yes' if cut else 'no'} sec={time.time()-t0:.0f}")
    return 2 if cut or err else 0

if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["list"] and len(a) in (3, 4): sys.exit(make(a[1], a[2], int(a[3]) if len(a) == 4 else 1200))
    if a[:1] == ["compare"] and len(a) >= 3:
        m = 280; rs = []
        for x in a[2:]:
            if x.startswith("MAXSEC="): m = int(x[7:])
            else: rs.append(x)
        if 1 <= len(rs) <= 2: sys.exit(compare(a[1], rs, m))
    print(__doc__); sys.exit(64)
