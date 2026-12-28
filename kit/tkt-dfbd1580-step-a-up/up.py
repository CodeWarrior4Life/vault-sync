#!/usr/bin/env python3
"""TKT-dfbd1580 step A: copy files the server lacks UP to it. Standard library only.
Never overwrites, never deletes a vault file, never follows a symlink.

  up.py pick OUTDIR HOLDFILE TRASHLIST CARENOTE CARESUM CAREPRIVATE HOST=MISSINGLIST...   (arranging host)
      CARE*: the care seat's patient list, read by care.py; not readable = nothing is picked
      one send list per host; everything held goes to OUTDIR/held.REASON.list
  up.py trash ROOT                    (each host) names in the trash folders, to stdout
  up.py send ROOT < sendlist          (source host) framed stream to stdout
  up.py recv ROOT STAGING RECEIPT FLOOR_GIB MAX_GIB dry|write HEALTHURL < stream   (server)
      stops by itself when HEALTHURL twice in a row does not answer 200 within 10 s;
      asked before the first file and then every 20 s. "-" = no check (tests only)

HOLDFILE: one relative folder or file per line; it and everything under it waits. A line
  "sha20:<20 hex>" names it by the first 20 signs of sha256 over the NFC path instead.
  "glob:PATTERN" holds every file with a folder or file name on its path that fits, any
  letter case; space, "_" and "-" count as the same sign.
  "file:PATH" holds that one file (credential scan).
Lists are the closed files made by one_disk.py: size, mtime, ctime, path, NUL-ended.
Stream: b"F size mtime pathlen\\n" path data sha256(32)  ...  b"E count\\n"
"""
import fnmatch, hashlib, os, re, stat, sys, time, unicodedata, urllib.request
from collections import Counter, defaultdict

G = 2 ** 30
SKIP = {".obsidian", ".nexus", ".trash", ".nexus-trash", ".git"}
NOFOLLOW = os.O_NOFOLLOW | os.O_CLOEXEC
DIRF = os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW

def nfc(p): return unicodedata.normalize("NFC", p)
def fold(p): return nfc(p).casefold()
def err(m): print(m, file=sys.stderr, flush=True)

def records(b):
    r = b.split(b"\0")
    if r[-1] != b"": raise SystemExit("END BAD LIST")
    for x in r[:-1]:
        if x.startswith(b"END\t"): continue
        s, m, c, p = x.split(b"\t", 3); yield int(s), int(m), int(c), os.fsdecode(p)

def clean(p):
    parts = p.split("/")
    return bool(p) and "\0" not in p and "\\" not in p and all(x not in ("", ".", "..") and x.casefold() not in SKIP for x in parts)

def newfile(path):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb")

def pick(out, holdf, trashf, care, hosts):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from care import Care
    deny = Care(*care)
    os.mkdir(out, 0o700)
    lines = [l.strip().strip("/") for l in open(holdf, encoding="utf-8") if l.strip() and not l.startswith("#")]
    same = lambda x: re.sub("[ _-]", " ", fold(x))
    hold = [fold(l) for l in lines if not l.startswith(("sha20:", "glob:", "file:"))]; hh = {l[6:] for l in lines if l.startswith("sha20:")}
    globs = [same(l[5:]) for l in lines if l.startswith("glob:")]; files = {fold(l[5:]) for l in lines if l.startswith("file:")}; ghit = Counter()
    if any(set(x) & set("*?[") for x in hold): raise SystemExit("END HOLD FILE HAS A PATTERN WITHOUT glob:")
    def by_glob(p):
        for x in p.split("/"):
            for g in globs:
                if fnmatch.fnmatchcase(same(x), g): ghit[g] += 1; return True
        return False
    if any(len(x) != 20 or set(x) - set("0123456789abcdef") for x in hh): raise SystemExit("END HOLD FILE BAD HASH")
    hit = set()
    def by_hash(p):
        parts = nfc(p).split("/")
        for i in range(1, len(parts) + 1):
            x = hashlib.sha256("/".join(parts[:i]).encode("utf-8", "surrogateescape")).hexdigest()[:20]
            if x in hh: hit.add(x); return True
        return False
    if not lines: raise SystemExit("END HOLD FILE EMPTY")
    tpath, tname = set(), set()
    for s, _, _, p in records(open(trashf, "rb").read()):
        tpath.add(fold(p)); tname.add((fold(p.rsplit("/", 1)[-1]), s))
    seen = defaultdict(list)
    for h, f in hosts:
        for s, m, c, p in records(open(f, "rb").read()): seen[fold(p)].append((h, s, m, c, p))
    send, held = defaultdict(list), defaultdict(list)
    for q, rows in seen.items():
        h, s, m, c, p = rows[0]
        if not clean(p): why = "bad_path"
        elif any(deny(r[4]) for r in rows): why = next(filter(None, (deny(r[4]) for r in rows)))
        elif any(q == x or q.startswith(x + "/") for x in hold) or any(by_hash(r[4]) for r in rows): why = "hold_list"
        elif by_glob(q): why = "hold_pattern"
        elif q in files: why = "credential_scan"
        elif q in tpath or (q.rsplit("/", 1)[-1], s) in tname: why = "in_a_trash"
        elif max(r[1] for r in rows) > G // 2: why = "over_512MB"
        elif len({nfc(r[4]) for r in rows}) > 1: why = "two_spellings"
        elif len({r[1] for r in rows}) > 1: why = "hosts_differ_in_size"
        else: send[h].append(rows[0]); continue
        held[why].extend(rows)
    # two new files or folders that differ only in letter case must not both arrive
    spell = defaultdict(set)
    for rows in send.values():
        for r in rows:
            parts = nfc(r[4]).split("/")
            for i in range(1, len(parts) + 1): spell[fold("/".join(parts[:i]))].add("/".join(parts[:i]))
    bad = {k for k, v in spell.items() if len(v) > 1}
    for h in list(send):
        keep = []
        for r in send[h]:
            q = fold(r[4]).split("/")
            (held["two_spellings"] if any("/".join(q[:i]) in bad for i in range(1, len(q) + 1)) else keep).append(r)
        send[h] = keep
    for tag, d in (("send", send), ("held", held)):
        for k, rows in sorted(d.items()):
            with newfile(f"{out}/{tag}.{k}.list") as f:
                for _, s, m, c, p in sorted(rows, key=lambda r: r[4]): f.write(b"%d\t%d\t%d\t%s\0" % (s, m, c, os.fsencode(p)))
            print(f"{tag} {k}: files={len(rows)} GiB={sum(r[1] for r in rows)/G:.3f} over512MB={sum(r[1] > G//2 for r in rows)}")
    print(f"hold: names={len(hold)} hashes={len(hh)} hashes_met={len(hit)} patterns={len(globs)} patterns_met={len(ghit)} files={len(files)}")
    print("END pick ok"); return 0

def trash(root):
    n = e = 0; out = sys.stdout.buffer
    def bad(_):
        nonlocal e; e += 1
    for t in (".trash", ".nexus-trash"):
        top = os.path.join(root, t)
        if not os.path.isdir(top): continue
        for d, _, fs in os.walk(top, onerror=bad):
            for f in fs:
                p = os.path.join(d, f)
                try: s = os.lstat(p)
                except OSError: e += 1; continue
                if stat.S_ISREG(s.st_mode):
                    out.write(b"%d\t%d\t%d\t%s\0" % (s.st_size, int(s.st_mtime), int(s.st_ctime), os.fsencode(os.path.relpath(p, top)))); n += 1
    out.flush(); err(f"END trash files={n} errors={e}"); return 2 if e else 0

def walk_to(rootfd, parts, make=False):
    """Open the folder parts[] below rootfd without following a link. Caller closes."""
    fd = os.dup(rootfd)
    try:
        for x in parts:
            try: n = os.open(x, DIRF, dir_fd=fd)
            except FileNotFoundError:
                if not make: raise
                os.mkdir(x, 0o755, dir_fd=fd); os.chmod(x, make, dir_fd=fd); n = os.open(x, DIRF, dir_fd=fd)
            os.close(fd); fd = n
        return fd
    except BaseException: os.close(fd); raise

def send(root):
    rows = list(records(sys.stdin.buffer.read())); out = sys.stdout.buffer; rfd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    n = 0; skip = Counter()
    for s, m, c, p in rows:
        if not clean(p): skip["bad_path"] += 1; continue
        parts = p.split("/")
        try:
            d = walk_to(rfd, parts[:-1])
            try: fd = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | NOFOLLOW, dir_fd=d)
            finally: os.close(d)
        except OSError: skip["gone_or_unreadable"] += 1; continue
        with os.fdopen(fd, "rb") as f:
            a = os.fstat(fd)
            if not stat.S_ISREG(a.st_mode) or (a.st_size, int(a.st_mtime)) != (s, m): skip["changed_since_list"] += 1; continue
            b = os.fsencode(p); out.write(b"F %d %d %d\n" % (s, m, len(b)) + b); h = hashlib.sha256(); left = s
            while left:
                x = f.read(min(left, 1 << 20))
                if not x: break
                h.update(x); out.write(x); left -= len(x)
            z = os.fstat(fd); ok = not left and (z.st_size, z.st_mtime_ns) == (a.st_size, a.st_mtime_ns)
            while left: k = min(left, 1 << 20); out.write(b"\0" * k); left -= k
            out.write(h.digest() if ok else b"\0" * 32); n += 1
            if not ok: skip["changed_while_read"] += 1
    out.write(b"E %d\n" % n); out.flush()
    err(f"END send listed={len(rows)} sent={n} " + " ".join(f"{k}={v}" for k, v in sorted(skip.items()))); return 2 if skip else 0

def exact(f, n):
    b = f.read(n)
    if len(b) != n: raise EOFError
    return b

def clash(rootfd, parts, cache):
    """'' = free; otherwise why the server's own folder forbids this name."""
    fd = os.dup(rootfd); key = ""
    try:
        for i, x in enumerate(parts):
            if key not in cache:
                names = defaultdict(set)
                for y in os.listdir(fd): names[fold(y)].add(y)
                cache[key] = names
            have = cache[key].get(fold(x), set())
            if not have: return ""
            if have != {x}: return "other_spelling_on_server"
            if i == len(parts) - 1: return "already_there"
            try: n = os.open(x, DIRF, dir_fd=fd)
            except OSError: return "parent_not_a_plain_folder"
            os.close(fd); fd = n; key += "/" + x
        return ""
    finally: os.close(fd)

def healthy(url):
    try:
        with urllib.request.urlopen(url, timeout=10) as r: return r.status == 200
    except (OSError, ValueError): return False

def recv(root, staging, receipt, floor, cap, mode, url):
    write = mode == "write"; f = sys.stdin.buffer; rfd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    top = os.fstat(rfd); c = Counter(); by = Counter(); cache = {}; done = 0; rc = 0; why = "ok"; sfd = -1; tmp = None
    dmode = stat.S_IMODE(top.st_mode); own = (top.st_uid, top.st_gid); fmode = dmode & 0o666
    def free(): v = os.fstatvfs(rfd); return v.f_bavail * v.f_frsize
    err(f"recv mode={mode} uid={os.getuid()} root_owner={own[0]}:{own[1]} root_mode={dmode:o} free_GiB={free()/G:.1f}")
    park = os.path.dirname(os.path.abspath(staging)); ps = os.stat(park)
    err(f"staging_parent same_disk={ps.st_dev == top.st_dev} may_write={os.access(park, os.W_OK | os.X_OK)} staging_free={not os.path.lexists(staging)} receipt_free={not os.path.lexists(receipt)} receipt_dir_ok={os.access(os.path.dirname(os.path.abspath(receipt)), os.W_OK | os.X_OK)} right_user={os.getuid() in (0, own[0])}")
    sick = 0; asked = time.monotonic()
    if url != "-":
        if not (healthy(url) or healthy(url)): err("END recv SERVICE NOT HEALTHY, nothing written"); return 7
        err("staging_parent service_healthy=True")
    log = newfile(receipt) if write else None
    if write:
        os.mkdir(staging, 0o700); sfd = os.open(staging, DIRF)
        if os.fstat(sfd).st_dev != top.st_dev: os.close(sfd); os.rmdir(staging); err("END recv STAGING ON ANOTHER DISK, nothing written"); return 4
        if os.getuid() not in (0, own[0]): os.close(sfd); os.rmdir(staging); err("END recv WRONG USER, nothing written"); return 4
    n = 0
    try:
        while True:
            if url != "-" and time.monotonic() - asked >= (0 if sick else 20):
                sick = 0 if healthy(url) else sick + 1; asked = time.monotonic()
                if sick == 1: time.sleep(5); continue
                if sick > 1: rc, why = 7, "SERVICE NOT HEALTHY"; break
            l = f.readline(200)
            if l.startswith(b"E "):
                if int(l[2:]) != n: rc, why = 3, "COUNT MISMATCH"
                break
            if not l.startswith(b"F ") or not l.endswith(b"\n"): rc, why = 3, "STREAM BROKEN"; break
            s, m, k = map(int, l[2:].split()); p = os.fsdecode(exact(f, k)); n += 1; parts = p.split("/")
            no = "bad_path" if not clean(p) else clash(rfd, parts, cache)
            if not no and free() - s < floor * G: rc, why = 5, "FLOOR REACHED"; break
            if not no and done + s > cap * G: rc, why = 5, "MAXIMUM REACHED"; break
            h = hashlib.sha256(); left = s; t = None
            if write and not no:
                tmp = "part"; t = os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | NOFOLLOW, 0o600, dir_fd=sfd), "wb")
            while left: x = exact(f, min(left, 1 << 20)); h.update(x); left -= len(x); t and t.write(x)
            good = exact(f, 32) == h.digest()
            if t:
                t.flush(); q = t.fileno()
                if os.getuid() == 0: os.fchown(q, *own)
                os.fchmod(q, fmode); os.utime(q, (m, m)); os.fsync(q); t.close()
            if not no and not good: no = "bad_sum"
            if not no and write:
                d = walk_to(rfd, parts[:-1], make=dmode)
                try: os.link(tmp, parts[-1], src_dir_fd=sfd, dst_dir_fd=d, follow_symlinks=False)
                except FileExistsError: no = "already_there"
                finally: os.close(d)
                if not no: log.write(b"%d\t%d\t%s\t%s\0" % (s, m, h.hexdigest().encode(), os.fsencode(p))); log.flush()
            if tmp and write and t: os.unlink(tmp, dir_fd=sfd); tmp = None
            if not no:
                done += s; key = ""
                for x in parts:                     # the names just made count for the next clash check
                    if key in cache: cache[key][fold(x)].add(x)
                    key += "/" + x
            r = no or ("written" if write else "would_write"); c[r] += 1; by[r] += s
    except EOFError: rc, why = 3, "STREAM CUT"
    except OSError as e: rc, why = 6, f"OS ERROR {e.errno}"
    if write:
        if tmp:
            try: os.unlink(tmp, dir_fd=sfd)
            except OSError: pass
        os.close(sfd)
        try: os.rmdir(staging)
        except OSError: why += " STAGING NOT EMPTY"; rc = rc or 6
        log.flush(); os.fsync(log.fileno()); log.close()
    if rc == 0 and c["bad_sum"]: rc = 2
    err(f"END recv {why} seen={n} " + " ".join(f"{k}={v}/{by[k]/G:.3f}GiB" for k, v in sorted(c.items())) + f" free_GiB={free()/G:.1f}")
    return rc

if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["pick"] and len(a) >= 8 and all("=" in x for x in a[7:]): sys.exit(pick(a[1], a[2], a[3], a[4:7], [x.split("=", 1) for x in a[7:]]))
    if a[:1] == ["trash"] and len(a) == 2: sys.exit(trash(a[1]))
    if a[:1] == ["send"] and len(a) == 2: sys.exit(send(a[1]))
    if a[:1] == ["recv"] and len(a) == 8 and a[6] in ("dry", "write"): sys.exit(recv(a[1], a[2], a[3], float(a[4]), float(a[5]), a[6], a[7]))
    print(__doc__, file=sys.stderr); sys.exit(64)
