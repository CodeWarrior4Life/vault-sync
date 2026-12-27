# READ-ONLY. TKT-2b6125ff step 0. usage: python3 - <vault root> [all]   (script on stdin)
# For each of the 11 known pairs: is spelling A (stays) and/or B (goes) on this disk, and how many files does each hold.
# Opens no file, follows no link, writes nothing. Prints pair numbers, never the names. "all" adds a names-only count of
# every case-only pair under the root (names of folders print, file pairs print as a count).
import os, sys, time
root = sys.argv[1]; full = len(sys.argv) > 2 and sys.argv[2] == "all"
P = "02_Projects/"; T = "Passive Income Portfolio/TrendyBuys4u Etsy Automation/"; M = P + "Lattice/Pitboss/Memory/"
N = P + "Operations/_attachments/Priscilla/name-index/2026-07-25 "; R = "_resources/"
PAIRS = [
 (1, P+T+"research", P+T+"Research"),
 (2, P+"Lattice/lattice-model-agency/Reviews", P+"Lattice/lattice-model-agency/reviews"),
 (3, M+"_next_session_prompt.pitboss.md", M+"_next_session_prompt.Pitboss.md"),
 (4, M+"_session_summary.pitboss.md", M+"_session_summary.Pitboss.md"),
 (5, P+"Protocols/reviews", P+"Protocols/Reviews"),
 (6, N+"COLLINS-MURLIN.png", N+"Collins-Murlin.png"),
 (7, N+"COLLINS-THEODORE.png", N+"Collins-Theodore.png"),
 (8, "_archive/nexus-sync-deleted/"+P+T+"research", "_archive/nexus-sync-deleted/"+P+T+"Research"),
 (9, R+"@FinanceLancelot - If everyone is selling U.S. Treasuries at fire sale prices, the U.S. will.resources", R+"@FinanceLancelot - If everyone is selling U.S. treasuries at fire sale prices, the U.S. will.resources"),
 (10, R+"@RakibulSha36928 - @grok @Bot কোন সঠিক উত্তর দিতেই পাচ্ছে না এমনকি অন্যান্য meta AI Google jiminai.resources", R+"@RakibulSha36928 - @grok @bot কোন সঠিক উত্তর দিতেই পাচ্ছে না এমনকি অন্যান্য meta AI Google jiminai.resources"),
 (11, R+"@paleochristcon - @CivilWarComing So raise taxes Correct.resources", R+"@paleochristcon - @CivilWarComing So raise taxes correct.resources"),
]
import unicodedata
nf = lambda s: unicodedata.normalize("NFC", s)
def files(p):
    if not os.path.isdir(p): return 1, int(p.endswith(".md"))
    n = m = 0
    for _, _, fs in os.walk(p):
        n += len(fs); m += sum(f.endswith(".md") for f in fs)
    return n, m
bad = 0
print("BEGIN disk_read", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
if not os.path.isdir(root): print("END disk_read root=missing exit=3"); sys.exit(3)
print("pair|A_stays|A_files|A_md|B_goes|B_files|B_md|other_spellings")
cache = {}
for i, a, b in PAIRS:
    d = os.path.join(root, os.path.dirname(a))
    try:
        if d not in cache: cache[d] = os.listdir(d)
    except OSError as e:
        print(f"{i}|parent unreadable: {type(e).__name__}"); bad += not isinstance(e, FileNotFoundError); continue
    an, bn = nf(os.path.basename(a)), nf(os.path.basename(b)); row = {"A": None, "B": None}; other = 0
    for e in cache[d]:
        x = nf(e)
        if x == an: row["A"] = files(os.path.join(d, e))
        elif x == bn: row["B"] = files(os.path.join(d, e))
        elif x.casefold() == an.casefold(): other += 1
    f = lambda v: f"yes|{v[0]}|{v[1]}" if v else "no|0|0"
    print(f"{i}|{f(row['A'])}|{f(row['B'])}|{other}")
if full:
    dp = fp = 0; t = time.time(); cut = False
    for base, ds, fs in os.walk(root):
        if time.time() - t > 480: cut = True; break
        for kind, names in (("d", ds), ("f", fs)):
            seen = {}
            for n in names: seen.setdefault(nf(n).casefold(), []).append(n)
            for v in seen.values():
                if len(v) > 1:
                    if kind == "d":
                        dp += 1
                        if dp <= 40: print("DIRPAIR|" + os.path.relpath(base, root) + "|" + " <> ".join(sorted(v)))
                    else: fp += 1
    print(f"ALL dir_pairs={dp} file_pairs={fp} cut_by_time={'yes' if cut else 'no'} secs={int(time.time()-t)}")
    bad += cut
print(f"END disk_read errors={bad} exit={1 if bad else 0}"); sys.exit(1 if bad else 0)
