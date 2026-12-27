# READ-ONLY. TKT-eff51d5d. Reads the Postgres log on stdin, prints counts only: no statement, no address, no unknown name.
import re, sys, collections
KNOWN = {"nexus_admin", "nexus_app", "nexus_ro", "postgres", "nexus", "test", "root"}
TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d):(\d\d):\d\d(?:\.\d+)? (\S+)")
RULES = [("refused_password", re.compile(r'FATAL:\s+password authentication failed for user "([^"]*)"')),
         ("refused_other", re.compile(r'FATAL:\s+(?:role|database) "([^"]*)" does not exist|FATAL:\s+no pg_hba')),
         ("accepted", re.compile(r"LOG:\s+connection authorized: user=(\S+)")),
         ("received", re.compile(r"LOG:\s+connection received:"))]
hour = collections.Counter(); minute = collections.Counter(); first = last = zone = None; n = nots = other = deletes = 0
for raw in sys.stdin.buffer:
    s = raw.decode("utf-8", "replace"); n += 1; m = TS.match(s)
    if not m: nots += 1; continue
    h, mi, z = m.groups(); last = h + ":" + mi; first = first or last; zone = zone or (z if z.isalpha() else "?")
    if re.search(r"(statement|duration|execute)[^\n]*\bDELETE\s+FROM\b", s, re.I): deletes += 1
    for k, r in RULES:
        g = r.search(s)
        if not g: continue
        u = (g.group(1) if r.groups else None) or "-"
        if u != "-" and u not in KNOWN: u = "other"
        hour[(h, k, u)] += 1; minute[(h + ":" + mi, k, u)] += 1; break
print(f"LOG lines={n} without_time={nots} first={first} last={last} zone={zone} lines_showing_a_delete={deletes}")
print("LOG per hour: hour|kind|user|count")
for (h, k, u), c in sorted(hour.items()): print(f"{h}h|{k}|{u}|{c}")
print("LOG per minute, 2026-12-27 20:30 to 20:45: minute|kind|user|count")
for (m, k, u), c in sorted(minute.items()):
    if "2026-12-27 20:30" <= m <= "2026-12-27 20:45": print(f"{m}|{k}|{u}|{c}")
print("LOG-END")
