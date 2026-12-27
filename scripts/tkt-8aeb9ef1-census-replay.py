#!/usr/bin/env python3
"""T-11 (TKT-8aeb9ef1): replay conflict copies through the C1 predicate.

Each copy stands for a drain-time snapshot. C1 suppresses it iff the live file
starts with exactly its bytes (raw, no newline stripping). Read-only.

    tkt-8aeb9ef1-census-replay.py LIVE_FILE --copies-from LIST [--expect 40/3]
    tkt-8aeb9ef1-census-replay.py LIVE_FILE COPY [COPY ...]

LIST holds one path per line, or the census form "YYYY-MM-DD path". --expect is
SUPPRESSED/STASHED; a mismatch, or no copies at all, exits 1.
"""
import argparse
import re
import sys


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("live")
    ap.add_argument("copies", nargs="*")
    ap.add_argument("--copies-from")
    ap.add_argument("--expect", help="SUPPRESSED/STASHED, e.g. 40/3")
    args = ap.parse_args()

    copies = list(args.copies)
    if args.copies_from:
        with open(args.copies_from, encoding="utf-8") as f:
            for line in f:
                line = re.sub(r"^\d{4}-\d{2}-\d{2} ", "", line.rstrip("\n"))
                if line:
                    copies.append(line)
    if not copies:
        print("no copies given", file=sys.stderr)
        return 1

    with open(args.live, "rb") as f:
        live = f.read()
    suppressed = stashed = 0
    for path in copies:
        with open(path, "rb") as f:
            snapshot = f.read()
        # An empty push never reaches the predicate; count it as not suppressed.
        if snapshot and live.startswith(snapshot):
            suppressed += 1
        else:
            stashed += 1
            print(f"STASHED {path}")
    got = f"{suppressed}/{stashed}"
    print(f"suppressed/stashed = {got} of {len(copies)}")
    if args.expect and args.expect != got:
        print(f"MISMATCH: expected {args.expect}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
