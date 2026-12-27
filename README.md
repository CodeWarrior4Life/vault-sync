# Kit: step 0 reads for the folder pairs (TKT-2b6125ff), r0

**Nothing here has run on any server or on icarus or Trinity.** Allowed by ruling ZZZ9683 point 2. Each read still needs the gate's bind, a GO by sum and a minute from the host seat.

| File | Role |
|---|---|
| `kit/srv_frame.sh` | typed once on link; checks and streams the server script over one ssh |
| `kit/srv_far.sh` | the server read: database, server copy of the vault, two mirror timers, one setting |
| `kit/ica_frame.sh` | typed once on link; checks and streams the disk read to icarus |
| `kit/disk_read.py` | the disk read; also embedded byte for byte in `srv_far.sh` |
| `kit/q.sql` | the queries alone; also embedded byte for byte in `srv_far.sh` |
| `kit/trinity_text.md` | the read for Trinity, for its arranger |
| `test/` | the queries against a throwaway database with planted pairs, with expected answers |

Placement on link: the `kit/` files in `~/.pbtmp/tkt2b61-step0/`.

## What it reads
- **Database:** one read-only session, one connection, no parallel workers, 60 s per statement, 180 s for S5. Counts for pairs 1 to 5, all folders with two spellings, open delete records that match a live note except for case, mentions of the names that go, and the counts Wednesday's build plan needs (old media rows, blob tables, client settings).
- **Heaviest statement:** S5 searches the text of all live notes once. It runs last, so a timeout there costs no other answer.
- **Disk:** names and counts only. On icarus also a names-only walk for unknown pairs, stopped after 480 s.
- **Server host:** the state of two timers, and whether one named setting is on.

## What it does not read
No file content from disk, no note text in the output, no client id, host name, token or other setting. Folder names do appear (S2, S5, icarus `DIRPAIR` lines), so the output goes to a 0600 file on link and the gate reads it first.

## Good read
Frame rc 0, last line `END srv_read ... exit=0` with `sql_errors 0`, or `END disk_read errors=0 exit=0`. Anything else is reported and not retried.
