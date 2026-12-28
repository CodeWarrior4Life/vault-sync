#!/usr/bin/env python3
"""Reader of the care seat's list (its section 4c block). Standard library only.
  deny = Care(NOTE, NOTE_SHA256, PRIVATE); deny(path) -> "" or the reason
Any doubt while reading the list raises SystemExit: no list, no file travels.
Every folder and the file name are held against each pattern, whole part, any letter case;
space, "_" and "-" are one sign outside [ ]. A deny beats every allow, so the three allowed
places are not read at all: they stay denied here."""
import fnmatch, hashlib, json, re, unicodedata

def one(s): return re.sub("[ _-]", " ", unicodedata.normalize("NFC", s).casefold())
def glob(p): return re.compile(fnmatch.translate("".join(x if x.startswith("[") else one(x) for x in re.split(r"(\[[^\]]*\])", p))), re.S)

class Care:
    def __init__(self, note, want, private):
        try:
            b = open(note, "rb").read(); v = open(private, "rb").read()
            if hashlib.sha256(b).hexdigest() != want: raise ValueError("note sum")
            blocks = re.findall(r"^```json\n(.*?)\n```", b.decode(), re.S | re.M)
            if len(blocks) != 1: raise ValueError("block")
            j = json.loads(blocks[0])
            if hashlib.sha256(v).hexdigest() != j["private_file_sha256"]: raise ValueError("private sum")
            self.priv = {l.split()[0] for l in v.decode().splitlines() if l.strip()}
            lists = [j[k] for k in ("rows", "clippings_folder_patterns", "patterns_anywhere", "folder_words")]
            if not self.priv or any(not re.fullmatch("[0-9a-f]{64}", x) for x in self.priv): raise ValueError("private lines")
            if any(not l or any(not isinstance(x, str) or not x.strip(" *") for x in l) for l in lists): raise ValueError("empty list")
            if set(j) != {"rows", "allowed_inside_row_10", "clippings_folder_patterns", "patterns_anywhere", "folder_words", "private_file_sha256"}: raise ValueError("unknown key")
        except Exception as e: raise SystemExit(f"END CARE LIST NOT READABLE ({type(e).__name__}), nothing picked")
        self.rows = [one(x.strip("/")) for x in lists[0]]
        self.clip, self.pat, self.word = ([glob(x) for x in l] for l in lists[1:])

    def __call__(self, path):
        parts = path.split("/"); q = [one(x) for x in parts]; low = "/".join(q)
        if any(g.fullmatch(x) for g in self.pat for x in q): return "care_pattern"
        for i, x in enumerate(q[:-1]):
            if x == " resources" and any(g.fullmatch(y) for g in self.clip for y in q[i + 1:]): return "care_clippings"
        for form in ("NFC", "NFD"):
            for i in range(1, len(parts) + 1):
                if hashlib.sha256(unicodedata.normalize(form, "/".join(parts[:i])).encode("utf-8", "surrogateescape")).hexdigest() in self.priv: return "care_private"
        if any(g.fullmatch(x) for g in self.word for x in q[:-1]): return "care_folder_word"
        if any(low == r or low.startswith(r + "/") for r in self.rows): return "care_row"
        return ""
