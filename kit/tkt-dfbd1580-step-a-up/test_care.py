"""test_care.py NOTE SUM PRIVATE : made-up names for every row and pattern, both cases; bad lists carry nothing."""
import sys,json,re,tempfile,os,hashlib
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__))); from care import Care
N,S,P=sys.argv[1:4]; d=Care(N,S,P); j=json.loads(re.search(r"```json\n(.*?)\n```",open(N).read(),re.S).group(1)); n=bad=0
def t(p,want):
    global n,bad
    for x in {p,p.upper(),p.lower(),p.replace("_"," "),p.replace(" ","-"),p.replace("-","_")}:
        n+=1
        if bool(d(x))!=want: bad+=1; print("BAD",want,repr(x)) if x.count("/")<4 else print("BAD",want,"(long)")
fill=lambda g:re.sub(r"\[0-9\]","7",g).replace("*","Qq")
for r in j["rows"]: t(r+"/a/x.pdf",True); t(r+"/x.pdf",True)
for g in j["patterns_anywhere"]: t("Zz/Yy/"+fill(g),True); t("Zz/"+fill(g)+"/x.pdf",True); t("Zz/"+g.replace("*","").replace("[0-9]","3")+"/x.pdf",True)
for g in j["clippings_folder_patterns"]: t("_resources/"+fill(g)+"/x.png",True); t("Zz/_resources/"+fill(g)+"/x.png",True)
for g in j["folder_words"]: t("Zz/"+fill(g)+"/Yy/x.pdf",True)
for p in ("Zz/x.pdf","02_Projects/Foundry/a.png","02_Projects/OperationsX/y.txt","_resources/abc/x.png","02_Projects/Lattice/Pitboss/log.txt","05_PersonalX/y.pdf"): t(p,False)
def refuses(note,s,p):
    global n,bad
    n+=1
    try: Care(note,s,p); bad+=1; print("BAD list accepted")
    except SystemExit: pass
T=tempfile.mkdtemp(); w=lambda b:(open(T+"/f","wb").write(b),hashlib.sha256(b).hexdigest())[1]; b=open(N,"rb").read()
refuses(N,"0"*64,P); refuses("/nonexistent",S,P); refuses(N,S,"/dev/null"); refuses(N,S,N)
for a,c in ((b'"rows": [',b'"rowz": ['),(b"```json",b"```jsn"),(b'"*patient*",',b'"*",'),(b'"folder_words": [',b'"folder_words": [], "more": ['),(b'"*home care*"',b'"*home care*'),(b"```json",b"```json\n{}\n```\n```json")):
    assert a in b; s=w(b.replace(a,c,1)); refuses(T+"/f",s,P)
print(f"care tests {n}, bad {bad}"); sys.exit(bad>0)
