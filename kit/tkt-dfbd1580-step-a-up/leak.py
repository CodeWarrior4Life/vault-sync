# leak.py ROOT LIST OUTLIST : text files of LIST through gitleaks stdin; prints counts only, writes names of hit files
import sys,os,subprocess,json,tempfile,bisect
from collections import Counter
root,lst,out=sys.argv[1:4]; starts=[];names=[];line=1; c=Counter()
gl=sys.argv[4] if len(sys.argv)>4 else 'gitleaks'
rows=[os.fsdecode(x.split(b'\t',3)[3]) for x in open(lst,'rb').read().split(b'\0')[:-1]]
hits=Counter();files=set();buf=[];size=0
def flush():
    global buf,starts,names,line,size
    if not buf: return
    fd,rp=tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(out)));os.close(fd)
    r=subprocess.run([gl,'stdin','--redact=100','--no-banner','--exit-code','0','--log-level','error','-f','json','-r',rp],input=b''.join(buf),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    c['bad_runs']+=r.returncode!=0
    for h in json.load(open(rp)) or []:
        i=bisect.bisect_right(starts,h['StartLine']+1)-1; hits[h['RuleID']]+=1;files.add(names[max(i,0)])
    os.unlink(rp);buf=[];starts=[];names=[];line=1;size=0
for p in rows:
    try: b=open(os.path.join(root,p),'rb').read(8<<20)
    except OSError: c['gone']+=1;continue
    if b'\0' in b[:8000]: c['binary']+=1;continue
    c['text']+=1; starts.append(line);names.append(p);b=b+b'\n\n\n';buf.append(b);line+=b.count(b'\n');size+=len(b)
    if size>30<<20: flush()
flush()
f=os.fdopen(os.open(out,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w');f.write(''.join(x+'\n' for x in sorted(files)));f.close()
print(dict(c),'files with hits',len(files),dict(hits))
