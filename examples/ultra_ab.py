"""Isolation-only NVMe benchmark driver. Writes fresh temporary directories per measurement.
Run on Windows after cargo build --release --examples. Optionally pass --baseline path.
All external comparison and raw JSON are kept, including slower trials.
"""
import argparse,json,os,pathlib,subprocess,tempfile,time,contextlib
ROOT=pathlib.Path(__file__).resolve().parents[1]
parser=argparse.ArgumentParser()
parser.add_argument("--baseline",type=pathlib.Path,default=ROOT.parent / "FluxEngine-Extreme")
parser.add_argument("stage",choices=["burst","http","partition","repeat","packet","final"])
args=parser.parse_args()
BASE=args.baseline
docs=ROOT/"docs"
def exe(root,name):
    return os.fspath(root/"target"/"release"/"examples"/(name+(".exe" if os.name=="nt" else "")))
@contextlib.contextmanager
def directory():
    root=pathlib.Path(tempfile.gettempdir()).resolve()
    with tempfile.TemporaryDirectory(prefix="flux-ultra-bench-",dir=root) as d:
        target=pathlib.Path(d).resolve()
        assert target.parent==root and target.name.startswith("flux-ultra-bench-")
        yield target
        assert target.resolve()==target and target.parent==root
def run(root,example,argv,env=None):
    with directory() as target:
        cp=subprocess.run([exe(root,example),*map(str,argv)],cwd=target,env=env,capture_output=True,check=False,timeout=120)
        if cp.returncode: raise RuntimeError(cp.stderr.decode(errors="replace"))
        return json.loads(cp.stdout)
def b(tier,p,batch,k,mode="fused"):
    return [tier,"durable",200000,p,batch,k,640,512,1536,256,"true",mode]
cases=[
 ("E2-A",BASE,b("2c2g",2,256,128)),("U2-same-A",ROOT,b("2c2g",2,256,128)),
 ("U2-old-watch",ROOT,b("2c2g",2,256,128,"legacy")),("E2-wide",BASE,b("2c2g",2,512,128)),
 ("U2-wide-256",ROOT,b("2c2g",2,512,256)),("U2-wide-512",ROOT,b("2c2g",2,512,512)),
 ("E2-B",BASE,b("2c2g",2,256,128)),("U2-same-B",ROOT,b("2c2g",2,256,128)),
 ("U2-3x512",ROOT,b("2c2g",3,512,512)),("U2-wide-512-B",ROOT,b("2c2g",2,512,512)),
 ("E4",BASE,["4c8g","durable",200000,4,128,64,512,256,1024,256,"true"]),
 ("U4-wide",ROOT,b("4c8g",2,512,256)),("E8",BASE,["8c16g","durable",200000,4,128,32,640,256,1024,256,"true"]),
 ("U8-wide",ROOT,b("8c16g",2,512,128))]
def save(data):
    (docs/("ultra-"+args.stage+"-raw.json")).write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding="utf-8")
if args.stage in {"burst","repeat","packet","final"}:
    results=[]
    if args.stage=="repeat":cases=[("U2-wide-256-B",ROOT,b("2c2g",2,512,256)),("U4-wide-B",ROOT,b("4c8g",2,512,256)),("U8-wide-B",ROOT,b("8c16g",2,512,128))]
    if args.stage=="packet":
        cases=[
            ("E2-best-A",BASE,b("2c2g",2,256,128)),("U2-same-A",ROOT,b("2c2g",2,256,128)+[16]),
            ("U2-C1",ROOT,b("2c2g",2,512,256)+[1]),("U2-C16",ROOT,b("2c2g",2,512,256)+[16]),
            ("U2-D1",ROOT,b("2c2g",3,512,512)+[1]),("U2-D16",ROOT,b("2c2g",3,512,512)+[16]),
            ("E2-best-B",BASE,b("2c2g",2,256,128)),("U2-same-B",ROOT,b("2c2g",2,256,128)+[16]),
            ("U2-C16-B",ROOT,b("2c2g",2,512,256)+[16]),("U2-D16-B",ROOT,b("2c2g",3,512,512)+[16]),
            ("U4-D16-A",ROOT,b("4c8g",3,512,256)+[16]),("U8-D16-A",ROOT,b("8c16g",3,512,128)+[16]),
            ("U4-D16-B",ROOT,b("4c8g",3,512,256)+[16]),("U8-D16-B",ROOT,b("8c16g",3,512,128)+[16]),
        ]
    if args.stage=="final":
        cases=[("E2-final-A",BASE,b("2c2g",2,256,128)),("U2-final-A",ROOT,b("2c2g",3,512,512)+[16]),("U4-final-A",ROOT,b("4c8g",3,512,256)+[16]),("U8-final-A",ROOT,b("8c16g",3,512,128)+[16]),("E2-final-B",BASE,b("2c2g",2,256,128)),("U2-final-B",ROOT,b("2c2g",3,512,512)+[16]),("U4-final-B",ROOT,b("4c8g",3,512,256)+[16]),("U8-final-B",ROOT,b("8c16g",3,512,128)+[16])]
    for label,root,argv in cases:
        r=run(root,"burst",argv)
        results.append({"case":label,"args":argv,"raw":r})
        print(label,r["total_seconds"],r["arrival_to_result_read_ms"]["p99"],r["gateway_dispatch_to_result_ms"]["p99"],r["wal_commits"],r["wal_bytes"],flush=True);save(results)
elif args.stage=="http":
    results=[]
    for k in range(2):
        for c,n in [(1,500),(64,3000)]:
            for label,root in ([("E",BASE),("U",ROOT)] if k==0 else [("U",ROOT),("E",BASE)]):
                r=run(root,"latency",["http-run-durable",n,c]);results.append({"label":label,"repeat":k+1,"concurrency":c,"raw":r});print(label,k+1,c,r,flush=True);save(results)
elif args.stage=="partition":
    # Experimental only: two separate isolated engines/namespaces, not a cluster service.
    results=[]
    for masks in [(1,4),(5,80),(1,4),(5,80)]:
        with directory() as d:
            gate=d/"begin"
            children=[]
            try:
                for index,mask in enumerate(masks):
                    dest=d/str(index);dest.mkdir()
                    env=os.environ.copy();env.update(FLUX_BENCH_GATE=os.fspath(gate),FLUX_BENCH_AFFINITY=hex(mask),FLUX_BENCH_PARTITION=str(index))
                    argv=b("2c2g",2,512,512)+[16]
                    argv[2]=100000
                    p=subprocess.Popen([exe(ROOT,"burst"),*map(str,argv)],cwd=dest,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
                    children.append(p)
                limit=time.monotonic()+60
                while not all(pathlib.Path(str(gate)+f".ready-{p.pid}").exists() for p in children):
                    if time.monotonic()>limit or any(p.poll() is not None for p in children):raise RuntimeError("partition not ready")
                    time.sleep(.005)
                common_us=time.time_ns()//1000;gate.write_bytes(b"go")
                runs=[]
                for p in children:
                    out,err=p.communicate(timeout=90)
                    if p.returncode:raise RuntimeError(err.decode(errors="replace"))
                    runs.append(json.loads(out))
                worst=max(r["total_seconds"] for r in runs)
                upper=max((r["start_unix_us"]-common_us)/1000+r["arrival_to_result_read_ms"]["p99"] for r in runs) / 1000
                total=max((r["start_unix_us"]-common_us)/1000000+r["total_seconds"] for r in runs)
                results.append({"gate_to_last_completion_seconds":total,"gate_to_pooled_p99_upper_seconds":upper,"masks":list(masks),"partitions":2,"jobs_total":200000,"slowest_partition_seconds":worst,"gate_poll_resolution_ms":1,"raw":runs})
                save(results);print(masks,worst,flush=True)
            finally:
                for p in children:
                    if p.poll() is None:p.kill();p.wait()
