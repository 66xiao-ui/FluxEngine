"""Windows lab: independent synthetic HTTP neighbor vs local engine+generator.
Requires Python, psutil and Windows release example burst.exe. Never contacts real services.
Inputs exist only in fresh temporary directories. Driver pins itself away from the two tested CPUs.
"""
import os,json,pathlib,tempfile,time,sys,threading,subprocess,http.client,http.server,socket,zlib,statistics,math
import psutil
ROOT=pathlib.Path(__file__).resolve().parents[1]
def pin(indices):psutil.Process().cpu_affinity(indices)
def serve(home,cpus):
    pin(cpus); payload=b"synthetic-012345"*8192; rows=[{"id":i,"value":i*11,"source":"neighbor"} for i in range(2048)]
    dest=open(home/"other.log","ab",buffering=0)
    class API(http.server.BaseHTTPRequestHandler):
        protocol_version="HTTP/1.1"
        def setup(self):
            super().setup();self.connection.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
        def do_GET(self):
            begin=time.perf_counter_ns(); sync=0
            if self.path=="/read":
                crc=0
                for _ in range(6):crc=zlib.crc32(payload,crc)
                content=json.dumps([rows[(crc+n)%2048] for n in range(8)]).encode()
            elif self.path=="/audit":
                dest.write(b"a"*4096);t=time.perf_counter_ns();os.fsync(dest.fileno());sync=time.perf_counter_ns()-t;content=b'{"saved":true}'
            else:self.send_error(404);return
            self.send_response(200);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(content)))
            self.send_header("X-Service-Ns",str(time.perf_counter_ns()-begin));self.send_header("X-Fsync-Ns",str(sync));self.end_headers();self.wfile.write(content)
        def log_message(self,*_):pass
    server=http.server.ThreadingHTTPServer(("127.0.0.1",0),API)
    (home/"port").write_text(str(server.server_address[1]))
    server.serve_forever()
def pct(vals,p):
    return None if not vals else sorted(vals)[max(0,math.ceil(len(vals)*p)-1)]
def distr(v):return {"n":len(v),"p50":pct(v,.5),"p95":pct(v,.95),"p99":pct(v,.99),"max":max(v,default=None)}
def probe(port,path,rate,gate,stop,output):
    con=http.client.HTTPConnection("127.0.0.1",port,timeout=5)
    con.request("GET",path);resp=con.getresponse();resp.read();gate.wait()
    begin=time.perf_counter();i=0
    while True:
        due=begin+i/rate
        remaining=due-time.perf_counter()
        if remaining>0:time.sleep(remaining)
        if stop.is_set():break
        t=time.perf_counter()
        try:
            con.request("GET",path);r=con.getresponse();r.read();end=time.perf_counter()
            if r.status!=200:raise RuntimeError(str(r.status))
            output.append({"request_ms":(end-t)*1000,"scheduled_ms":(end-due)*1000,"send_late_ms":(t-due)*1000,
                           "service_ms":int(r.getheader("X-Service-Ns"))/1e6,"fsync_ms":int(r.getheader("X-Fsync-Ns"))/1e6,"error":None})
        except Exception as ex:output.append({"error":str(ex)});con.close()
        i+=1
    con.close()
def run(mode,number):
    temp=pathlib.Path(tempfile.gettempdir()).resolve()
    shared=mode in {"idle_shared","burst_shared"}; busy=mode.startswith("burst")
    cpus=[0,2] if shared else [2]
    with tempfile.TemporaryDirectory(prefix="flux-million-coload-",dir=temp) as d:
        home=pathlib.Path(d).resolve(); assert home.parent==temp and home.name.startswith("flux-million-coload-")
        server=subprocess.Popen([sys.executable,__file__,"serve",str(home),",".join(map(str,cpus))],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        bench=None;stop=threading.Event();gate=threading.Event();threads=[]
        try:
            limit=time.monotonic()+20
            while not(home/"port").exists():
                if time.monotonic()>limit or server.poll() is not None:raise RuntimeError("synthetic canary failed to start")
                time.sleep(.01)
            port=int((home/"port").read_text())
            if busy:
                env=os.environ.copy();env.update(FLUX_BENCH_STREAM="1",FLUX_BENCH_DISPATCH="1024",FLUX_BENCH_COMPACT="1");env.update(FLUX_BENCH_AFFINITY="5" if shared else "1",FLUX_BENCH_GATE=str(home/"go"),FLUX_BENCH_DONE=str(home/"done"),FLUX_BENCH_JOBS_PER_SEC="0" if (shared or mode=="burst_reserved_fast") else "20000")
                argv=["2c2g","durable","1000000","3" if shared else "2","512" if shared else "128","512" if shared else "128","640","512","2048","256","true","fused","16" if shared else "8"]
                if mode in {"burst_protected_wide","burst_reserved_fast"}:argv=["2c2g","durable","1000000","2","512","512","640","512","2048","256","true","fused","16"]
                bench=subprocess.Popen([str(ROOT/"target/release/examples/burst.exe"),*argv],cwd=home,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
                limit=time.monotonic()+45
                while not(home/("go.ready-"+str(bench.pid))).exists():
                    if bench.poll() is not None:raise RuntimeError(bench.stderr.read().decode(errors="replace"))
                    if time.monotonic()>limit:raise RuntimeError("load not ready")
                    time.sleep(.01)
            probes={"read":[],"audit":[]}
            for name,rate in [("read",200),("audit",40)]:
                th=threading.Thread(target=probe,args=(port,"/"+name,rate,gate,stop,probes[name]),daemon=True);th.start();threads.append(th)
            time.sleep(.2)
            srvproc=psutil.Process(server.pid);basecpu=srvproc.cpu_times()
            gate.set(); start=time.perf_counter()
            if busy:(home/"go").write_bytes(b"go")
            if not busy:time.sleep(5)
            else:
                limit=time.monotonic()+60
                while not(home/"done").exists():
                    if bench.poll() is not None:raise RuntimeError(bench.stderr.read().decode(errors="replace"))
                    if time.monotonic()>limit:raise RuntimeError("load timeout")
                    time.sleep(.01)
            end=time.perf_counter();endcpu=srvproc.cpu_times();stop.set()
            for th in threads:th.join(timeout=6)
            if any(th.is_alive() for th in threads):raise RuntimeError("probe not stopped")
            br=None
            if bench:
                stdout,stderr=bench.communicate(timeout=10)
                if bench.returncode:raise RuntimeError(stderr.decode(errors="replace"))
                br=json.loads(stdout)
                assert br["checksum"]==500034500000 and br["eventual_completed"]==1000000 and br["job_failed"]==0
            return {"mode":mode,"trial":number,"neighbor_affinity":cpus,"read_target_rps":200,"audit_target_rps":40,"window_seconds":end-start,
                    "neighbor_cpu_seconds":endcpu.user+endcpu.system-basecpu.user-basecpu.system,"neighbor_rss_mib":srvproc.memory_info().rss/1048576,"engine_generator":br,"raw_probes":probes}
        finally:
            stop.set();gate.set()
            for p in [bench,server]:
                if p and p.poll() is None:p.kill();p.wait()
            assert home.resolve()==home and home.parent==temp
if __name__=="__main__" and len(sys.argv)>1 and sys.argv[1]=="serve":
    serve(pathlib.Path(sys.argv[2]),list(map(int,sys.argv[3].split(","))))
elif __name__=="__main__":
    pin([4,6])
    data=[]
    sequence=["idle_shared","burst_shared","idle_reserved","burst_reserved_fast"]
    tuned=len(sys.argv)>1 and sys.argv[1]=="tuned"
    if tuned: sequence=["idle_reserved","burst_protected_wide","burst_reserved_fast","burst_protected_wide","burst_reserved_fast","idle_reserved"]
    suffix="-tuned" if tuned else ""
    for i,mode in enumerate(sequence):
        r=run(mode,i);data.append(r);b=r["engine_generator"] or {}
        print(mode,round(r["window_seconds"],3),"cpu%",b.get("logical_cpu_budget_pct_mean"),[(k,distr([x["request_ms"] for x in v if not x["error"]])) for k,v in r["raw_probes"].items()],flush=True)
        with open(ROOT/("docs/million-neighbor"+suffix+"-raw.json"),"w",encoding="utf-8") as f:json.dump(data,f,separators=(",",":"))
    agg={}
    for mode in sorted(set(sequence)):
        runs=[r for r in data if r["mode"]==mode];out={}
        for name in ["read","audit"]:
            samples=[x for r in runs for x in r["raw_probes"][name]];totalsec=sum(r["window_seconds"] for r in runs)
            out[name]={"n":len(samples),"rps":len(samples)/totalsec,"errors":sum(x["error"] is not None for x in samples)}
            for key in ["request_ms","scheduled_ms","send_late_ms","service_ms","fsync_ms"]:
                out[name][key]=distr([x[key] for x in samples if not x["error"]])
        engines=[r["engine_generator"] for r in runs if r["engine_generator"]]
        for key in ["total_seconds","logical_cpu_budget_pct_mean","process_cpu_user_kernel_seconds","wal_bytes","wal_commits","wal_sync_seconds","peak_working_set_engine_plus_load_generator_mib","job_failed","engine_rejected","submit_overload_attempts","wait_overload_attempts"]:
            if engines:out[key]=[r[key] for r in engines]
        if engines:out["wal_logical_MiB_per_second"]=[r["wal_bytes"]/1048576/r["total_seconds"] for r in engines]
        agg[mode]=out
    (ROOT/("docs/million-neighbor"+suffix+"-summary.json")).write_text(json.dumps(agg,indent=2),encoding="utf-8")
