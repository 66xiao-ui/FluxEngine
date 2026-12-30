"""Reproducible local HTTP and full million-record reopen checks."""
import json, pathlib, subprocess, tempfile, os
r=pathlib.Path(__file__).resolve().parents[1]
def run(name,args,env):
 with tempfile.TemporaryDirectory(prefix='flux-million-entry-') as d:
  path=pathlib.Path(d).resolve();assert path.parent==pathlib.Path(tempfile.gettempdir()).resolve() and path.name.startswith('flux-million-entry-')
  q=subprocess.run([r/'target/release/examples'/f'{name}.exe',*map(str,args)],cwd=path,env=env,capture_output=True,timeout=240)
  if q.returncode:raise RuntimeError(q.stderr.decode(errors='replace'))
  return json.loads(q.stdout)
env=os.environ.copy()
env.update(FLUX_BENCH_STREAM='1',FLUX_BENCH_COMPACT='1',FLUX_BENCH_DISPATCH='1024',FLUX_BENCH_VERIFY_REOPEN='1')
a=['2c2g','durable',1000000,3,512,512,640,512,2048,256,'true','fused',16]
j=run('burst',a,env);(r/'docs/million-reopen-raw.json').write_text(json.dumps(j,indent=2),encoding='utf-8')
print('million run seconds',j['total_seconds'],'reopen',j['reopen_check'],flush=True)
results=[]
for n,c in [(500,1),(3000,64),(500,1),(3000,64)]:
 j=run('latency',['http-run-durable',n,c],os.environ.copy());results.append(j)
 (r/'docs/million-http-raw.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
 print('HTTP',j,flush=True)
