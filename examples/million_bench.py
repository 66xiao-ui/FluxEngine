"""Controlled local synthetic burst; no external connections. Each run owns one fresh temp directory."""
import json, pathlib, subprocess, tempfile, argparse, os
r=pathlib.Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser();p.add_argument('stage');p.add_argument('--exe',default='burst');p.add_argument('--quick',action='store_true');p.add_argument('--stream',action='store_true');a=p.parse_args()
out=r/'docs'/('million-'+a.stage+'-raw.json')
if out.exists(): raise SystemExit('output exists; choose a new stage')
env=os.environ.copy()
if a.stream:env['FLUX_BENCH_STREAM']='1'
else:env.pop('FLUX_BENCH_STREAM',None)
cases=[('2c2g',200000,512),('2c2g',500000,512),('2c2g',1000000,512),('4c8g',1000000,256),('8c16g',1000000,128)]
if not a.quick:cases += [('2c2g',1000000,512)]
results=[]
for tier,n,pref in cases:
 args=[tier,'durable',n,3,512,pref,640,512,1536,256,'true','fused',16]
 with tempfile.TemporaryDirectory(prefix='flux-million-local-') as d:
  path=pathlib.Path(d).resolve()
  assert path.parent==pathlib.Path(tempfile.gettempdir()).resolve() and path.name.startswith('flux-million-local-')
  cp=subprocess.run([r/'target/release/examples'/f'{a.exe}.exe',*map(str,args)],cwd=path,env=env,capture_output=True,timeout=180)
  if cp.returncode: raise RuntimeError(cp.stderr.decode(errors='replace'))
  j=json.loads(cp.stdout); results.append({'args':args,'mode':'stream' if a.stream else 'materialized','raw':j})
  out.write_text(json.dumps(results,indent=2),encoding='utf-8')
  print(tier,n, 's',j['total_seconds'],'p99',j['arrival_to_result_read_ms']['p99'],'RSS',j['peak_working_set_engine_plus_load_generator_mib'],'wal',j['wal_bytes'],'sync',j['wal_sync_seconds'],'encode',j['wal_encode_seconds'],flush=True)
