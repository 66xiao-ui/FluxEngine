"""Explicit local tuning sweep, bounded independent temp datasets and same stats tasks."""
from pathlib import Path
import json, subprocess, os, tempfile
r=Path(__file__).resolve().parents[1]
out=r/'docs/million-tune-raw.json'
assert not out.exists()
cases=[
('2c2g',3,512,1024,1536),('2c2g',3,512,1024,2048),
('2c2g',4,512,1024,2048),('4c8g',3,256,1024,2048),
('8c16g',3,128,1024,2048),('2c2g',3,512,1024,2048)
]
results=[]
for tier,producers,pre,disp,commit in cases:
 env=os.environ.copy();env.update(FLUX_BENCH_DISPATCH=str(disp),FLUX_BENCH_COMPACT='1',FLUX_BENCH_STREAM='1')
 args=[tier,'durable',1000000,producers,512,pre,640,512,commit,256,'true','fused',16]
 with tempfile.TemporaryDirectory(prefix='flux-million-tune-') as d:
  path=Path(d).resolve()
  assert path.parent==Path(tempfile.gettempdir()).resolve() and path.name.startswith('flux-million-tune-')
  cp=subprocess.run([r/'target/release/examples/burst.exe',*map(str,args)],cwd=path,env=env,capture_output=True,timeout=180)
  if cp.returncode:raise RuntimeError(cp.stderr.decode(errors='replace'))
  j=json.loads(cp.stdout)
  results.append({'args':args,'dispatch':disp,'stream':True,'raw':j})
  out.write_text(json.dumps(results,indent=2),encoding='utf-8')
  print(tier,producers,disp,commit,'s',j['total_seconds'],'p99',j['arrival_to_result_read_ms']['p99'],'RSS',j['peak_working_set_engine_plus_load_generator_mib'],'wal',j['wal_bytes'],'sync',j['wal_sync_seconds'],'maxdisp',j['max_dispatch_batch'],flush=True)
