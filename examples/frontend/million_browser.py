"""Local-only real browser aggregate display of one million synthetic results.
Not one million browsers or HTTP per-task requests. No external requests permitted."""
import json, os, pathlib, subprocess, tempfile, threading, time, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from playwright.sync_api import sync_playwright
ROOT=pathlib.Path(__file__).resolve().parents[2]
EXE=ROOT/'target/release/examples/burst.exe'
EDGE=pathlib.Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe")
HTML="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>FluxEngine Million 本地实测</title><style>
body{font-family:system-ui,'Microsoft YaHei',sans-serif;background:#f4f7fb;color:#15243c;padding:35px}
main{max-width:920px;margin:auto;background:#fff;padding:30px;border-radius:16px;box-shadow:0 12px 40px #19325212}
h1{font-size:27px;margin-top:0}button{background:#1565c0;border:0;border-radius:9px;color:#fff;padding:12px 20px;font-size:16px}
.cards{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;margin:20px 0}.card{background:#eef4fb;border-radius:10px;padding:15px}strong{display:block;font-size:25px;color:#164e83;margin-top:8px}
small,p{color:#5a6a7e}label{display:block;margin:6px 0}
</style><main><h1>FluxEngine · 100万任务返回总览</h1><p>Windows 本地，2逻辑CPU亲和，持久化确认，不使用外部中间件。浏览器仅显示汇总，并非100万真实网页连接。</p><button id="run">开始百万数据测试</button><p id="status">等待点击</p><div class="cards"><div class="card">提交任务<strong id="total">—</strong></div><div class="card">已完成<strong id="done">—</strong></div><div class="card">失败<strong id="failed">—</strong></div><div class="card">后端全部完成<strong id="backend">—</strong></div><div class="card">P99 后端返回<strong id="p99">—</strong></div><div class="card">浏览器看到结果<strong id="visible">—</strong></div></div><label>结果合计：<b id="sum">—</b></label><label>峰值工作集：<b id="rss">—</b></label><p>每任务结果都逐一核对，含持久化同步。此页只返回一份汇总JSON。</p></main><script>
const $=x=>document.getElementById(x); const fmt=x=>Number(x).toLocaleString('en-US');let metrics;
$('run').onclick=async()=>{const start=performance.now();$('run').disabled=true;$('status').textContent='正在运行…';
try{const res=await fetch('/run',{method:'POST'});const headers=performance.now();if(!res.ok)throw Error('HTTP '+res.status);
const j=await res.json();const jsonAt=performance.now();$('total').textContent=fmt(j.jobs);$('done').textContent=fmt(j.eventual_completed);
$('failed').textContent=j.job_failed;$('backend').textContent=j.total_seconds.toFixed(3)+' s';$('p99').textContent=(j.arrival_to_result_read_ms.p99/1000).toFixed(3)+' s';
$('sum').textContent=fmt(j.checksum);$('rss').textContent=j.peak_working_set_engine_plus_load_generator_mib.toFixed(1)+' MiB';
$('status').textContent='已返回并渲染';const dom=performance.now();await new Promise(requestAnimationFrame);await new Promise(requestAnimationFrame);
const visible=performance.now();$('visible').textContent=((visible-start)/1000).toFixed(3)+' s';
window.fluxMillionMetrics={http_headers_ms:headers-start,http_json_ms:jsonAt-start,dom_ms:dom-jsonAt,two_frames_ms:visible-dom,click_visible_ms:visible-start,report:j};
}catch(e){$('status').textContent=String(e);window.fluxMillionMetrics={error:String(e)}}finally{$('run').disabled=false;}};
</script>"""
lock=threading.Lock()
args=['2c2g','durable','1000000','3','512','512','640','512','2048','256','true','fused','16']
class H(BaseHTTPRequestHandler):
 def log_message(self,*a):pass
 def local(self):return self.headers.get('Host')==f'127.0.0.1:{self.server.server_port}'
 def emit(self,status,b,mime):
  self.send_response(status);self.send_header('Content-Type',mime);self.send_header('Content-Length',str(len(b)));self.send_header('Cache-Control','no-store');self.end_headers();self.wfile.write(b)
 def do_GET(self):
  if self.local() and self.path=='/':self.emit(200,HTML.encode(),'text/html; charset=utf-8')
  else:self.emit(404,b'', 'text/plain')
 def do_POST(self):
  if not self.local() or self.path!='/run' or self.headers.get('Origin')!=f'http://127.0.0.1:{self.server.server_port}':self.emit(403,b'','text/plain');return
  if not lock.acquire(blocking=False):self.emit(429,b'','text/plain');return
  try:
   env=os.environ.copy();env.update(FLUX_BENCH_STREAM='1',FLUX_BENCH_COMPACT='1',FLUX_BENCH_DISPATCH='1024');env.pop('FLUX_BENCH_VERIFY_REOPEN',None)
   with tempfile.TemporaryDirectory(prefix='flux-million-browser-') as d:
    path=pathlib.Path(d).resolve();assert path.parent==pathlib.Path(tempfile.gettempdir()).resolve() and path.name.startswith('flux-million-browser-')
    cp=subprocess.run([EXE,*args],cwd=path,env=env,capture_output=True,timeout=180)
    if cp.returncode:raise RuntimeError(cp.stderr.decode(errors='replace'))
    j=json.loads(cp.stdout);assert j['eventual_completed']==1000000 and j['job_failed']==0 and j['checksum']==500034500000
    b=json.dumps(j).encode();self.emit(200,b,'application/json')
  except Exception as e:self.emit(500,str(e).encode(),'text/plain')
  finally:lock.release()
def main():
 with ThreadingHTTPServer(('127.0.0.1',0),H) as server:
  t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
  url=f'http://127.0.0.1:{server.server_port}'
  try:
   with sync_playwright() as pw:
    browser=pw.chromium.launch(executable_path=str(EDGE),headless=True,args=['--no-proxy-server','--disable-background-networking','--no-first-run'])
    try:
     page=browser.new_page(viewport={'width':1100,'height':800})
     page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(url+'/') else route.abort())
     page.goto(url);page.locator('#run').click();page.wait_for_function('window.fluxMillionMetrics !== undefined',timeout=180000)
     data=page.evaluate('window.fluxMillionMetrics');assert 'error' not in data,data
     assert page.locator('#done').inner_text()=='1,000,000' and page.locator('#failed').inner_text()=='0'
     (ROOT/'docs/million-browser-aggregate-raw.json').write_text(json.dumps(data,indent=2),encoding='utf-8')
     page.screenshot(path=str(ROOT/'docs/million-browser-aggregate.png'),full_page=True)
     print('backend',data['report']['total_seconds'],'browser_visible_ms',data['click_visible_ms'],'HTTP body done ms',data['http_json_ms'],flush=True)
    finally:browser.close()
  finally:server.shutdown();t.join()
if __name__=='__main__':main()

