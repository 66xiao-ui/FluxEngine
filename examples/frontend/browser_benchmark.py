"""Measure real isolated headless browser click→fetch→DOM→two frames on loopback.
Requires local Python playwright and an installed Chromium/Edge; no downloads.
"""
import json, os, pathlib, re, secrets, subprocess, sys, tempfile, time, shutil
from playwright.sync_api import sync_playwright, expect

ROOT=pathlib.Path(__file__).resolve().parents[2]
EXE=ROOT/"target"/"release"/("flux-engine.exe" if os.name=="nt" else "flux-engine")
EDGE=pathlib.Path(os.environ.get("FLUX_BROWSER_PATH") or (r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe" if os.name=="nt" else (shutil.which("chromium") or shutil.which("chromium-browser") or shutil.which("google-chrome") or "/missing-browser")))

def start(args,env):
    p=subprocess.Popen(args,cwd=ROOT,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                       creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
    line=p.stdout.readline();m=re.search(r"http://127\.0\.0\.1:\d+",line)
    if not m:
        p.kill();_,err=p.communicate(timeout=10);raise RuntimeError(line+err)
    return p,m.group(0)

def stop(p,graceful):
    if p.poll() is None:
        if graceful:
            p.stdin.write("quit\n");p.stdin.flush()
        else:p.terminate()
    try:p.communicate(timeout=10)
    except subprocess.TimeoutExpired:p.kill();p.communicate()
    if graceful and p.returncode:raise RuntimeError(f"engine exit {p.returncode}")

def percentile(values,p):
    from math import ceil
    a=sorted(values);return a[max(0,ceil(len(a)*p)-1)]

def stats(samples):
    return {k:{"p50":percentile([v[k] for v in samples],.50),"p95":percentile([v[k] for v in samples],.95),"p99":percentile([v[k] for v in samples],.99),"max":max(v[k] for v in samples)}
            for k in ("engine_ms","headers_ms","fetch_ms","json_dom_ms","frame_wait_ms","visible_ms")}

def measure(page,n):
    samples=[]
    for _ in range(n):
        page.locator("#calculate").click()
        expect(page.locator("#calculate")).to_be_enabled(timeout=10000)
        result=page.evaluate("() => window.fluxDemoMetrics")
        assert result["status"]=="succeeded",result
        assert page.locator("#sum").inner_text()=="100"
        assert page.locator("#status").inner_text()=="已完成"
        samples.append(result)
    return samples

def main():
    if not EDGE.is_file():raise SystemExit("No installed browser found; set FLUX_BROWSER_PATH to a local Chromium/Edge executable")
    results=[]
    with tempfile.TemporaryDirectory(prefix="FluxFrontendBench-") as tmp:
        with sync_playwright() as pw:
            browser=pw.chromium.launch(executable_path=str(EDGE),headless=True,args=["--no-proxy-server","--disable-background-networking","--no-first-run"])
            try:
                for mode in ("memory","durable"):
                    token=secrets.token_hex(32);env=os.environ.copy()
                    env.update({"FLUX_TOKEN":token,"FLUX_MODE":mode,"FLUX_DATA":str(pathlib.Path(tmp)/mode),"FLUX_BIND":"127.0.0.1:0","FLUX_CPU_WORKERS":"2","FLUX_IO_WORKERS":"1","FLUX_HTTP_JOBS_PER_SEC":"0","FLUX_PREFETCH":"8","FLUX_CPU_MESSAGE_BATCH":"1"})
                    engine,api=start([str(EXE)],env)
                    try:
                        env["FLUX_URL"]=api
                        bridge,web=start([sys.executable,str(pathlib.Path(__file__).with_name("bridge.py")),"--port","0"],env)
                        try:
                            page=browser.new_page(viewport={"width":1000,"height":850})
                            seen=[]
                            page.on("request",lambda req:seen.append((req.url,req.headers.get("authorization"))))
                            page.goto(web,wait_until="load")
                            assert token not in page.content()
                            # Three untimed warmup clicks for startup effects.
                            measure(page,3)
                            samples=measure(page,60)
                            results.append({"version":"0.4.0-million.1","system":sys.platform,"mode":mode,"simulated_extra_latency_ms":0,"n":len(samples),"metrics":stats(samples),"samples":samples})
                            if mode=="durable":
                                cdp=page.context.new_cdp_session(page);cdp.send("Network.enable")
                                # This is synthetic DevTools network latency, not an Internet RTT measurement.
                                for delay in (40,100):
                                    cdp.send("Network.emulateNetworkConditions",{"offline":False,"latency":delay,"downloadThroughput":10000000,"uploadThroughput":10000000})
                                    samples=measure(page,30)
                                    results.append({"version":"0.4.0-million.1","system":sys.platform,"mode":mode,"simulated_extra_latency_ms":delay,"n":len(samples),"metrics":stats(samples),"samples":samples})
                            assert all(url.startswith(web+"/") and auth is None for url,auth in seen),seen
                            page.screenshot(path=str(ROOT/"docs"/f"million-frontend-{mode}.png"),full_page=True)
                            page.close()
                        finally:stop(bridge,False)
                    finally:stop(engine,True)
            finally:browser.close()
    report=ROOT/"docs"/"million-frontend-latency-results.json"
    report.write_text(json.dumps(results,ensure_ascii=False,indent=2),encoding="utf-8")
    for r in results:print(json.dumps({k:v for k,v in r.items() if k!="samples"},ensure_ascii=False))
    print("Browser data stayed on same-origin business bridge; no engine token/header exposed.")
if __name__=="__main__":main()
