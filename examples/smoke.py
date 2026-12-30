"""Actual release binary smoke test, isolated loopback and temporary durable state."""
import json, os, pathlib, re, secrets, subprocess, sys, tempfile, time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = pathlib.Path(__file__).resolve().parents[1]
EXE = ROOT / "target" / "release" / ("flux-engine.exe" if os.name == "nt" else "flux-engine")

def start(env):
    p = subprocess.Popen([str(EXE)], cwd=ROOT, env=env, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                         creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
    line = p.stdout.readline()
    match = re.search(r"http://(127\.0\.0\.1:\d+)", line)
    if not match:
        p.kill()
        _, err = p.communicate(timeout=10)
        raise RuntimeError(f"server did not start: {line} {err}")
    return p, "http://" + match.group(1)

def call(base, token, path, data=None):
    body = json.dumps(data).encode() if data is not None else None
    headers = {"Authorization":"Bearer "+token}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = Request(base+path, data=body, headers=headers)
    with urlopen(req, timeout=10) as r:
        return r.status, json.load(r)

def stop(p):
    if p.poll() is None:
        p.stdin.write("quit\n")
        p.stdin.flush()
    try:
        _, err = p.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        p.kill()
        p.communicate()
        raise
    if p.returncode:
        raise RuntimeError(f"server exit {p.returncode}: {err}")

def main():
    target = ROOT/"target"
    token = secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="flux-smoke-", dir=target) as folder:
        env = os.environ.copy()
        env.update({"FLUX_TOKEN":token,"FLUX_BIND":"127.0.0.1:0","FLUX_MODE":"durable","FLUX_DATA":folder,"FLUX_CPU_WORKERS":"2","FLUX_IO_WORKERS":"2"})
        p, base = start(env)
        try:
            status, result = call(base,token,"/v1/jobs/run",{"kind":"stats","payload":[1,2,3],"idempotency_key":"binary-smoke-1"})
            assert status == 200 and result["job"]["result"]["sum"] == 6 and result["job"]["status"] == "succeeded", result
            ident = result["receipt"]["id"]
            env["FLUX_URL"] = base
            py = subprocess.run([sys.executable, str(ROOT/"examples"/"python_client.py")],env=env,capture_output=True,text=True,timeout=20,check=True)
            assert "succeeded" in py.stdout
            print("Python example: succeeded")
            try:
                js = subprocess.run(["node", str(ROOT/"examples"/"node_client.mjs")],env=env,capture_output=True,text=True,timeout=20,check=True)
                assert "succeeded" in js.stdout
                print("Node example: succeeded")
            except FileNotFoundError:
                print("Node executable not available; Node example not tested")
        finally:
            stop(p)
        p, base = start(env)
        try:
            status,state=call(base,token,f"/v1/jobs/{ident}/wait")
            assert status==200 and state["result"]["sum"]==6
            status,dup=call(base,token,"/v1/jobs",{"kind":"stats","payload":[1,2,3],"idempotency_key":"binary-smoke-1"})
            assert status==202 and dup["id"]==ident and dup["deduplicated"]
            print("Release executable: /run result, graceful stop, persisted result and idempotency after restart verified.")
        finally:
            stop(p)
    with tempfile.TemporaryDirectory(prefix="flux-budget-smoke-", dir=target) as folder:
        env.update({"FLUX_DATA":folder, "FLUX_HTTP_JOBS_PER_SEC":"1","FLUX_HTTP_BURST_JOBS":"2"})
        p,base=start(env)
        try:
            job={"kind":"stats","payload":[1,2]}
            sc, rows=call(base,token,"/v1/jobs/batch",[job,job])
            assert sc==202 and len(rows)==2, rows
            for path,body,code in [("/v1/jobs",job,429), ("/v1/jobs/run",job,429), ("/v1/jobs/batch",[job]*3,400)]:
                try: call(base,token,path,body); raise AssertionError("budget unexpectedly admitted")
                except HTTPError as err:
                    assert err.code==code
                    if code==429: assert err.headers["Retry-After"]=="1"
                    err.close()
            sc,res=call(base,token,"/v1/jobs/watch",[r["Ok"]["id"] for r in rows])
            assert sc==200 and all(x["job"]["result"]["sum"]==3 for x in res["items"])
            sc,m=call(base,token,"/v1/metrics")
            assert sc==200
            time.sleep(1.08)
            sc,result=call(base, token,"/v1/jobs/run",job)
            assert sc==200 and result["job"]["result"]["sum"]==3
            print("Release HTTP ingress: batch costs two logical jobs, submit/run immediately return 429, oversize returns 400, reads stay open, budget refills.")
        finally: stop(p)
if __name__ == "__main__":
    main()
