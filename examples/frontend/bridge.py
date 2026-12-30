"""Local-only same-origin business bridge. Never exposes FLUX_TOKEN to the browser."""
import argparse, json, os, pathlib, re, threading, time, uuid, http.client, queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

HERE = pathlib.Path(__file__).resolve().parent
TOKEN = os.environ.get("FLUX_TOKEN","")
ENGINE = os.environ.get("FLUX_URL","http://127.0.0.1:8787")
u=urlsplit(ENGINE)
if u.scheme!="http" or u.hostname!="127.0.0.1" or not u.port or u.path not in ("","/") or u.query or u.fragment or u.username:
    raise SystemExit("FLUX_URL must be a local http://127.0.0.1:<port>")
if len(TOKEN)<32: raise SystemExit("FLUX_TOKEN required")
ENGINE=f"http://127.0.0.1:{u.port}"
pool=queue.LifoQueue(maxsize=8)  # reuse only local trusted engine connections
requests={}
lock=threading.Lock()
TTL=900
MAX_REQUESTS=1024
JSON_LIMIT=1024

def engine(path, payload=None):
    body=json.dumps(payload,separators=(",",":")).encode() if payload is not None else None
    headers={"Authorization":"Bearer "+TOKEN,"Connection":"keep-alive"}
    if body is not None: headers["Content-Type"]="application/json"
    t=time.perf_counter()
    try:
        conn,last=pool.get_nowait()
        if time.monotonic()-last>3:conn.close()
    except queue.Empty: conn=http.client.HTTPConnection("127.0.0.1",u.port,timeout=7)
    reusable=False
    try:
        conn.request("POST" if body is not None else "GET",path,body=body,headers=headers)
        r=conn.getresponse()
        raw=r.read(65537)
        if len(raw)>65536: raise RuntimeError("engine response too large")
        reusable=True
        if r.status not in (200,202):return r.status,{"error":"engine rejected or unavailable; retry same operation ID"},(time.perf_counter()-t)*1000
        return r.status,json.loads(raw),(time.perf_counter()-t)*1000
    except (OSError,http.client.HTTPException,TimeoutError,RuntimeError,ValueError):
        return 503,{"error":"engine unavailable or response unknown"},(time.perf_counter()-t)*1000
    finally:
        if reusable:
            try:pool.put_nowait((conn,time.monotonic()))
            except queue.Full:conn.close()
        else:conn.close()

def safe_result(data, request_id, elapsed):
    status=data.get("status","pending")
    out={"request_id":request_id,"status":status,"engine_ms":elapsed}
    if status=="succeeded":
        result=data.get("result",{})
        out["result"]={k:result[k] for k in ("count","sum","min","max","mean")}
    elif status in ("failed","cancelled"): out["error"]="task did not succeed"
    return out

class Server(ThreadingHTTPServer):
    daemon_threads=True
    allow_reuse_address=False
    slots=threading.BoundedSemaphore(32)
    def process_request(self,request,client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request);return
        try: super().process_request(request,client_address)
        except Exception:
            self.slots.release();raise
    def process_request_thread(self,request,client_address):
        try: super().process_request_thread(request,client_address)
        finally: self.slots.release()

class Handler(BaseHTTPRequestHandler):
    protocol_version="HTTP/1.1"
    def setup(self):
        super().setup();self.connection.settimeout(3)
    def log_message(self,*args): pass
    def emit(self,status,data,mime="application/json; charset=utf-8"):
        if not isinstance(data,bytes): data=json.dumps(data,separators=(",",":")).encode()
        self.send_response(status);self.send_header("Content-Type",mime);self.send_header("Content-Length",str(len(data)))
        self.send_header("Cache-Control","no-store");self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Content-Security-Policy","default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
        self.send_header("Connection","close");self.end_headers();self.wfile.write(data);self.close_connection=True
    def same_origin(self):
        expected=f"127.0.0.1:{self.server.server_port}"
        return self.headers.get("Host")==expected and self.headers.get("Origin") in (None,"http://"+expected)
    def do_GET(self):
        if not self.same_origin(): self.emit(403,{"error":"invalid origin"});return
        static={"/":("index.html","text/html; charset=utf-8"),"/demo.js":("demo.js","text/javascript; charset=utf-8"),"/demo.css":("demo.css","text/css; charset=utf-8")}
        if self.path in static:
            n,m=static[self.path];self.emit(200,(HERE/n).read_bytes(),m);return
        m=re.fullmatch(r"/api/stats/([a-f0-9-]{36})/wait",self.path)
        if not m: self.emit(404,{"error":"not found"});return
        rid=m.group(1)
        with lock:
            item=requests.get(rid)
            if item and time.monotonic()-item[1]>TTL: requests.pop(rid,None);item=None
        if not item: self.emit(404,{"error":"operation unknown or expired"});return
        code,data,ms=engine(f"/v1/jobs/{item[0]}/wait")
        self.emit(code,safe_result(data,rid,ms) if code in (200,202) else data)
    def do_POST(self):
        if not self.same_origin(): self.emit(403,{"error":"invalid origin"});return
        if self.path!="/api/stats":self.emit(404,{"error":"not found"});return
        if self.headers.get("Transfer-Encoding") or self.headers.get_content_type()!="application/json":
            self.emit(415,{"error":"JSON body required"});return
        lengths=self.headers.get_all("Content-Length",[])
        try:
            if len(lengths)!=1 or not lengths[0].isdigit(): raise ValueError
            length=int(lengths[0])
            if not 1<=length<=JSON_LIMIT: self.emit(413,{"error":"body size limit"});return
            data=json.loads(self.rfile.read(length))
            if not isinstance(data,dict) or set(data)!={"request_id","numbers"}: raise ValueError
            rid=data["request_id"];nums=data["numbers"]
            if not isinstance(rid,str) or str(uuid.UUID(rid))!=rid:raise ValueError
            if not isinstance(nums,list) or not 1<=len(nums)<=64 or any(type(n)!=int or abs(n)>1000000000 for n in nums):raise ValueError
        except(ValueError,TypeError,TimeoutError): self.emit(400,{"error":"invalid input"});return
        with lock:
            now=time.monotonic()
            for k,(_,t) in list(requests.items()):
                if now-t>TTL:requests.pop(k,None)
            if rid not in requests and len(requests)>=MAX_REQUESTS:self.emit(429,{"error":"demo operation limit"});return
        code,data,ms=engine("/v1/jobs/run",{"kind":"stats","payload":nums,"idempotency_key":"frontend-demo:"+rid,"shard_key":"demo:"+rid})
        if code not in (200,202):self.emit(code,data);return
        jid=data["receipt"]["id"]
        with lock:
            requests[rid]=(jid,time.monotonic())
            if len(requests)>MAX_REQUESTS:requests.pop(next(iter(requests)))
        self.emit(code,safe_result(data.get("job",{"status":"pending"}),rid,ms))
    def do_OPTIONS(self):self.emit(405,{"error":"cross-origin calls disabled"})

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--port",type=int,default=8090);args=p.parse_args()
    with Server(("127.0.0.1",args.port),Handler) as s:
        print(f"Frontend demo listening at http://127.0.0.1:{s.server_port}",flush=True)
        try:s.serve_forever()
        except KeyboardInterrupt:pass
