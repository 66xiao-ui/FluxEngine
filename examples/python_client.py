"""Python 3 标准库 HTTP 示例；运行前设置 FLUX_TOKEN。"""
import json, os, time, uuid
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

BASE = os.getenv("FLUX_URL", "http://127.0.0.1:8787")
TOKEN = os.environ["FLUX_TOKEN"]

def call(path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {"Authorization": "Bearer " + TOKEN}
    if body is not None: headers["Content-Type"] = "application/json"
    with urlopen(Request(BASE + path, data=body, headers=headers), timeout=12) as response:
        return json.load(response)

job = {"kind":"stats", "payload":[1, 5, 7],
       "idempotency_key":"python-example-" + uuid.uuid4().hex}
# 实际业务须在业务记录中持久保存此键和请求，重试时不生成新键。
for attempt in range(6):
    try:
        ack = call("/v1/jobs", job)
        break
    except HTTPError as e:
        if e.code not in (429, 503) or attempt == 5: raise
    except (URLError, TimeoutError):
        if attempt == 5: raise
    time.sleep(min(0.25 * 2**attempt, 4))
print("accepted", ack)
for _ in range(100):
    state = call(f"/v1/jobs/{ack['id']}/wait")
    if state["status"] in ("succeeded", "failed", "cancelled"):
        print(state)
        break
    time.sleep(0.1)
else:
    raise TimeoutError("still processing; save ID and continue polling later")
