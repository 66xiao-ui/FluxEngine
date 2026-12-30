// Node.js 18+; 设置 FLUX_TOKEN 后运行 node examples/node_client.mjs
import { randomUUID } from "node:crypto";
const base = process.env.FLUX_URL ?? "http://127.0.0.1:8787";
const token = process.env.FLUX_TOKEN;
if (!token) throw new Error("FLUX_TOKEN required");
async function call(path, payload) {
  const r = await fetch(base + path, {
    method: payload === undefined ? "GET" : "POST",
    headers: {Authorization: "Bearer " + token, ...(payload === undefined ? {} : {"Content-Type":"application/json"})},
    body: payload === undefined ? undefined : JSON.stringify(payload),
    signal: AbortSignal.timeout(12000),
  });
  const data = await r.json();
  if (!r.ok) throw Object.assign(new Error(JSON.stringify(data)), {status:r.status});
  return data;
}
const sleep = ms => new Promise(r => setTimeout(r,ms));
// 真实业务请持久保存幂等键，跨进程重试保持不变。
const job = {kind:"group_count",payload:["a","a","b"],idempotency_key:"node-example-" + randomUUID()};
let ack;
for(let i=0;i<6;i++){
  try { ack=await call("/v1/jobs",job); break; }
  catch(e){if(i===5 || (e.status && ![429,503].includes(e.status))) throw e; await sleep(Math.min(250*2**i,4000));}
}
console.log(ack);
for(let i=0;i<100;i++){
  const state=await call("/v1/jobs/"+ack.id+"/wait");
  if(["succeeded","failed","cancelled"].includes(state.status)){console.log(state);process.exit(0);}
  await sleep(100);
}
throw new Error("Still processing; save ID and query later");
