# 后端接入（HTTP/1.1）

默认地址 http://127.0.0.1:8787，所有 /v1/ 接口必须带 `Authorization: Bearer <FLUX_TOKEN>`。不接受 URL 中的密钥。仅 /health 不鉴权（只显示引擎可用性，不暴露指标或记录）。
POST JSON 须有 Content-Type: application/json 和明确 Content-Length。支持 HTTP/1.1 keep-alive（每连接最多128次请求），不接受 chunked、Upgrade、Expect、绝对 URI、查询参数等。正常接入应使用本地服务或本机 TLS 反向代理，注意不要记录授权头或敏感 payload。

## 提交

POST /v1/jobs

```json
{
  "kind": "stats",
  "payload": [12, 18, 30],
  "shard_key": "business-customer-42",
  "idempotency_key": "unique-operation-id-500",
  "max_attempts": 3
}
```

kind（必填）必须是已注册处理器；payload 必填，为 JSON；shard_key 可选，最多256字节，决定分片。未给 shard_key 时使用幂等键或自增 ID。相同分片仅公平排队，不承诺执行/完成严格顺序。幂等键可选，最多256字节，整个实例的共享命名空间；强烈建议每次业务操作给出稳定唯一键。max_attempts 默认3，范围1..16（包含首次）。

HTTP 202:
```json
{"id":123,"deduplicated":false}
```
同一幂等键和同一请求（规范化后的 JSON 值比较）重试返回原 ID，其 deduplicated=true。参数不同则 HTTP 409。HTTP 202 仅确认接收，非处理成功；持久化模式已同步写入 WAL。在记录终态保留期到期并被回收后，幂等键失效，业务系统自身需保留更长期去重记录。

POST /v1/jobs/batch 接收任务数组，默认最多128项（Extreme可配置至512，另受字节预算限制）。HTTP 202 返回按原顺序的数组：

```json
[{"Ok":{"id":123,"deduplicated":false}},{"Err":{"code":"invalid","message":"unknown handler"}}]
```

此接口**允许部分成功**，不是业务原子事务；请检查每项结果，不能整批视为成功或失败。

## 低延迟直接响应与事件等待（不是 webhook）

**POST /v1/jobs/run**：参数与 POST /v1/jobs 完全相同。适合轻量计算、校验、转换、统计等，希望一次 HTTP 请求直接得到结果。
- 结果在接收后约1秒等待窗口内终态：HTTP 200，`{"receipt":{"id":123,"deduplicated":false},"job":{...完整终态记录...}}`。必须检查 job.status，200 可能代表任务 failed/cancelled，不等于业务成功。
- 超过等待窗口：HTTP 202，`{"receipt":{"id":123,"deduplicated":false},"status":"pending"}`，任务继续后台执行，不锁住客户端30秒；遇到等待器限额会在202中附上 wait_error 并保留已确认 ID。
- 接入本身超过2秒：HTTP 503，结果可能已接收但 ACK 未到；用原幂等键重试，严禁换新键。
- 这是响应式完成通知，不是主动向外部 URL 发送 webhook。没有未经验证的任意外部回调地址。若业务必须向另一服务推送，可在业务侧通过受信任固定目标和持久 outbox 做签名、重试及幂等，当前引擎没有该分布式网络投递功能。

**GET /v1/jobs/{id}/wait**：最长等待5秒，终态就立即响应200完整任务记录，无需不断轮询；超时则202 `{"id":123,"status":"pending"}`。下一次仍使用同一个ID。未找到404、等待器过载429。禁止新开无上限等待连接。Rust 对应 `client.wait(id, Duration::from_secs(1)).await`；Some(Job) 为终态，None 为等待超时。
完成通知经单写者事件驱动；durable 模式先成功同步落盘再通知，不为加速提前返回未持久化的“已完成”。

## 查询和取消

GET /v1/jobs/{id} 返回任务：id/spec/status/attempt/lane/shard/submitted_ms/updated_ms/available_ms/result/error。状态：
- queued：等待执行或重试（available_ms 表示最早可执行时间）
- running：已租约/派发至执行池（可能在池内部有界缓冲等待，不表示处理器已开始）
- succeeded：已成功且保存 result
- failed：永久错误或重试耗尽
- cancelled：等待中的任务取消
时间为 Unix 毫秒。running 且服务失联时，执行结果可能未知。业务系统只能在 succeeded 后取结果并做幂等写入。

POST /v1/jobs/{id}/cancel，Content-Length: 0。仅 queued 可取消；已在执行中不能强制中断，返回409。重复取消已取消任务可返回原记录。

GET /v1/metrics 返回本进程累计 accepted/deduplicated/rejected/completed/failed/retried/cancelled/recovered 及当前 active/queued/running_cpu/running_io/retained、waiting/peak_active/peak_leased/peak_waiting、wal_commits/wal_bytes/compactions、dispatch_batches，以及Extreme的 wal_events_written/wal_folded_events/wal_group_max/wal_encode_ns/wal_write_ns/wal_sync_ns 等。重启累计指标重置。队列等待时间为各次派发的毫秒累计与最大值，不是直方图或精确 P99。

## 状态码和故障处理
- 400 参数错误；401 鉴权失败；404 不存在/已回收；409 幂等冲突或状态不允许；413/431 正文/报头过大；415 非 JSON；429 队列/容量压力；503 引擎不可用或超时。
- 429 可延迟重试，建议指数退避与随机抖动。连接超时、503、提交响应丢失都可能是“接收结果未知”，必须使用原幂等键查询/重试，而不是换新键。
- 连接槽用尽时入口直接关闭新 TCP 连接，客户端也应做退避。
- Token 由调用方自己生成，不提供默认密码。单 Token 具有全实例读写权限，不能直接交给终端用户，也不能作为多租户安全隔离。

## 多语言调用
Python、Node.js 的示例位于 examples/python_client.py 与 examples/node_client.mjs。其他语言可使用标准 HTTP JSON 客户端。Rust 可直接调用库（见 examples/embed.rs），无需网络层。


Ultra 新增批量等待接口及资源限制见 [ULTRA_API.md](ULTRA_API.md)。
