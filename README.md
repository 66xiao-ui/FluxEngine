# FluxEngine · 通用高并发数据处理引擎 0.4.0-million.1

当前版本：[使用规则与 Windows / Linux 百万任务实测](使用规则与百万数据测试报告.md) · [新接口与兼容性](docs/ULTRA_API.md)。所有测量均为独立本地合成任务，不等于百万真实在线用户。

本仓库仅含源码、配置示例、测试和文档，无预编译可执行文件。主要改动：批量登记、逐项返回结果的等待接口；针对短 CPU 任务的可选有界消息合批；持久成功状态的紧凑编码；独立网关入口节流器。无须 Redis/Kafka/MySQL。首次启动使用新的 `FLUX_DATA` 目录，默认 `data-ultra`。

**不要把此程序指向旧数据目录。** Ultra 使用独立 FLUXWAL3 格式；v0.2 的 FLUXWAL2 不会被自动转换，旧程序也不能打开新版日志。两个版本的服务不得共用数据目录。原 API 的单条成功语义保持不变：先持久化租约再执行处理器，终态先同步落盘再返回。Linux 可按源码构建，未在本项目的 Windows 基准中充当 Linux 实测。

这是独立 Rust 项目，可嵌入任意 Rust 后端，也可作为后端内部 HTTP 服务，由 Node.js、Go、Java、Python、PHP 等业务系统投递任务、查询结果。并不是订单系统或数据库，也不是将 Kafka/Redis 套一层壳。

## 特点
- 自主调度：稳定哈希分片、就绪分片公平轮转、CPU/阻塞 I/O 两类独立有界执行池、按剩余执行槽自适应批派发。
- 有界队列、活跃/保留任务上限、输入/结果字节限制、接入连接数限制；压力过高立即拒绝并提示退避，不无限堆积。
- 幂等键、指数退避和抖动、有限尝试、失败保留、排队取消、任务状态与统计。
- 可选内存模式及自主校验帧 WAL 持久化模式（批提交同步落盘、单目录独占锁、压缩、截断尾恢复、损坏拒绝启动）。
- 多语言 HTTP 接入：异步投递/批投递、查状态、事件等待、一次请求提交并短时等结果、取消、指标。内置 echo、sha256、stats、group_count、project、sleep_echo（仅演示模拟 I/O），实际业务通过 Rust 注册自己的处理器。
- 默认回环绑定和强制 Bearer Token，严控 HTTP 报文/超时；不把明文管理 API 发布到公网。

共享网站服务器的独立启动方式见 [跨平台部署与中间件取舍](docs/CROSS_PLATFORM_AND_MIDDLEWARE.md)；对接现有业务前先按真实业务时延校准额度。

## 快速开始（Windows PowerShell）

```powershell
cd .\FluxEngine
cargo build --release --locked
$secret=[byte[]]::new(32)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($secret)
$env:FLUX_TOKEN=[Convert]::ToHexString($secret)
$env:FLUX_MODE='durable'
$env:FLUX_DATA='data-ultra'
.\target\release\flux-engine.exe
```

在另一个 PowerShell 窗口把同一个 Token 作为环境变量配置好，然后：
```powershell
Invoke-RestMethod -Uri 'http://127.0.0.1:8787/v1/jobs' -Method Post -Headers @{Authorization="Bearer $env:FLUX_TOKEN"} -ContentType 'application/json' -Body '{"kind":"stats","payload":[1,2,3],"idempotency_key":"demo-stats-01"}'
# 返回 id 后查询：将 1 改为实际 ID
Invoke-RestMethod -Uri 'http://127.0.0.1:8787/v1/jobs/1/wait' -Headers @{Authorization="Bearer $env:FLUX_TOKEN"}
```

Linux/macOS 同样使用 Cargo（Rust 1.89+）：`cargo build --release --locked`，随机密钥可用 `openssl rand -hex 32`。启动入口 `./target/release/flux-engine`。Linux 已在独立云机完成构建、29项回归和百万合成持久化测试；详见报告第7节。未测试生产服务器。

在服务控制台输入 `quit` 可进行优雅停止：停止接入，等待已派发的处理器完成，未派发任务留在持久化 WAL 中。未输入 quit 的强制结束由持久化模式恢复；内存模式会丢失所有状态。

## 接入与使用说明
- [当前版本使用规则与 Windows / Linux 性能报告](使用规则与百万数据测试报告.md)
- [Windows/Linux 自建及外部中间件权衡](docs/CROSS_PLATFORM_AND_MIDDLEWARE.md)
- [HTTP API 和多语言示例](docs/API.md)
- [算法、并发语义、持久化与系统边界](docs/ARCHITECTURE.md)
- Rust 自定义处理器：`cargo run --locked --example embed`
- 功能、故障、HTTP 测试：`cargo test --locked -- --test-threads=1`
- 本地合成性能测量：`cargo run --release --locked --example benchmark -- memory 20000 64 8 8`

## 配置（环境变量）

|配置|默认|说明|
|---|---|---|
|FLUX_TOKEN|必填|至少32个可打印非空格ASCII字符；从密钥管理或环境注入，不进日志/代码|
|FLUX_BIND|127.0.0.1:8787|只允许回环 IP；同主机服务可直连|
|FLUX_MODE|durable|durable 或 memory|
|FLUX_DATA|data-ultra|独立工作目录，含 WAL；禁止多个进程同时使用同一目录|
|FLUX_CPU_WORKERS|逻辑核数，最多16|CPU 处理器线程|
|FLUX_IO_WORKERS|8|阻塞 I/O 处理器线程|
|FLUX_PREFETCH|8|每 CPU 线程预取租约数1～512，I/O 最多2；设1获得最严格派送窗口；轻任务耐久批量可按压测提高|
|FLUX_CPU_MESSAGE_BATCH|1|CPU任务消息包上限1～32；仅短小同质任务建议调高|
|FLUX_HTTP_JOBS_PER_SEC|0（不启用）|服务端每监听器全局 HTTP 投递额度；超额直接429，不阻塞查询|
|FLUX_HTTP_BURST_JOBS|max_batch|启用额度后的初始/累积信用上限；单请求大于该值返回400，请拆批|
|FLUX_SHARDS|64|分片数|
|FLUX_MAX_ACTIVE|4096|排队、重试及执行中的任务总数|
|FLUX_MAX_RECORDS|8192|包含完成历史的最大记录数|
|FLUX_RETENTION_SEC|3600|终态记录与幂等键保留时长|
|FLUX_MAX_BATCH|128|提交与一次调度批上限1～512（另受字节预算）|
|FLUX_WAL_COMMIT_EVENTS|512|WAL提交组软目标1～2048，受保守字节预算限制|
|FLUX_WAL_FRAME_EVENTS|128|WAL校验帧事件目标1～256，受字节限制|
|FLUX_WAL_FOLD_NEW|true|折叠同一未提交组的首次接收+派发状态；不改变sync语义|
|FLUX_COMMAND_CAPACITY|256|待处理命令上限|
|FLUX_MAX_WAITERS|1024|终态等待器全局上限（每个任务最多32）|
|FLUX_MAX_PAYLOAD_BYTES|16384|单任务 JSON 输入大小上限|
|FLUX_MAX_RESULT_BYTES|16384|单任务 JSON 结果大小上限|
|FLUX_CONNECTIONS|128|并发 HTTP 连接上限|
|FLUX_HTTP_MAX_BODY|262144|单 HTTP 请求正文上限|
|FLUX_HTTP_THREADS|4|异步网络运行时线程数|
|FLUX_COMPACT_AFTER_BYTES|67108864|WAL 超过新增阈值时尝试压缩|
|FLUX_MAX_WAL_BYTES|1073741824|WAL 硬上限，超限停止并拒绝确认，避免无限写盘|

队列大小并不是越大越好。启动会检查配置上限，HTTP 连接、请求、控制队列以及存储数据都有预算。数据和任务体积会决定实际 RSS，切勿把理论记录上限当成内存承诺。

## 生产接入前

此版本是可运行、经测试的单进程基础引擎。它不包含多主节点共识、副本/容灾、租户级授权、TLS、业务数据事务、分布式事务、跨分片严格顺序、硬实时保证，也不保证外部副作用 exactly-once。需要分布式部署时，应把同一幂等域稳定路由到一个权威实例，并使用业务端幂等事务及可恢复存储；不要把单机压测数值直接乘实例数当作线上保证。公开互联网服务应使用成熟的 HTTP/TLS 网关、审计、独立鉴权与防重放措施，不能直接公开本项目的内部端口。


## 0.4.0-million.1
Windows 2逻辑核百万耐久任务7.240–8.103秒；本地单浏览器汇总可见8.171秒。Linux 独立云机2逻辑核/2GiB进程虚址上限百万测试41.888–52.540秒，RSS约540–556MiB。两环境资源不同，不能把数据等同生产SLA。详见 [完整实测报告](使用规则与百万数据测试报告.md)。

## License / 许可证

Copyright (c) 2026 66xiao-ui.

FluxEngine is licensed under the [MIT License](LICENSE). SPDX: `MIT`.

MIT 允许使用、二次开发、复制、修改及再分发（包括商业用途），分发时应保留原版权声明和许可文本；软件按原样提供，无担保。第三方依赖继续遵循各自的许可证和通知义务（包括其自身的 Apache-2.0 等许可）。历史测试报告中“尚未指定许可证”是历史记录，以本节及当前许可文件为准。

官方标准文本：[SPDX MIT](https://spdx.org/licenses/MIT.html)。
