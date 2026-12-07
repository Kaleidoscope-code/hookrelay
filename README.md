# HookRelay — 高可靠异步 Webhook 事件投递与重试调度引擎

聚焦 **Go 原生并发工程、事务性任务落盘、连续分区位点确认、非破坏性租约延迟重试、按 Endpoint 并发隔离与熔断、租户安全与 SSRF 防护、可拆解 `pprof` 性能调优** 的 Webhook 分发基础设施。

---

## 系统架构

```mermaid
flowchart LR
    Producer["业务上游"] -->|"POST /api/v1/events (X-API-Key + event_id)"| API["Gin 接入层"]
    API -->|"L1 本地 + L2 Redis + singleflight"| Cache["多级订阅缓存"]
    API -->|"单事务写入 Event + DeliveryTaskRecords"| MySQL["MySQL 8 (持久任务源)"]
    MySQL -->|"Task Sweeper 租约领取 PENDING / 过期 DISPATCHED"| Kafka["Kafka (KRaft)"]
    Kafka -->|"PartitionOffsetTracker 连续分区确认"| Pool["有界 Go Worker Pool"]
    Pool -->|"Bulkhead 信号量 + 出口限流 + 三态熔断 + SSRF DialContext"| Target["下游 Webhook (携带稳定 X-Hook-Task-ID)"]
    Pool -->|"持久化 RETRY_WAIT + 指数退避 Jitter"| DelayQ["Redis ZSet + Lua 租约延迟队列 (回流成功才 Ack)"]
    DelayQ -->|"到期回流"| Kafka
    Pool -->|"单事务写 DeadLetter + Task=DEAD (失败不 Ack)"| MySQL
    Pool -->|"Channel 异步攒批 (独立审计日志 + 失败重试与丢数统计)"| Batcher["LogBatcher"]
```

---

## 核心工程与可靠性保障

1. **原子事件与待投递任务持久化（`CreateEventAndTasksAtomic`）**
   - 在同一个数据库事务内写入 `events` 与按匹配订阅端拆分的 `delivery_task_records`（联合唯一索引 `(app_id, event_id, endpoint_id)`，分配稳定 `task_id`）。
   - `202 Accepted` 严格表示匹配任务已全部持久化；即使队列故障导致部分扇出中断或进程重启，后台租约扫描器（`RunLeaseSweeper`）自动补发，重复接入幂等返回原有 `task_ids`。
2. **持久化交接后确认（绝不早提交、绝不静默丢任务）**
   - **Kafka 连续分区位点追踪器（`PartitionOffsetTracker`）**：并发 Worker 乱序完成时仅按分区连续推进提交位点，且 Worker 仅在 `SUCCEEDED` / `RETRY_WAIT` / `DEAD+DLQ` 持久落库成功后才调用 `Ack()`；若死信写入失败则不 `Ack`，由租约超时自动恢复。
   - **非破坏性租约延迟队列（`claimDueLeaseLua`）**：Lua 脚本将到期任务分值延后为 `now + lease` 而非先删后发，只有成功回流到投递队列后才执行 `ZREM Ack`；同时 DB 租约扫描器作为最终兜底。
   - 下游已处理但响应超时触发重试时，持续携带相同 `X-Hook-Task-ID` 与 `X-Hook-Event-ID` 供接收方去重。
3. **按 Endpoint 隔离：信号量 Bulkhead + 出口限流 + 三态熔断**
   - 每 Endpoint 有界信号量配合 `15ms` 短等待：健康端（~1ms）零误延迟快速放行，慢端（>=200ms）被严格限制在途并发数并优雅延迟，在熔断器打开前即保护共享 Worker 池。
   - 支持每 Endpoint Redis Lua 令牌桶出口限流（`rate_limit_per_sec`）与三态熔断器（`CLOSED -> OPEN -> HALF_OPEN`）。
4. **租户安全、脱敏、SSRF 防护、双密钥轮换与无 XSS 看板**
   - 控制面（`/api/v1/apps`、`/api/v1/stats`）强制 `X-Admin-Token`；租户面全部接口强制 `X-API-Key` 并按 `app_id` 严格隔离，列表接口脱敏 `api_key` 与 `secret`。
   - `netguard.SafeDialContext` 在 DNS 解析后的真实 IP 层拦截回环、内网 RFC1918、云元数据 `169.254.169.254` 并禁用重定向，防范 SSRF 与 DNS Rebinding。
   - 支持 `POST /api/v1/endpoints/:id/rotate-secret` 双密钥零停机轮换（过渡期同时附带 `X-Hook-Signature` 与 `X-Hook-Signature-Old`），以及按条件批量重放死信（`POST /api/v1/dlq/replay-batch`）和通配符订阅（`order.*`）。
   - 内嵌监控看板（`web/index.html`）全部使用 `document.createElement` + `.textContent` 渲染，杜绝 DOM XSS。
5. **可靠的交付状态与可观测审计日志解耦**
   - 投递状态由 `delivery_task_records` + `dead_letters` 同步事务保障；`LogBatcher` 专注高吞吐审计日志批写，遇到 DB 短暂故障自动退避重试，重试耗尽时诚实累加 `batch_failed_flushes` / `batch_dropped_rows` 并在停机日志中如实汇报。

---

## 验证命令与实测结果

```bash
# 1. 静态检查与全量构建
GOWORK=off go vet ./... && make build

# 2. 全量竞态测试与覆盖率
GOWORK=off go test -race -count=1 -coverpkg=./internal/...,./pkg/... ./...

# 3. 4 路拆解基准（隔离连接复用 vs 异步批写各自贡献）并生成 pprof 采样
make bench-v1-v2

# 4. 快/慢下游隔离基准（验证 Bulkhead 保护健康端 P95）
make bench-isolation
```

- **竞态测试与覆盖率**（Go 1.27.3）：全量通过，零数据竞争，`internal/...` & `pkg/...` 语句覆盖率 **59.8%**。
- **4 路拆解基准实测**（SQLite + 内存队列 + 32 Workers + 1ms 下游 + 1,000 次签名投递，全部 `1000/1000` 成功）：

| 模式 | 耗时 | 吞吐 | 总内存分配 | DB 写入次数 | 相对 V1 |
| --- | --- | --- | --- | --- | --- |
| V1 基线（短连接 + 单条写库） | `531ms` | `1,882/s` | `39,349 KB` | `1,000` | `1.00x` |
| V1.5a 仅连接池复用 | `499ms` | `2,005/s` | `22,312 KB` | `1,000` | `1.07x`（单条写库成主瓶颈） |
| V1.5b 仅异步批量写库 | `289ms` | `3,461/s` | `24,865 KB` | `13` | `1.84x`（短连接成新瓶颈） |
| **V2 联合优化（连接池 + 异步批写）** | **`89ms`** | **`11,269/s`** | **`15,982 KB`** | **`11`** | **`5.99x`（内存减少 `2.46x`）** |

- **快慢下游同场隔离基准实测**（共享 8 Workers，慢端 200ms × 40 任务 + 健康端 1ms × 80 任务）：
  - **无 Bulkhead 限制**：慢端占满全部 `8/8` Worker，健康端 `P50 = 1,000ms`，`P95 = 1,006ms`。
  - **启用每 Endpoint 信号量 Bulkhead（`max_in_flight=3`，15ms 短等待）**：慢端峰值并发被锁在 `3/8`，仅慢端延迟 37 次（健康端零误延迟），健康端 **`P50 = 115ms`（提速 8.7x）**，**`P95 = 131ms`（提速 7.7x）**。

---

## 本地联调 & 故障恢复演练

```bash
make run-mock   # 启动可控故障下游 (:8099)
make run-local  # 启动 HookRelay (:8090，本地模式开启 allow_private_net=true)
```
打开浏览器访问 `http://127.0.0.1:8090/`，在顶部输入 `X-Admin-Token`（默认 `hookrelay-admin-secret-change-me`）和创建应用得到的 `X-API-Key` 即可查看实时指标、按 `task_id` 追查投递状态、单条或批量重放死信。全栈 Docker 启动使用 `make docker-up`（Dockerfile 已对齐 `golang:1.26-alpine`）。

接口契约见 [api/openapi.yaml](api/openapi.yaml)，CI 见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。
