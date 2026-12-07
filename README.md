# HookRelay — 高可靠异步 Webhook 事件投递与重试调度引擎

聚焦 **Go 原生并发工程、事务性任务落盘、连续分区位点确认、非破坏性租约延迟重试、按 Endpoint 并发隔离与熔断、租户安全与 SSRF 防护、真实 MySQL 8.4 可拆解 `pprof` 性能调优** 的 Webhook 分发基础设施。

---

## 系统架构

```mermaid
flowchart LR
    Producer["业务上游"] -->|"POST /api/v1/events (X-API-Key + event_id)"| API["Gin 接入层"]
    API -->|"L1 本地 + L2 Redis + singleflight"| Cache["多级订阅缓存"]
    API -->|"单事务写入 Event + DeliveryTaskRecords"| MySQL["MySQL 8.4 (持久任务源)"]
    MySQL -->|"Task Sweeper 租约领取 PENDING / 过期 DISPATCHED"| Kafka["Apache Kafka 4.0 (KRaft)"]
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
   - **Kafka 连续分区位点追踪器（`PartitionOffsetTracker`）与冷启动 Topic 就绪保障**：启动消费前显式 `EnsureTopic` 创建 3 分区并等待 Leader 就绪且开启 `WatchPartitionChanges`；并发 Worker 乱序完成时仅按分区连续推进提交位点，且 Worker 仅在 `SUCCEEDED` / `RETRY_WAIT` / `DEAD+DLQ` 持久落库成功后才调用 `Ack()`；死信写失败不 `Ack`。
   - **非破坏性租约延迟队列（`claimDueLeaseLua`）**：Lua 脚本将到期任务分值延后为 `now + lease` 而非先删后发，只有成功回流到投递队列后才执行 `ZREM Ack`；DB 租约扫描器作为最终兜底。
   - HTTP 响应超时触发重试时，持续携带相同 `X-Hook-Task-ID` 与 `X-Hook-Event-ID` 供接收方去重。
3. **按 Endpoint 隔离：信号量 Bulkhead + 出口限流 + 三态熔断**
   - 每 Endpoint 有界信号量配合 `15ms` 短等待：健康端（~1ms）零误延迟快速放行，慢端（>=200ms）被严格限制在途并发数并优雅延迟，在熔断器打开前即保护共享 Worker 池。
   - 支持每 Endpoint Redis Lua 令牌桶出口限流（`rate_limit_per_sec`）与三态熔断器（`CLOSED -> OPEN -> HALF_OPEN`）。
4. **租户安全、脱敏、SSRF 防护、双密钥轮换与无 XSS 看板**
   - 控制面（`/api/v1/apps`、`/api/v1/stats`）强制 `X-Admin-Token`；租户面全部接口强制 `X-API-Key` 并按 `app_id` 严格隔离，列表 DTO 脱敏 `api_key` 与 `secret`。
   - `netguard.SafeDialContext` 在 DNS 解析后的真实 IP 层拦截回环/RFC1918/云元数据 `169.254.169.254` 并禁用重定向；支持双密钥零停机轮换与批量死信重放；看板 `web/index.html` 全部使用 `textContent` 安全渲染杜绝 XSS。
5. **可靠的交付状态与审计日志解耦**
   - 投递状态由 `delivery_task_records` + `dead_letters` 同步事务保障；`LogBatcher` 负责审计日志批写，遇到 DB 故障退避重试并诚实记录 `batch_failed_flushes` / `batch_dropped_rows`。

---

## 真实环境验证命令与实测结果

```bash
# 1. 静态检查与全量构建
GOWORK=off go vet ./... && make build

# 2. CI / 单元测试全量竞态检测与覆盖率
GOWORK=off go test -race -count=1 -coverpkg=./internal/...,./pkg/... ./...

# 3. 真实 MySQL 8.4 + 真实 Redis + 真实 Apache Kafka 4.0 KRaft 集成竞态测试
GOWORK=off HOOKRELAY_TEST_MYSQL_DSN="root:<PASS>@tcp(127.0.0.1:3306)/hookrelay_test?charset=utf8mb4&parseTime=True&loc=Local" \
  HOOKRELAY_TEST_REDIS_ADDR="127.0.0.1:6379" \
  HOOKRELAY_TEST_KAFKA_BROKERS="127.0.0.1:9093" \
  go test -race -v -count=1 -run TestRealMySQLAndRedisFullFlow ./internal/dispatcher

# 4. 真实 MySQL 8.4 4 路拆解基准（隔离连接复用 vs 异步批写贡献）并导出 pprof
./bin/perf-bench -mode=decompose -driver=mysql -dsn="root:<PASS>@tcp(127.0.0.1:3306)/hookrelay_test?charset=utf8mb4&parseTime=True&loc=Local" -tasks=1000 -workers=32 -downstream-ms=1 -profile-dir=benchmarks/profiles

# 5. 快/慢下游隔离基准（验证 Bulkhead 保护健康端 P95）
make bench-isolation
```

- **真实 MySQL 8.4.10 InnoDB + 真实 Redis 7 + 真实 Apache Kafka 4.0.0 KRaft 实测**：`TestRealMySQLAndRedisFullFlow` 全量 `-race` 通过（`1.11s`，覆盖多级真实 Redis 缓存、MySQL 事务双端扇出、真实 Kafka 4.0 分发与连续位点确认、Redis Lua 出口限流与延迟重试、MySQL 死信入库与一键重放、零审计日志丢失）。
- **Docker Compose 全栈冷启动联调实测**（5 容器：MySQL 8.4 + Redis 7 + Apache Kafka 4.0.0 KRaft + `hookrelay` + `mock-receiver`）：创建应用与通配订阅 → 注入下游 100% 故障经真实 Redis Lua + Kafka 4.0 重试落入 MySQL 死信 → 恢复下游一键 DLQ 重放成功（`verified_ok=4, sig_failed=0`），消费组 `hookrelay-dispatcher` 3 分区全部接管且 `LAG = 0`。
- **真实 MySQL 8.4.10 InnoDB 4 路拆解基准实测**（32 Workers + 1ms 下游 + 1,000 次签名投递，全部 `1000/1000` 成功）：

| 模式 | 耗时 | 吞吐 | 总内存分配 | DB 写入次数 | 相对 V1 |
| --- | --- | --- | --- | --- | --- |
| V1 基线（短连接 + 单条写库） | `318ms` | `3,144/s` | `35,580 KB` | `1,000` | `1.00x` |
| V1.5a 仅连接池复用 | `171ms` | `5,834/s` | `19,122 KB` | `1,000` | `1.86x`（释放并发写，单条 INSERT 仍占耗时） |
| V1.5b 仅异步批量写库 | `233ms` | `4,295/s` | `25,638 KB` | `13` | `1.37x`（短连接握手成为主瓶颈） |
| **V2 联合优化（连接池 + 异步批写）** | **`54ms`** | **`18,420/s`** | **`16,491 KB`** | **`10`** | **`5.86x`（内存减少 `2.16x`，DB 写减少 `100x`）** |

- **快慢下游同场隔离基准实测**（共享 8 Workers，慢端 200ms × 40 任务 + 健康端 1ms × 80 任务）：
  - **无 Bulkhead 限制**：慢端占满全部 `8/8` Worker，健康端 `P50 = 1,000ms`，`P95 = 1,006ms`。
  - **启用每 Endpoint 信号量 Bulkhead（`max_in_flight=3`，15ms 短等待）**：慢端峰值并发被锁在 `3/8`，仅慢端延迟 37 次（健康端零误延迟），健康端 **`P50 = 115ms`（提速 8.7x）**，**`P95 = 131ms`（提速 7.7x）**。

---

## 企业级容器编排（Docker Compose + Apache Kafka 4.0 KRaft）

```bash
# 启动全栈（MySQL 8.4 + Redis 7 + Kafka 4.0 KRaft + mock-receiver + hookrelay）
make docker-up
# 如需同时启动 Kafka UI (http://localhost:8086) 观测 Topic/Partition/Lag：
docker compose -f deploy/docker-compose.yml --profile ui up -d
```

接口契约见 [api/openapi.yaml](api/openapi.yaml)，CI 见 [.github/workflows/ci.yml](.github/workflows/ci.yml)。
