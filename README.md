# realtime-guessing-platform

直播 / 电竞高并发实时互动后端：战力与赔率排行榜、千万级签到、房间 UV、弹幕与竞猜写缓冲、WebSocket 推送、竞猜网关限流与熔断降级、可审计抽奖。

## 启动

需要 Go 1.22+。本地依赖 Redis；Kafka 可选。

```bash
# 1) 基础设施（Redis + Kafka KRaft + 本服务）
docker compose up --build

# 2) 或仅起 Redis，用进程内 Kafka 语义模拟器（单测与本地开发默认）
docker run -p 6379:6379 redis:7-alpine
go test ./...
go run ./cmd/server
```

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` | 监听地址 |
| `REDIS_ADDR` | `127.0.0.1:6379` | Redis |
| `KAFKA_ENABLED` | `false` | `true` 时走真实 Kafka |
| `KAFKA_BROKERS` | `127.0.0.1:9092` | Kafka bootstrap |
| `BET_QPS_LIMIT` | `50` | 每用户竞猜 QPS |
| `BREAKER_FAILURES` | `5` | 连续失败后熔断 |
| `BREAKER_TIMEOUT_MS` | `2000` | 熔断窗口 |

健康检查：`GET /health`。WebSocket：`GET /ws?roomId=<matchId>&lastEventId=<n>`。

## 已选方案与实现位置

### 抽奖公平性 = 1B + S1 + S3

| 编号 | 含义 | 实现 |
| --- | --- | --- |
| **1B** | 可审计可复现：活动开始前公布 `SHA-256(seed)` 承诺，结束后 `reveal` 揭晓 seed；`HMAC-SHA256(seed, activityId\|ticketId\|userId)` 生成分数，同一输入可复算 | [`internal/lottery/engine.go`](internal/lottery/engine.go) `Create` / `Reveal` / `TicketScore` / `Recompute`；单测 [`internal/lottery/engine_test.go`](internal/lottery/engine_test.go) `TestCommitRevealRecompute` |
| **S1** | 库存 Redis `DECR` 原子扣减；短暂最终一致；`ReconcileInventory` 事后对账钩子（awarded + remaining vs initial，`drift` 应为 0） | `Engine.Draw` 的 `DECR`；`GET /api/v1/lottery/activities/:id/reconcile` |
| **S3** | 用户 / 设备维度限次 + 黑名单 | `userLimit` / `deviceLimit` 的 `INCR` 闸门；`SADD lottery:blacklist:{activity}` |

创建活动的响应只返回 `commitment`，不返回 seed。揭晓后 `recompute` 必须满足 `SHA-256(seed) == commitment`。

### MQ 防丢失 = P2 + P3 + C1 + C2 + C4 + L1

SLA **L1**：允许重复，不允许丢失（at-least-once + 业务幂等）。

| 编号 | 含义 | 实现 |
| --- | --- | --- |
| **P2** | `acks=all`，等 ISR | 内存 broker：`ProducerConfig.AcksAll` + `ISRMin`，ISR 不足拒绝写入（[`internal/mq/broker.go`](internal/mq/broker.go)）。真实 Kafka：[`internal/mq/kafka.go`](internal/mq/kafka.go) `RequiredAcks: kafka.RequireAll` |
| **P3** | 幂等 Producer，网络重试不重复写 | 内存：`producerID + seq` 去重，`RetryLast` 模拟丢 ACK 重试。真实 Kafka：`MaxAttempts` 重试同一 `Key`；业务层仍靠 C2 |
| **C1** | 业务成功后再 commit offset | `MemoryConsumer.PollOnce` / `KafkaConsumer.Run`：handler 成功（或已入 DLQ）后才 commit |
| **C2** | 业务幂等键 `betId` / `danmakuId` | [`internal/mq/idempotency.go`](internal/mq/idempotency.go) Redis `SETNX mq:idem:{topic}:{key}` |
| **C4** | 失败进 DLQ，可隔离与重放 | handler 耗尽重试后写入 `dlq` 再 commit 原 offset；`POST /admin/mq/dlq/replay` 重放到源 topic |

单测：[`internal/mq/broker_test.go`](internal/mq/broker_test.go)（幂等重试、ISR、C1 commit、C2 去重、DLQ 重放、崩溃未 commit 重投）。

`KAFKA_ENABLED=false` 时用内存 broker，语义与上表一致，便于无 Kafka 环境自测。`docker compose` 将 `KAFKA_ENABLED=true`，弹幕 / 竞猜写先入 Kafka 再落 Redis / 推 WS。

## Redis 能力

| 能力 | 结构 | 代码 |
| --- | --- | --- |
| 战力 / 赔率排行榜 | ZSet `rank:power:{match}` / `rank:odds:{match}` | [`internal/ranking/store.go`](internal/ranking/store.go) |
| 千万级签到 | BitMap `checkin:bitmap:{day}` | [`internal/checkin/bitmap.go`](internal/checkin/bitmap.go) |
| 房间 UV | HyperLogLog `uv:hll:{room}` | [`internal/uv/hll.go`](internal/uv/hll.go) |

### Redis 故障 / 切换后排行榜一致性

每次 ZSet 变更同时写入进程内 append-only **journal**（生产可换成 Kafka / DB WAL）。模拟 failover（Redis 空实例）后调用 `RecoverAfterFailover` / `POST /admin/rankings/recover`，按 journal 重建 ZSet，指纹（成员+分数 SHA-256）必须与故障前一致。

单测：[`internal/ranking/store_test.go`](internal/ranking/store_test.go) `TestRankingZSetAndFailoverConsistency`。

## 网关

- 竞猜 QPS：每 `userId` token bucket，超限 `429`（[`internal/gateway/limiter.go`](internal/gateway/limiter.go)，`Service.Place`）。
- 过载熔断：连续拉赔率失败后 breaker open，`GET /api/v1/odds/:matchId` 返回静态赔率 `source=static`（[`internal/betting/service.go`](internal/betting/service.go)）。

## WebSocket 断线重连

事件带单调 `id`。房间保留最近 1024 条。重连：

```
ws://localhost:8080/ws?roomId=m1&lastEventId=12
```

服务端先推 `hello`（含 `replay` / `gap`），再重放 `id > lastEventId` 的帧，然后接直播。单测：[`internal/ws/hub_test.go`](internal/ws/hub_test.go) `TestReconnectReplaysMissedEvents`。

## HTTP 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/v1/bets` | 竞猜入队（限流） |
| `GET` | `/api/v1/odds/:matchId` | 实时赔率，熔断降级静态 |
| `POST` | `/api/v1/danmaku` | 弹幕入队 |
| `POST` | `/api/v1/rankings/:matchId/power` | 写战力 |
| `GET` | `/api/v1/rankings/:matchId/power` | 战力榜 |
| `POST` | `/api/v1/checkin` | BitMap 签到 |
| `GET` | `/api/v1/uv/:roomId` | HLL UV |
| `POST` | `/api/v1/lottery/activities` | 创建活动（返回 commitment） |
| `POST` | `/api/v1/lottery/activities/:id/draw` | 抽奖 |
| `POST` | `/api/v1/lottery/activities/:id/reveal` | 揭晓 seed |
| `POST` | `/api/v1/lottery/activities/:id/recompute` | 复算中奖 |
| `GET` | `/api/v1/lottery/activities/:id/reconcile` | 库存对账 |
| `POST` | `/admin/rankings/recover` | Redis 切换后重建榜 |
| `POST` | `/admin/mq/dlq/replay` | 重放 DLQ（内存 broker 模式） |

## 测试

```bash
go test ./...
```

覆盖：WS 重连、Redis 榜一致性、抽奖承诺/揭晓/复算、库存 DECR 对账、S3 限次与黑名单、MQ 幂等 Producer、acks=all、C1/C2、DLQ 隔离与重放、竞猜限流与静态赔率降级。
