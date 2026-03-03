# 分布式消息推送

高性能 C++17 分布式 IM 推送系统，参考 goim 的 Comet / Logic / Job 三层架构，实现了单聊、聊天室、弹幕、广播能力。

> 高并发连接管理、异步解耦、KV-first 读路径、消息持久化一致性与性能取舍。

---

## 核心功能

### 项目目标
- 构建一套可水平扩展的消息系统：低延迟推送 + 异步持久化 + 历史消息查询。
- 保证工程可演进：在线路由与历史时间线解耦，支持后续扩展场景（弹幕、对象消息）。

### 解决的核心问题
1. **推送与存储耦合导致延迟高**：通过 Kafka 双消费组拆分实时推送和持久化。
2. **历史消息读取压垮 MySQL**：引入 KVStore 时间序列索引，走 KV-first + MySQL fallback。
3. **连接与路由扩展性不足**：Comet 管连接、Logic 管路由，状态外置 Redis，便于横向扩容。
4. **gRPC 双向流**：Comet↔Logic 持久连接，消除逐条 RPC 开销，QPS 翻倍
5. **本地路由缓存**：`shared_mutex` 读写锁，1 秒 TTL，减少 Redis 查询 
6. **Redis 滑动窗口限流**：Sorted Set + MULTI 事务

---

## 架构总览

```mermaid
flowchart LR
  Client -->|WebSocket| Comet
  Client -->|HTTP API| Logic

  Comet -->|gRPC Unary/Stream 上行| Logic
  Logic -->|Kafka 写入| TopicPush[push_to_comet]
  Logic -->|Kafka 写入| TopicBroadcast[broadcast_task]

  TopicPush -->|group_push| JobPush
  TopicPush -->|group_persist| JobPersist
  TopicBroadcast -->|group_push| JobPush

  JobPush -->|gRPC 下行| Comet
  JobPersist --> MySQL
  JobPersist --> KVStore

  Logic <--> Redis
  Logic -->|History KV-first| KVStore
  Logic -->|Fallback| MySQL
```

### 模块职责
- **Comet（接入层）**：WebSocket 握手、心跳、连接管理、上行转发、下行投递。
- **Logic（逻辑层）**：鉴权、限流、路由、序号分配、HTTP API、消息生产。
- **Job（消费层）**：Kafka 消费、推送到 Comet、异步落盘、KV 双写。

---

##  核心实现深度

### 1 消息路由与高效推送
- Comet 到 Logic 支持 `Unary + 双向流` 两种模式，双向流用于降低逐条 RPC 开销。
- Logic 使用 Redis 维护用户/房间路由；Comet 维护本机连接映射。
- 发送链路：`WebSocket -> Comet -> Logic -> Kafka -> JobPush -> Comet -> Client`。

### 2 持久化一致性与可用性
- Kafka 采用双消费组：`{group}_push` 与 `{group}_persist`，推送与落盘互不阻塞。
- Job 持久化采用 `INSERT ... ON DUPLICATE KEY UPDATE` 做幂等写入。
- Kafka 关闭自动提交，手动提交 offset，提供 at-least-once 语义。
- KV 写入失败不阻断主流程（日志记录 + fallback），优先保证可用性。

### 3 KVStore 时间线建模（单聊/聊天室/弹幕）
- 聊天时间线 key：`chat:{session_id}:{seq}`，支持按 seq 分页（anchor 排除式）。
- 弹幕时间线 key：`Danmaku:{video_id}:{timeline_ms}:{suffix}`，支持按时间窗口读取。
- 读路径采用 `KV-first + MySQL fallback`，并支持配置开关回滚。
- 对外语义保持稳定：路由维度与历史时间线维度分离。

> 说明：本仓库包含 KVStore 客户端与时间序列适配层，不包含 KVStore 内核实现。

---

##  技术栈

| 组件 | 技术 |
|---|---|
| 语言 | C++17 |
| 网络框架 | Muduo（Reactor / One Loop Per Thread） |
| RPC | gRPC（Unary + Bidirectional Stream） |
| 消息队列 | Kafka（librdkafka） |
| 缓存/路由 | Redis（hiredis） |
| 持久化 | MySQL（libmysqlclient） |
| 历史加速 | KVStore（RESP 风格客户端 + 时间线适配） |
| 序列化 | Protocol Buffers 3 / JSON |
| 构建 | CMake 3.14+ |

---

## 性能与优化结果

| 优化阶段 | 单聊 QPS | 关键改动 |
|---|---:|---|
| 基线（同步 MySQL） | 8,330 | 无 |
| + 本地路由缓存 + `shared_mutex` | 16,656 | 减少 Redis 查询与锁竞争 |
| + gRPC 双向流 | 33,322 | 降低 RPC 往返开销 |
| + 并发连接调优 | **~50,000** | 线程与连接协同优化 |

KV 对比：
- 热点读下 `kv_on` 显著降低 MySQL QPS，端到端吞吐提升明显。
- 全链路复杂场景下，KV 解码与过取会带来吞吐回落。

| 场景               | profile    | kv_hit_rate | ok_qps  | p95   | mysql_queries_ps | 结论                                          |
| ------------------ | ---------- | ----------- | ------- | ----- | ---------------- | --------------------------------------------- |
| db_degrade         | mysql_only | 0.00%       | 2438.47 | 23.00 | 2440.89          | 基线：纯 MySQL 读路径                         |
| db_degrade         | kv_on      | 100.00%     | 8450.34 | 5.00  | 1.77             | DB 退化下，KV 显著减压且吞吐提升明显          |
| hotspot            | mysql_only | 0.00%       | 2458.00 | 22.50 | 2458.30          | 基线：纯 MySQL 读路径                         |
| hotspot            | kv_on      | 100.00%     | 9452.51 | 4.00  | 1.13             | 热点读场景收益最高，QPS 与时延均明显改善      |
| mixed              | mysql_only | 0.00%       | 2776.25 | 5.00  | 2776.67          | 基线：纯 MySQL 读路径                         |
| mixed              | kv_on      | 100.00%     | 5558.53 | 2.00  | 2085.17          | 混合负载收益仍成立，但低于纯热点场景          |
| full_cycle_history | mysql_only | 0.00%       | 1888.33 | 10.50 | 1949.71          | 基线：纯 MySQL 读路径                         |
| full_cycle_history | kv_on      | 99.98%      | 937.89  | 29.50 | 30.25            | KV 显著减压 DB，但端到端吞吐回落（trade-off） |

---

## 快速开始

### 依赖（Ubuntu 20.04）

```bash
sudo apt-get update
sudo apt-get install -y \
  build-essential cmake pkg-config \
  libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
  librdkafka-dev libhiredis-dev libmysqlclient-dev \
  nlohmann-json3-dev libssl-dev zlib1g-dev libc-ares-dev
```

### 编译

```bash
mkdir -p build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build . -j$(nproc)
```

### 启动依赖服务
- 必需：MySQL、Redis、Kafka、KVStore。
- 可选：Web Demo。

初始化数据库：

```bash
mysql -u root -p < sql/schema.sql
```

### 启动项目

方式 A：分服务启动

```bash
./build/logic/logic_server conf/logic.conf
./build/comet/comet_server conf/comet.conf
./build/job/job_server conf/job.conf
```

方式 B：脚本一键启动

```bash
bash scripts/start_all.sh
```

停止：

```bash
bash scripts/stop_all.sh
```

### 关键端口

| 服务 | 端口 | 协议 |
|---|---:|---|
| Logic gRPC | 9100 | gRPC |
| Logic HTTP | 9101 | HTTP |
| Comet WebSocket | 9200 | WebSocket |
| Comet gRPC | 9205 | gRPC |
| Web Demo（脚本默认） | 9080 | HTTP |
| KVStore | 9300 | RESP |

> 默认 `conf/logic.conf` 中 `disable_kv_history=true`，若要验证 KV 历史读，请改为 `false`。

---

## 压测与验证

- WebSocket 压测：`load_test/async_ws_bench.cpp`、`load_test/load_tester.cpp`
- HTTP 压测：`load_test/http_bench.cpp`
- KV 弹幕语义基准：`load_test/kv_danmaku_list_semantics_bench.cpp`
- KV与MySQL读写性能压测：`scripts/bench/run_danmaku_hotspot、run_profiles`

---

## 代码结构导览

```
spark_push_3.2/
├── comet/        # WebSocket 接入层 + 下行推送入口
├── logic/        # 业务逻辑层（gRPC/HTTP/路由/限流/对象网关）
├── job/          # Kafka 消费层（Push + Persist）
├── common/       # 连接池、Kafka 封装、KVStore 客户端、通用工具
├── proto/        # RPC 与消息协议
├── load_test/    # 压测与语义验证
├── docs/         # 架构与演进文档
├── conf/         # 配置样例（建议脱敏）
├── sql/          # 数据库 schema
└── scripts/      # 启停与压测脚本
```

