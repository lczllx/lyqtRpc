# lyqtRpc 架构设计

## 角色与调用链

- **Provider**：对外提供 RPC 服务，启动时向 Registry 注册方法，定时心跳续约、上报负载
- **Consumer**：发起 RPC 调用，通过 Registry 发现 Provider 节点列表，本地负载均衡后发起请求
- **Registry**：管理 Provider 的注册、心跳、上下线通知，基于 etcd 持久化 + Lease 自动过期

```mermaid
graph TD
    subgraph Consumer
        RC[RpcClient] --> Call[RpcCaller]
        Call --> Req[Requestor]
        Call --> CB[CircuitBreaker]
        Req --> SerC[ISerializer]
        SerC --> LV[LVProtocol 封包]
        LV --> TCP1[dlmuduo TCP]
    end

    subgraph Registry
        RS[RegistryServer] --> PDM[PwithDManager]
        PDM --> RStore[EtcdRegistryStore]
        RStore --> ETCD[(etcd)]
        RS --> Leader[LeaderElection]
    end

    subgraph Provider
        MS[MuduoServer] --> LV2[LVProtocol 拆包]
        LV2 --> SerS[ISerializer]
        SerS --> Router[ProtoRpcRouter]
        Router --> TB[TokenBucket]
        TB --> Handler[业务 Handler]
        Router --> Reg[ClientRegistry]
    end

    TCP1 --> MS
    Reg -.->|REGISTER/HEARTBEAT| TCP1
    RC -.->|DISCOVER| TCP1
    TCP1 -.->|BACKOFF| Call
    ETCD -->|Lease 自动过期| ETCD
```

调用链：

```text
Consumer
  -> RpcClient / RpcCaller / Requestor
  -> CircuitBreaker（熔断检查）
  -> ISerializer（序列化）
  -> LV 帧封包
  -> dlmuduo 发 TCP
  -> Provider 拆包、反序列化
  -> TokenBucket（流控）
  -> 业务 Handler
  -> 响应往回走
```

![RPC 调用流程图](../flowchat/flow-rpc-call.png)

---

## 注册与发现

![服务注册发现流程](../flowchat/flow-registry.png)

```mermaid
sequenceDiagram
    participant P as Provider
    participant R as Registry
    participant E as etcd
    participant C as Consumer

    P->>R: REGISTER(method, host:port, load)
    R->>E: PUT /providers/add/127.0.0.1:8889 (Lease 15s)
    P->>R: HEARTBEAT (每 10s)
    R->>E: LeaseKeepAlive

    C->>R: DISCOVER(method=add)
    R->>E: GET prefix /providers/add/
    E-->>R: [127.0.0.1:8889, ...]
    R-->>C: 主机列表 + 负载

    C->>P: RPC call add(10, 20)
    P-->>C: result=30
```

Provider 注册时绑定 etcd **15s Lease**，心跳走 `LeaseKeepAlive` 续约。Provider 崩溃 → Lease 过期 → etcd 自动删除 key，Registry sweep 通过 etcd 前缀扫描 + 内存集合 diff 感知删除。

![心跳保活和失效剔除](../flowchat/flow-heartbeat.png)

---

## 心跳与实例摘除

```mermaid
sequenceDiagram
    participant P as Provider
    participant R as Registry
    participant E as etcd

    loop 每 10s
        P->>R: HEARTBEAT(method, host)
        R->>E: LeaseKeepAlive(lease_id)
        E-->>R: OK (TTL 重置为 15s)
        R-->>P: 心跳成功
    end

    Note over P: Provider 崩溃

    loop 每 5s
        R->>E: GET prefix /providers/
        E-->>R: [key1, key2, ...]
        R->>R: diff 对比，发现缺失 key
        R->>R: 通知 Consumer 下线
    end
```

---

## 客户端超时控制

```mermaid
sequenceDiagram
    participant C as Consumer
    participant S as Provider
    participant T as TimerWheel

    C->>T: runAfter(timeout_ms, callback)
    C->>S: RPC request(rid=xxx)
    
    alt 正常响应
        S-->>C: response(rid=xxx)
        C->>T: cancel(timer_id)
    else 超时
        T-->>C: timeout(rid=xxx)
        C->>C: 返回 TIMEOUT，清理请求上下文
        S-->>C: 迟到响应（丢弃）
    end
```

按 `rid` 注册 dlmuduo 定时器，超时先返回 `TIMEOUT`，响应先到达则取消定时器。同一个 `rid` 不会同时超时和成功。

![客户端超时控制](../flowchat/flow-timeout.png)

---

## LV 协议帧格式

```text
| 4B total_len | 4B msg_type | 4B id_len | id (变长) | body (变长) |
```

- `total_len`：除自身 4B 外的完整帧长度，网络字节序
- `msg_type`：`MsgType` 枚举值（REQ_RPC=0, RSP_RPC=1, ...），`MessageFactory::create()` 据此构造消息对象
- `id_len` + `id`：请求 ID（`_rid`），用于请求-响应对号
- `body`：序列化后的消息体（JSON 或 Protobuf 二进制）

收帧逻辑：`canProcessed()` 先读 4B 总长度 + 4B 消息类型，判断是否收齐完整帧再反序列化，不完整则继续攒数据，避免越界和脏数据反序列化。

---

## SHM 零拷贝传输层

### TCP Loopback 路径

```
Client 进程                           Server 进程
┌──────────────┐                    ┌──────────────┐
│ serialize()  │  ① std::string     │ unserialize() │
│   ↓          │                    │   ↑          │
│ dlmuduo Buffer │  ② memcpy          │ dlmuduo Buffer │ ③ retrieveAsString
│   ↓          │                    │   ↑          │
│ Socket send  │  ③ copy_from_user  │ Socket recv  │ ④ copy_to_user
│   ↓          │    → sk_buff       │   ↑          │
│   TCP/IP     │  ④ 协议栈封装       │   TCP/IP     │ ⑤ 协议栈解包
│   ↓          │                    │   ↑          │
│   lo 接口    │════ 内核拷贝 ═══════│   lo 接口    │
└──────────────┘                    └──────────────┘
```

数据拷贝 5 次（序列化分配 → Buffer 整理 → 内核态拷贝×2 → Buffer→string）。

### SHM 零拷贝路径

```
Client 进程                               Server 进程
┌──────────────────────────────┐          ┌──────────────────────────────┐
│ reserve_request(body_cap, ms)│ ① 预留   │ try_read_request_view()      │ ③ 取视图
│   └→ WriteReservation        │          │   └→ FrameLease（pin 住帧）  │
│ WriteReservation::body()     │ 直写入   │ ShmZcReader / ParseFromArray │ 就地解析
│   └→ SerializeToArray() /    │ mmap 共享│   ↓                          │
│      FlatBufferBuilder       │          │ release() / 析构 → 解 pin    │ ④ 归还空间
│ commit_at(prefix, len, type) │ 发布     │                              │
│   失败或放弃时 abort()       │          │ epoll_wait(eventfd)          │ ② 内核通知
│   └→ notify_req()（内部）    │ eventfd  │                              │
└──────────────────────────────┘          └──────────────────────────────┘
```

写端是一个 **Reserve → Write → Commit/Abort** 的预留事务：

- `reserve_request()` / `reserve_response()` 先取该方向的写锁，再在 ring 内切出一段连续空间，返回 move-only 的 `WriteReservation`；`body()` 指向可直接写入的区间，锁随预留对象一起持有，直到提交或撤回。
- 写完调用 `commit_at(prefix_len, body_len, msg_type)`（`commit()` 即 `prefix_len = 0`）：先校验 `write_idx` 仍等于预留时的起点、`prefix_len` 为 0 或 ≥8；需要时把前缀空隙写成 PAD 帧，然后一次性 release-store `write_idx` 并通知一次 eventfd。校验失败（预留期间写索引被移动、长度非法）表示预留已作废，不能再发布。
- 失败或主动放弃时调用 `abort()`（预留对象的析构也会调用）：不写帧头、不推进 `write_idx`、不发通知，预留空间原样回收。

读端是 **Acquire → Pin → Release**：`try_read_request_view()` / `try_read_response_view()` 返回 move-only 的 `FrameLease`，pin 住期间 `read_idx` 停在帧起点，该段空间不会被生产者复用；`FrameLease::release()` 或析构时 release-store `read_idx` 并解 pin。pin 期间再次获取返回空（单消费者）。PAD/skip 帧在读取时直接跳过并立即推进 `read_idx`，不产生 lease。

body 在 ring 中零拷贝：写端 Protobuf `SerializeToArray` 与 FlatBuffers builder 都直接在预留区内构建（`RingBufAllocator` + `commit_at`），读端就地解析/映射（字段按需拷入消息对象），系统调用 0 次（仅 eventfd 通知）。

FlatBuffers 直写在编码结果放得进 ring 剩余连续空间时走快速路径：预留区内先挑出 8 字节对齐的 arena 交给 builder，反向构建留下的前缀空隙写成 PAD 帧。放不下（或设了 `LCZ_SHM_DISABLE_DIRECT_WRITE=1`）时回退到 heap builder + 一次 body 拷贝，堆写路径同样用 PAD 帧把 body 起点对齐。JSON 路径两端都拷贝。帧跨 ring 尾部时，Protobuf 写端会先写 skip 帧再回绕，这一步回退为一次 string 拷贝。

### 调用 API 与视图生命周期

- `send(msg)`：通用入口。请求侧把 `RpcRequest` 的 params 序列化成 JSON 写进 ring；响应侧一律构造 `RpcResponse` 消息对象——收到 Flat 帧时先经 `fb::RpcResponse → JSON → RpcResponse` 桥接，字段拷进对象。这条路径只保证传输层不拷 body，不保证端到端零拷贝。
- `send_flat(id, method, trace_id, span_id, params)`：opt-in 快路径。`params` 是调用方自己编码好的 FlatBuffers 字节，原样写进 ring，不做 JSON 序列化；配合 `setFlatResponseHandler()`（须在 `connect()` 前设置），`RSP_RPC_FLAT` 直接映射成 `const fb::RpcResponse &` 交给回调，不构造 `RpcResponse`，也不反序列化 JSON。
- 服务端同理：`setFlatHandler()`（须在 `start()` 前设置）把 `REQ_RPC_FLAT` 的请求视图直接交给业务，handler 必须同步消费并在返回前调用 `resp.send()`，否则服务端回 `INTERNAL_ERROR`；未设置时服务端仍把请求视图拆成 `RpcRequest`，并把 params 当 JSON 反序列化。
- 视图只在回调期间有效：`fb::RpcResponse` / `fb::RpcRequest` 以及 `ShmZcReader::strview()` 返回的 `string_view` 都指向 ring 内的帧，由 `FrameLease` pin 住；lease 持有期间 `read_idx` 停在帧起点，这段空间不可被生产者复用。回调返回即 `release()`（或 lease 析构）——release-store `read_idx` 并解 pin，ring 空间随之可被复用。要跨回调保留必须拷成 `std::string` 或自己的对象，不要保存指针，也不要另起线程异步消费。
- 四条路径的实测数据、机器/编译器与复现命令见 [docs/benchmark/shm-matrix.md](../benchmark/shm-matrix.md)。

### Ring Buffer 无锁 SPSC 实现

使用 `std::atomic` 的 release/acquire 语义保证线程安全，无需 CAS：

```cpp
// 生产者发布（在 commit_at() 内、PAD 帧写完之后）
ch.write_idx.store(w + frame_len, std::memory_order_release);

// 消费者读取（配对的 acquire）
uint64_t w = ch.write_idx.load(std::memory_order_acquire);
```

`write_idx` 和 `read_idx` 分别只有一个线程写入（SPSC），uint64 回绕自动正确。

同一个 client 被本进程多线程共享时，`send` / `send_flat` 先取方向写锁（`_write_req_mtx` / `_write_resp_mtx`，从 `reserve_*` 一直持到 `commit_at` / `abort` 返回），所以 ring 的发布者仍只有一个；跨进程的读方向仍是单消费者，视图由 `FrameLease` pin 住，回调返回后释放。

---

## 功能模块

### 序列化

`ISerializer` 抽象接口支持插拔。默认 `ProtobufSerializer` 调用 `msg->serialize()`/`msg->unserialize()`。JSON 路径用于调试。FlatBuffers 路径在 SHM 快速路径上不拷 body：写端在 ring 内直接构建，读端用 `ShmZcReader` 就地映射；编码结果放不下时回退到 heap builder 与一次 body 拷贝。读端真正零拷贝还需要 `send_flat()` + `setFlatResponseHandler()`，否则客户端仍把 Flat 响应桥接成 `RpcResponse`（见「调用 API 与视图生命周期」）。

### 负载均衡

默认 `ROUND_ROBIN`，另支持 `RANDOM` / `SOURCE_HASH` / `LOWEST_LOAD` / `CONSISTENT_HASH`，由 `RpcClient::setloadbalanceStrategy` 选择。`CONSISTENT_HASH` 需要调用方传 key（如用户/租户 ID）才有意义，仓库内只有基准程序（`example/benchmark/benchmark_consistent_hash.cc`）使用它，没有默认业务流量；故障重试沿哈希环取下一台主机，不承诺缓存亲和。

### 注册中心 HA

多个 Registry 实例共享 etcd 后端，同端口通过 `SO_REUSEPORT` 分发。Lease + CAS 事务选举 leader（5s TTL，1s 续约），仅 leader 执行过期扫描，follower 依赖客户端 10s 健康检查。

### 熔断器

三态状态机（CLOSED → OPEN → HALF_OPEN → CLOSED），method×host 粒度。状态由进程内 `MemoryCircuitStore` 保存，接口为 `ICircuitStateStore`。etcd 后端已移除：它按实例做 key、依赖 LWW，且只在首次访问时懒加载，无法表达跨实例共享的熔断状态。

### 令牌桶流控

Provider 端 `TokenBucket` 固定速率生成令牌。超限返回 `BACKOFF` + `retry_after_ms`，Client 收到后自动等待重试。

### 分布式追踪

`trace_id`（UUID）+ `span_id` 通过 JSON payload 或 Proto envelope 字段透传。三端日志 grep 同一 trace_id 串出调用链。

### 日志系统

双缓冲异步日志，AsyncLooper 后台线程，五级（DEBUG~FATAL），支持控制台/文件/滚动文件。

### Topic 发布订阅

支持 `BROADCAST` / `ROUND_ROBIN` / `FANOUT` / `SOURCE_HASH` / `PRIORITY` / `REDUNDANT` 六种转发策略，与 RPC 共用底层消息和网络。

### API 网关

独立进程，与 RPC Server 共用 dlmuduo 网络库和 RpcClient 调用链。将 HTTP/JSON 请求翻译为 LV 帧 Proto 协议后转发到后端 RPC 服务，承担协议适配、入口限流、熔断代理和监控职责。

- **网络层**：复用 dlmuduo `TcpServer`（EventLoop + IO 线程池），HTTP/1.1 解析在 IO 线程回调内同步完成
- **路由**：`HttpRouter` 支持精确匹配（O(1) 哈希）和前缀匹配（`/api/user/*`），与 `ProtoRpcRouter` 同款 `unordered_map` 设计
- **协议转换**：HTTP JSON body → `google::protobuf::util::JsonStringToMessage` → `RpcClient::call_proto` → Proto response → `MessageToJsonString` → HTTP JSON 返回
- **治理复用**：`RpcClient` 内部自带的 `CircuitBreaker`、超时控制、BACKOFF 退避全部零改动继承；网关入口额外挂 `TokenBucket`，桶空返回 HTTP 429 + `Retry-After` 头
- **指标**：独立 `MetricsServer` 端点（默认 `:9091`），暴露 `gateway_requests_total`/`gateway_request_duration_us`（直方图）/`gateway_errors_total`（按 path×code 分类）
- **排障**：`/diagnose` 端点返回限流器余量 + 全部熔断器状态，一份 JSON 定位问题
- **启动**：`./bin/gateway_server <backend_host> <backend_port> <http_port> <metrics_port>`，后端端口默认 8889

### 可观测性（Prometheus /metrics）

内建 Prometheus 文本协议（0.0.4）端点，对标 brpc `/vars` 核心项。设计为"业务线程内联埋点 + 独立线程按需导出"：

- **埋点**：Counter/Gauge/Histogram 全部基于 `std::atomic`（relaxed），业务线程处理请求时就地 `+1`，无采集线程、无队列；Registry 单例懒注册，首次使用自动创建序列
- **导出**：`MetricsServer` 单线程（dlmuduo EventLoop + Channel）监听 `:9090`，scrape 时读取原子快照拼文本返回；`process_*` 进程级指标（CPU/RSS/fd/线程数/负载）在 scrape 时现读 `/proc`，无人拉取零开销
- **指标覆盖**：服务端 `rpc_requests_total`/`rpc_request_duration_us`（直方图）/`rpc_concurrency`/`rpc_errors_total`/`rpc_connection_count`，客户端 `rpc_client_*`（RTT/并发/错误），治理组件 `circuit_breaker_state`/`token_bucket_available`/`rpc_rate_limited_total`/`registry_heartbeats_total`
- **分位数策略**：进程内只存直方图原始桶，P99 由查询侧 `histogram_quantile()` 计算（与官方 client 库一致；brpc 为进程内滑动窗口计算，是两种取舍）
- **约定细节**：错误计数启动即预注册为 0（区分"零错误"与"序列不存在"）；`_total` 后缀的单调 Gauge 导出 TYPE 修正为 counter；导出 15 位精度避免大数退化为科学计数法
