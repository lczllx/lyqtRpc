# lyqtRpc Architecture

## Components

- **Provider**: Exposes RPC services, registers with Registry on startup, sends periodic heartbeats and load reports
- **Consumer**: Discovers Provider nodes via Registry, applies client-side load balancing, sends RPC calls
- **Registry**: Manages Provider lifecycle (register, heartbeat, deregister), backed by etcd with Lease-based auto-expiry

## RPC Call Chain

![RPC Call Flow](../flowchat/flow-rpc-call.png)

```
Consumer
  -> RpcClient / RpcCaller / Requestor
  -> CircuitBreaker（circuit check）
  -> ISerializer（serialize）
  -> LVProtocol framing
  -> dlmuduo TCP send
  -> Provider unframe, deserialize
  -> TokenBucket（rate limiting）
  -> business handler
  -> response back
```

## Service Registry & Discovery

![Service Registry & Discovery](../flowchat/flow-registry.png)

```mermaid
sequenceDiagram
    participant P as Provider
    participant R as Registry
    participant E as etcd
    participant C as Consumer

    P->>R: REGISTER(method, host:port, load)
    R->>E: PUT /providers/add/127.0.0.1:8889 (Lease 15s)
    P->>R: HEARTBEAT (every 10s)
    R->>E: LeaseKeepAlive

    C->>R: DISCOVER(method=add)
    R->>E: GET prefix /providers/add/
    E-->>R: [127.0.0.1:8889, ...]
    R-->>C: host list + load

    C->>P: RPC call add(10, 20)
    P-->>C: result=30
```

The Provider binds an etcd **15s Lease** on registration, refreshed via `LeaseKeepAlive`. If the Provider crashes, the Lease expires and etcd auto-deletes the key. Registry sweep detects deletions via prefix scan + in-memory set diff.

## Heartbeat & Instance Eviction

![Heartbeat & Eviction](../flowchat/flow-heartbeat.png)

```mermaid
sequenceDiagram
    participant P as Provider
    participant R as Registry
    participant E as etcd

    loop every 10s
        P->>R: HEARTBEAT(method, host)
        R->>E: LeaseKeepAlive(lease_id)
        E-->>R: OK (TTL reset to 15s)
    end

    Note over P: Provider crashes

    loop every 5s
        R->>E: GET prefix /providers/
        R->>R: diff → detect missing keys
        R->>R: notify Consumers
    end
```

## Client-Side Timeout

![Client Timeout](../flowchat/flow-timeout.png)

```mermaid
sequenceDiagram
    participant C as Consumer
    participant S as Provider
    participant T as TimerWheel

    C->>T: runAfter(timeout_ms, callback)
    C->>S: RPC request(rid=xxx)

    alt normal response
        S-->>C: response(rid=xxx)
        C->>T: cancel(timer_id)
    else timeout
        T-->>C: timeout(rid=xxx)
        C->>C: return TIMEOUT, clean up context
        S-->>C: late response (discarded)
    end
```

A dlmuduo timer is registered per `rid`. Timeout returns `TIMEOUT` first; a successful response cancels the timer. Late responses for the same `rid` are discarded to prevent double-processing.

---

## LV Protocol Frame Format

```text
| 4B total_len | 4B msg_type | 4B id_len | id (variable) | body (variable) |
```

- `total_len`: full frame length excluding these 4 bytes, network byte order
- `msg_type`: `MsgType` enum (e.g., REQ_RPC=0, RSP_RPC=1), used by `MessageFactory::create()`
- `id_len` + `id`: request ID (`_rid`) for matching requests to responses
- `body`: serialized body (JSON or Protobuf binary)

`canProcessed()` checks whether a complete frame has arrived before deserializing.

---

## SHM Zero-Copy Transport

### TCP Loopback Path

```
Client Process                         Server Process
┌──────────────┐                    ┌──────────────┐
│ serialize()  │  ① std::string     │ unserialize() │
│   ↓          │                    │   ↑          │
│ dlmuduo Buffer │  ② memcpy          │ dlmuduo Buffer │ ③ retrieveAsString
│   ↓          │                    │   ↑          │
│ Socket send  │  ③ copy_from_user  │ Socket recv  │ ④ copy_to_user
│   ↓          │    → sk_buff       │   ↑          │
│   TCP/IP     │  ④ stack overhead   │   TCP/IP     │ ⑤ stack overhead
│   ↓          │                    │   ↑          │
│   lo iface   │════ kernel copy ════│   lo iface   │
└──────────────┘                    └──────────────┘
```

5 data copies (serialize alloc → Buffer trim → kernel copy×2 → Buffer→string).

### SHM Zero-Copy Path

```
Client Process                            Server Process
┌──────────────────────────────┐          ┌──────────────────────────────┐
│ reserve_request(body_cap, ms)│ ① reserve│ try_read_request_view()      │ ③ acquire
│   └→ WriteReservation        │          │   └→ FrameLease (pins frame) │
│ WriteReservation::body()     │ direct   │ ShmZcReader / ParseFromArray │ in-place parse
│   └→ SerializeToArray() /    │ write    │   ↓                          │
│      FlatBufferBuilder       │          │ release() / dtor → unpin     │ ④ return space
│ commit_at(prefix, len, type) │ publish  │                              │
│   abort() on failure/abandon │          │ epoll_wait(eventfd)          │ ② kernel notify
│   └→ notify_req() (internal) │ eventfd  │                              │
└──────────────────────────────┘          └──────────────────────────────┘
```

The writer is a **Reserve → Write → Commit/Abort** reservation transaction:

- `reserve_request()` / `reserve_response()` take the per-direction write lock, carve a contiguous span out of the ring, and return a move-only `WriteReservation`. `body()` points at the span that can be written directly; the lock is held by the reservation object until it is committed or aborted.
- Once the payload is written, `commit_at(prefix_len, body_len, msg_type)` (with `commit()` meaning `prefix_len = 0`) checks that `write_idx` still equals the reservation start point and that `prefix_len` is 0 or ≥8, emits the prefix gap as a PAD frame when needed, then release-stores `write_idx` once and notifies the eventfd once. A failed check (write index moved during the reservation, invalid length) means the reservation is void and must not be published.
- On failure or explicit abandon, `abort()` (also invoked by the reservation's destructor) writes no frame header, does not advance `write_idx`, sends no notification, and returns the reserved space as-is.

The read side is **Acquire → Pin → Release**: `try_read_request_view()` / `try_read_response_view()` return a move-only `FrameLease`. While pinned, `read_idx` stays at the frame start so the producer cannot reuse that span; `FrameLease::release()` or the destructor release-stores `read_idx` and unpins. Acquiring again while pinned returns nothing (single consumer). PAD/skip frames are stepped over on read and advance `read_idx` immediately without producing a lease.

Zero body copies inside the ring: both Protobuf `SerializeToArray` and the FlatBuffers builder write in place inside the reservation (`RingBufAllocator` + `commit_at`), the reader maps/parses in place (field values are materialized into the message object), and there are 0 data syscalls (eventfd notification only).

The FlatBuffers direct path is used when the encoded frame fits the remaining contiguous ring space: an 8-byte-aligned arena inside the reservation is handed to the builder, and the prefix gap left by its backward build is emitted as a PAD frame. When it does not fit (or `LCZ_SHM_DISABLE_DIRECT_WRITE=1` is set), it falls back to a heap builder plus one body copy; the heap path also uses a PAD frame to align the body start. JSON frames copy on both ends. When a Protobuf frame does not fit the contiguous ring tail, the writer emits a skip frame and wraps, falling back to one string copy.

### Call APIs and View Lifetime

- `send(msg)` is the general entry point. On the request side the `RpcRequest` params are serialized to JSON and written into the ring; on the response side an `RpcResponse` object is always constructed — a Flat frame is first bridged through `fb::RpcResponse → JSON → RpcResponse`, with every field copied into the object. This path keeps the body copy out of the transport, but it is not end-to-end zero-copy.
- `send_flat(id, method, trace_id, span_id, params)` is the opt-in fast path. `params` is caller-encoded FlatBuffers bytes written into the ring as-is, with no JSON serialization; together with `setFlatResponseHandler()` (must be set before `connect()`), an `RSP_RPC_FLAT` response is mapped directly to a `const fb::RpcResponse &` and handed to the callback, without building an `RpcResponse` or parsing JSON.
- The server mirrors this: `setFlatHandler()` (must be set before `start()`) hands the `REQ_RPC_FLAT` request view to the handler, which must consume it synchronously and call `resp.send()` before returning; otherwise the server replies with `INTERNAL_ERROR`. Without a handler, the server still builds an `RpcRequest` from the view and deserializes the params as JSON.
- Views are valid only during the callback: `fb::RpcResponse` / `fb::RpcRequest` and the `string_view`s returned by `ShmZcReader::strview()` point into the ring frame pinned by `FrameLease`. While the lease is held, `read_idx` stays at the frame start and the producer cannot reuse that span. When the callback returns, `release()` (or the lease destructor) release-stores `read_idx` and unpins, and the ring space becomes reusable. Anything kept across callbacks must be copied into a `std::string` or your own object — do not store pointers, and do not hand the view to another thread.
- Measured results for the four paths, the machine/toolchain, and the exact repro commands are in [docs/benchmark/shm-matrix.md](../benchmark/shm-matrix.md).

### Lock-Free SPSC Ring Buffer

Thread safety via `std::atomic` release/acquire semantics, no CAS needed:

```cpp
// Producer publishes (inside commit_at(), after the PAD frame is written)
ch.write_idx.store(w + frame_len, std::memory_order_release);

// Consumer sees (paired acquire)
uint64_t w = ch.write_idx.load(std::memory_order_acquire);
```

`write_idx` and `read_idx` are each written by a single thread (SPSC). uint64 wraparound is automatically correct.

When one client is shared by several threads in the same process, `send` / `send_flat` take the per-direction write lock (`_write_req_mtx` / `_write_resp_mtx`, held from `reserve_*` until `commit_at` / `abort` returns), so the ring still has a single publisher. The cross-process read side remains single-consumer; views are pinned by `FrameLease` and released after the callback returns.

---

## Feature Modules

### Serialization

The `ISerializer` interface supports pluggable backends. Default `ProtobufSerializer` delegates to `msg->serialize()`/`msg->unserialize()`. JSON is used for debugging. FlatBuffers has no body copy on the SHM fast path: the writer builds directly inside the ring and the reader maps it in place with `ShmZcReader`; when the encoded frame does not fit, it falls back to a heap builder plus one body copy. True zero-copy on the reader also requires `send_flat()` + `setFlatResponseHandler()`; otherwise the client still bridges a Flat response into an `RpcResponse` (see Call APIs and View Lifetime).

### Load Balancing

`ROUND_ROBIN` is the default; `RANDOM` / `SOURCE_HASH` / `LOWEST_LOAD` / `CONSISTENT_HASH` are selected via `RpcClient::setloadbalanceStrategy`. `CONSISTENT_HASH` only means something when the caller supplies a key (e.g. user or tenant ID); the only in-repo consumer is the benchmark (`example/benchmark/benchmark_consistent_hash.cc`), so no default traffic uses it. On failure, retries walk the ring to the next host — no cache affinity is promised.

### Registry HA

Multiple Registry instances share an etcd backend. `SO_REUSEPORT` distributes connections on the same port. etcd lease + CAS transaction elects a leader (5s TTL, 1s renewal). Only the leader runs expiration sweep; followers rely on client-side 10s health checks.

### Circuit Breaker

Three-state state machine (CLOSED → OPEN → HALF_OPEN → CLOSED), per method×host granularity. State is held in-process by `MemoryCircuitStore` behind the `ICircuitStateStore` interface. The etcd backend was removed: it keyed state per instance, relied on last-write-wins, and loaded lazily on first access, so it could not represent a shared circuit state across instances.

### Token Bucket Rate Limiting

Provider-side `TokenBucket` generates tokens at a fixed rate. Excess requests return `BACKOFF` with `retry_after_ms`. The Client auto-waits before retrying.

### Distributed Tracing

`trace_id` (UUID) + `span_id` propagated via JSON payload or Proto envelope fields. grep the same trace_id across Client/Registry/Provider logs to reconstruct full call chains.

### Async Logging

Double-buffered async logger with background `AsyncLooper` thread. Five levels (DEBUG~FATAL). Supports console, file, and rolling file sinks.

### Pub/Sub Topics

Six forwarding strategies: `BROADCAST`, `ROUND_ROBIN`, `FANOUT`, `SOURCE_HASH`, `PRIORITY`, `REDUNDANT`. Shares the underlying messaging and network layer with RPC.

### API Gateway

A standalone process that shares dlmuduo networking and the RpcClient call chain with the RPC server. It translates HTTP/JSON into LV-framed Proto, forwarding to backend RPC services while handling protocol adaptation, ingress rate limiting, circuit-breaking, and monitoring.

- **Networking**: reuses dlmuduo `TcpServer` (EventLoop + IO thread pool). HTTP/1.1 parsing completes synchronously inside the IO thread callback.
- **Routing**: `HttpRouter` supports exact match (O(1) hash table) and prefix match (`/api/user/*`), same `unordered_map` pattern as `ProtoRpcRouter`.
- **Protocol translation**: HTTP JSON body → `google::protobuf::util::JsonStringToMessage` → `RpcClient::call_proto` → Proto response → `MessageToJsonString` → HTTP JSON back.
- **Governance reuse**: `RpcClient`'s built-in `CircuitBreaker`, timeout control, and BACKOFF retry are inherited without changes. An additional `TokenBucket` at the gateway entry returns HTTP 429 with a `Retry-After` header when the bucket is empty.
- **Metrics**: independent `MetricsServer` endpoint (default `:9091`), exposing `gateway_requests_total` / `gateway_request_duration_us` (histogram) / `gateway_errors_total` (per path×code).
- **Diagnostics**: `GET /diagnose` returns rate limiter state and all circuit breaker states in a single JSON blob.
- **Startup**: `./bin/gateway_server <backend_host> <backend_port> <http_port> <metrics_port>`, default backend port 8889.

### Observability (Prometheus /metrics)

Built-in Prometheus text-format (0.0.4) endpoint covering the core of brpc's `/vars`. The design is "inline instrumentation in business threads + on-demand export in a dedicated thread":

- **Instrumentation**: Counter/Gauge/Histogram are `std::atomic`-based (relaxed). Business threads bump values in place while handling requests — no collector thread, no queue. The Registry singleton lazily creates series on first use.
- **Export**: a single `MetricsServer` thread (dlmuduo EventLoop + Channel) listens on `:9090`; on scrape it reads atomic snapshots and renders text. `process_*` metrics (CPU/RSS/fds/threads/loadavg) are read from `/proc` at scrape time — zero cost when nobody scrapes.
- **Coverage**: server-side `rpc_requests_total` / `rpc_request_duration_us` (histogram) / `rpc_concurrency` / `rpc_errors_total` / `rpc_connection_count`; client-side `rpc_client_*` (RTT/concurrency/errors); governance `circuit_breaker_state` / `token_bucket_available` / `rpc_rate_limited_total` / `registry_heartbeats_total`.
- **Percentile strategy**: the process only stores raw histogram buckets; P99 is computed query-side via `histogram_quantile()` (same as official client libraries; brpc computes sliding-window percentiles in-process — a different trade-off).
- **Convention details**: error counters are pre-registered at 0 on startup (distinguishing "zero errors" from "series absent"); monotonic gauges with a `_total` suffix export TYPE counter; 15-digit precision prevents large values degrading into scientific notation.
