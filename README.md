# lyqtRpc

[![CI](https://github.com/lczllx/lyqtRpc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lczllx/lyqtRpc/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[中文](README.zh-CN.md)

> A lightweight C++20 RPC framework built on dlmuduo + Protobuf. Dual TCP / shared-memory transport (body-level zero-copy fast paths for Protobuf and FlatBuffers on SHM), etcd registry, circuit breaker, token bucket, distributed tracing, Prometheus metrics, and an HTTP-to-RPC API gateway — all in one repo.

Author: lczllx · Language: C++20 · Network: dlmuduo · Transport: TCP & SHM (body-level zero-copy fast paths, Protobuf & FlatBuffers) · Serialization: Protobuf, JSON, FlatBuffers · Build: CMake

## Highlights

- **Dual transport**: TCP (LV variable-length framing) and SHM (per-client ring buffer; Protobuf `SerializeToArray` and FlatBuffers builders write directly into the ring, and readers parse/map the body in place — the body is not copied inside the transport, but message objects are still materialized)
- **Service governance**: etcd registry, heartbeat keep-alive, CAS leader election, load reporting, three-state circuit breaker, token bucket rate limiting
- **Call models**: synchronous, `std::future` async, and callback-based
- **Pluggable serialization**: `ISerializer` abstraction, default Protobuf, JSON for debugging, FlatBuffers for the SHM fast path (direct ring build with a heap fallback when the encoded frame does not fit)
- **SHM API levels**: `send()` is the typed API — a Flat response is still bridged into an `RpcResponse` object; `send_flat()` + `setFlatResponseHandler()` is the opt-in fast path that hands the in-place `fb::RpcResponse` to the callback, and that view is valid only for the duration of the callback
- **Distributed tracing**: `trace_id` + `span_id` end-to-end propagation
- **Multi-client concurrency**: SHM path with dlmuduo `EventLoopThread` worker pool, per-client independent ring buffers; one client can be shared across threads — concurrent sends are serialized by the per-direction write lock
- **Observability**: built-in Prometheus `/metrics` endpoint (text format 0.0.4), covering request count / latency histogram / concurrency / error count / connection count / circuit breaker state / token bucket / process-level metrics — mirrors brpc `/vars`
- **API Gateway**: HTTP→RPC gateway on the same dlmuduo foundation, with route matching, rate limiting, circuit breaker, Prometheus metrics, and distributed tracing — deployed as a separate process, zero changes to the RPC framework

## Performance: lyqtRpc vs brpc

For new measurements, use the [TCP and SHM median runner](docs/benchmark/reproduce.md). Report these separately from the historical best runs below.

Test environment: 4C8G cloud VM, Ubuntu 22.04, g++ 11.4.0, all Protobuf, echo payload. brpc 1.17.0.

Method: the brpc column takes the median of its per-second samples (`-connection_type=single`, `pooled` for the 4-thread row); that output carries only mean latency, so the brpc P99 cells are left blank. The lyqtRpc columns are 30-second steady-state runs on the same host: the **chenshuo muduo** columns predate the migration to dlmuduo, and the **dlmuduo** columns take the best (highest-QPS) run measured for each cell, with both the host and network-library root loggers set to FATAL (the network library's default DEBUG level writes one line per poll).

### Single-thread latency & throughput

| Payload | brpc TCP | lyqtRpc TCP Proto (chenshuo muduo) | lyqtRpc TCP Proto (dlmuduo) | lyqtRpc SHM Proto ZC (chenshuo muduo) | lyqtRpc SHM Proto ZC (dlmuduo) |
|---|---:|---:|---:|---:|---:|
| 16B QPS | 14,038 | 10,094 | 8,651 | **28,561** | 23,355 |
| 16B mean | 69μs | 98μs | 115μs | — | — |
| 16B P99 | — | 146μs | 176μs | **36μs** | 59μs |
| 64KB QPS | 4,241 | 2,209 | 2,709 | **12,888** | 11,772 |
| 64KB mean | 227μs | 444μs | 365μs | — | — |
| 64KB P99 | — | 707μs | 726μs | **120μs** | 124μs |

### 4-thread concurrency

| Metric | brpc TCP | lyqtRpc TCP Proto (chenshuo muduo) | lyqtRpc TCP Proto (dlmuduo) | lyqtRpc SHM Proto ZC (chenshuo muduo) | lyqtRpc SHM Proto ZC (dlmuduo) |
|---|---:|---:|---:|---:|---:|
| QPS | 47,075 | 33,379 | 27,689 | 127,197 | **139,854** |
| Mean | 82μs | 119μs | 143μs | — | — |
| P99 | — | 217μs | 310μs | 52μs | **48μs** |

The gap between the two lyqtRpc column sets reflects the code and machine state at the time of each run, not the network library alone: rebuilt on the same host, the pre-migration chenshuo-muduo revision reaches only 0.60–0.85× of the earlier muduo figures (SHM 4 threads excepted, at 1.03×). In a same-host paired A/B (current and pre-migration builds interleaved, 3 reps per cell), dlmuduo is 1.09× the old fork at TCP 16B single-thread, 1.20× at TCP 64KB single-thread, 0.95× at TCP 16B 4 threads, and 0.96× / 1.03× / 1.08× for SHM 16B single-thread / 64KB single-thread / 16B 4 threads; run-to-run spread on this shared VM is wide (up to ~2× on TCP 64KB and ~30% on 4-thread SHM), so the two libraries are effectively at parity on these cells. On the dlmuduo columns, SHM is 1.7× brpc at 16B single-thread, 2.8× at 64KB and 3.0× at 4 threads; TCP reaches ≈62% of brpc at 16B single-thread, ≈64% at 64KB and ≈59% at 4 threads.

The P2 matrix — flat direct vs flat heap fallback vs proto vs JSON, four payloads, 1/4/8 threads, 3 reps, ring-size scan, shared-client reference, plus per-request CPU and allocation counters — is in [docs/benchmark/shm-matrix.md](docs/benchmark/shm-matrix.md), together with the machine/toolchain, compile flags, and exact repro commands.

## Quick Start

Requirements: g++ 11 or newer (C++20). The quick build script uses CMake presets (schema version 3) and requires CMake ≥ 3.21.

```bash
git clone https://github.com/lczllx/lyqtRpc.git
cd lyqtRpc
git submodule update --init --recursive
bash autobuild/quick_build.sh
```

### Docker

```bash
bash autobuild/docker.sh doctor
bash autobuild/docker.sh setup
```

### Examples

```bash
# TCP RPC (requires etcd)
docker compose up -d etcd
bash demosh/demo.sh etcd

# SHM Proto zero-copy (no extra dependencies)
cd rpc/build
./bin/shm_proto_server &
./bin/shm_proto_client

# Full-path benchmark
cd example/shm && bash run_shm_benchmark.sh all
```

### Prometheus metrics

```bash
cd rpc/build
./bin/benchmark_server 8889 0 8080 0 &
./bin/benchmark_client single echo 2000 1 1
curl localhost:9090/metrics
```

Add the address to `prometheus.yml` `scrape_configs`. Percentiles are computed query-side:
`histogram_quantile(0.99, rate(rpc_request_duration_us_bucket[1m]))`.

### API Gateway

```bash
cd rpc/build
./bin/benchmark_server 8889 &      # 1. start RPC backend
./bin/gateway_server &             # 2. start gateway (HTTP :8080, metrics :9091)

curl -d '{"data":"hello"}' localhost:8080/api/echo   # → RPC echo backend
curl localhost:8080/api/health                        # → health check
curl localhost:8080/diagnose                          # → rate limiter + breaker status
curl localhost:9091/metrics | grep gateway            # → gateway metrics
```

## Architecture

```
Provider ──REGISTER/HEARTBEAT──> Registry(etcd) <──DISCOVER── Consumer
   │                                                          │
   └── RPC call ────────────────────────────────────────────>─┘
```

- **LV framing**: `| 4B total_len | 4B msg_type | 4B id_len | id | body |`
- **SHM transport**: Protobuf `SerializeToArray` / FlatBuffers direct build both write into the ring → `eventfd` → in-place read, so the body is not copied inside the transport (one copy only when a frame straddles the ring tail or the direct build does not fit), bypassing TCP; message objects are still materialized on the far side, so this is not end-to-end zero-copy
- **Registry backend**: `LCZ_ETCD` env var switches between Memory / Etcd; defaults to in-memory
- **Circuit breaker**: three-state (CLOSED→OPEN→HALF_OPEN), method×host granularity, state held in-process by `MemoryCircuitStore`
- **Load balancing**: ROUND_ROBIN (default) / RANDOM / SOURCE_HASH / LOWEST_LOAD / CONSISTENT_HASH. CONSISTENT_HASH is opt-in and needs a caller-supplied key; only the benchmark routes through it — retries walk the ring to a different host, and no cache affinity is promised
- **Rate limiter**: `TokenBucket` + `BACKOFF` automatic backoff and retry
- **Thread pool**: dlmuduo `EventLoopThread`, per-client ring buffer, SPSC across processes (local concurrent sends serialized by the write lock)

> See [docs/en/architecture-en.md](docs/en/architecture-en.md) for detailed flowcharts.

## Directory

```text
lyqtRpc/
├── rpc/
│   ├── src/
│   │   ├── client/           # RpcClient, ClientDiscover, CircuitBreaker, ShmClient
│   │   ├── server/           # RpcServer, Registry, LeaderElection, ShmServer
│   │   └── general/          # ShmChannel, LVProtocol, MessageFactory, Serializer
│   ├── tests/                # 314 GTest cases
│   ├── example/              # Examples + benchmarks
│   ├── proto/                # Protobuf definitions
│   ├── log_system/           # standalone logger (Git submodule, shared with dlmuduo)
│   └── muduo/                # dlmuduo network lib (Git submodule)
├── gateway/
│   ├── src/                  # HttpServer, HttpRouter, GatewayHandler, DiagnoseHandler
│   └── example/              # gateway_server entry point
├── autobuild/                # Build + Docker scripts
├── demosh/                   # Demo scripts
├── docs/                     # Design docs (cn + en)
├── grafana/dashboards/       # Grafana dashboard JSON
├── Dockerfile
└── docker-compose.yml
```

## Build

See the [C++ API and package guide](docs/en/api.md) for installation, source integration and compatibility.

Two ways to build — system deps (fast) or vcpkg (zero-setup, cross-platform).

### 1. System deps (apt) — recommended

**Dependencies** (one `apt install`):
```bash
sudo apt-get install -y build-essential cmake g++ make \
  libboost-dev libjsoncpp-dev libcurl4-openssl-dev \
  protobuf-compiler libprotobuf-dev \
  flatbuffers-compiler libflatbuffers-dev    # optional, for SHM FlatBuf path
```

**Compile** (CMake presets):
```bash
cd lyqtRpc/rpc
cmake --preset system -B build -DLCZ_RPC_BUILD_EXAMPLES=ON
cmake --build build -j$(nproc)
```

> The `log_system` library needs {fmt} 12; if only an older system fmt is installed (for example Ubuntu 22.04 ships 8.1.1), CMake downloads and builds fmt 12.2.0 automatically.

**Unit tests**: add `-DLCZ_RPC_BUILD_TESTS=ON` (needs `libgtest-dev`), then run `./build/bin/lcz_rpc_unit_tests`.

Download the [coverage report](docs/en/coverage.md) from CI or run `bash autobuild/coverage.sh`.

### 2. vcpkg (zero apt deps, cross-platform)

```bash
cd lyqtRpc/rpc
cmake --preset vcpkg -B build-vcpkg -DLCZ_RPC_BUILD_EXAMPLES=ON
cmake --build build-vcpkg -j$(nproc)
```

First build downloads and compiles all deps (protobuf / curl / jsoncpp / flatbuffers / gtest / benchmark / fmt) from source — ~30min. Subsequent builds are cached.

## Roadmap

- [x] GitHub Actions CI (build + full unit suite against etcd + FlatBuffers gate assertion + Prometheus /metrics, SHM zero-copy and API Gateway smoke tests + consistent-hash distribution check + Docker image; separate ASan/UBSan, TSan and libFuzzer jobs)
- [x] Docker image + docker-compose
- [x] etcd registry backend (Lease + LCZ_ETCD env-var switch)
- [x] Three-state circuit breaker (method×host, configurable)
- [x] Registry multi-instance HA (etcd lease + CAS election)
- [x] Token bucket rate limiting + BACKOFF
- [x] Distributed tracing (trace_id/span_id)
- [x] Pluggable serializer (ISerializer + ProtobufSerializer)
- [x] Prometheus /metrics (QPS / latency histogram / error codes / process metrics)

## Known Limitations

- TCP path reuses long-lived connections per host (connection pool), but each host still has a single connection — `send()` serializes behind a lock when threads share a host; protocol multiplexing (stream_id) still pending
- etcd heartbeat re-registers on every keepalive failure (lease TTL too short), write amplification under load
- SHM zero-copy covers both directions for Protobuf and FlatBuffers on the fast path: FlatBuffers builds directly into the ring when the encoded frame fits the remaining contiguous space, otherwise it falls back to a heap builder plus one body copy (`LCZ_SHM_DISABLE_DIRECT_WRITE=1` forces the fallback); JSON SHM frames copy on both ends; a Protobuf write falls back to one string copy when the frame does not fit the contiguous ring tail. On the client a Flat response skips the `RpcResponse`/JSON bridge only when `setFlatResponseHandler()` is set, and the handler view is valid only during the callback (copy anything retained)
- SHM sessions are reclaimed when the client goes away, so `max_clients` is a *concurrency* cap rather than a lifetime total: the AF_UNIX socket used for the handshake is kept open as a per-session liveness channel, the owning server worker watches it (`EPOLLIN`/`EPOLLHUP`), and on peer EOF the session's segment is unlinked, its eventfds and liveness socket are closed, and the slot id is released for reuse. Eventfds cannot signal peer close (both sides hold fds to the same kernel object), hence the extra socket; clients must keep it open for the whole session and must not write on it, and a half-close (`shutdown(SHUT_WR)`) counts as death. Only the server watches the channel, so servers that do not implement it (legacy or test fakes) still work
- No auth / encryption; no streaming RPC; Topic has no persistence
- Unit tests cover core modules, circuit breaker, registry, load balancing, retry/backoff, topic, the SHM adaptor, the SHM channel concurrency contract (one channel written by several threads, a shared client with concurrent `send()`/`send_flat()`, flat direct-write and heap fallback (both paths mixed concurrently on one ring), and the response-direction fast path), and a real-TCP integration layer: framing (sticky/split/half frames), out-of-order response IDs, timeouts and late responses, a server process killed mid-call, invalid and oversized frames, no auto-reconnect after disconnect, and concurrent send/shutdown on a shared client. Still untested: registry and gateway over real TCP, negative-length frames (they wait forever by design), and complete frames of 10MB or more (the 10MB cap only fires on incomplete frames, so such a frame is closed mid-stream). Long-running behavior has its own soak suite (`ShmSoakTest.*`): sustained traffic with ring wrap-around, high-frequency client churn against one long-running server (driven past `max_clients` sessions, checking that the server's fds, threads and shm segments return to baseline after every disconnect), and repeated server SIGKILL/restart. Duration is set by `LCZ_SHM_SOAK_SECONDS` (default 3s in CI); `rpc/tests/run_shm_soak.sh` runs the same tests for hours (default 6h, `SMOKE=1` for 60s)

## License

lyqtRpc is licensed under the [MIT License](LICENSE). [dlmuduo](rpc/muduo), [log_system](rpc/log_system) and other third-party components retain their own licenses.

[Changelog](CHANGELOG.md)
