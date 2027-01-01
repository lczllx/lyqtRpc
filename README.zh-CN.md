# lyqtRpc

[![CI](https://github.com/lczllx/lyqtRpc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lczllx/lyqtRpc/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md)

> 基于 dlmuduo + Protobuf 的轻量级 C++20 RPC 框架。支持 TCP / 共享内存双传输模式（SHM 上 Protobuf 与 FlatBuffers 的 body 级零拷贝快速路径），集成 etcd 注册中心、熔断器、令牌桶流控、分布式追踪、Prometheus 可观测性、HTTP→RPC API 网关。

作者：lczllx · 语言：C++20 · 网络：dlmuduo · 传输：TCP & SHM（body 级零拷贝快速路径，Protobuf & FlatBuffers） · 序列化：Protobuf, JSON, FlatBuffers · 构建：CMake

## 功能亮点

- **双传输模式**：TCP（LV 变长协议）和 SHM（per-client ring buffer + Protobuf `SerializeToArray` 直写；FlatBuffers 也在 ring 内直接构建，读端就地解析/映射——传输层不拷 body，但对端仍会把字段物化成消息对象）
- **服务治理**：etcd 注册中心、心跳保活、CAS 选主、负载上报、三态熔断器、令牌桶流控
- **调用方式**：同步、`std::future` 异步、回调三种模式
- **序列化可插拔**：`ISerializer` 抽象接口，默认 Protobuf，支持 JSON 调试、FlatBuffers 在 SHM 快速路径上直写 ring（编码后放不下时回退堆构建）
- **SHM 两级 API**：`send()` 是通用入口——Flat 响应仍会桥接成 `RpcResponse` 对象；`send_flat()` + `setFlatResponseHandler()` 是 opt-in 快路径，把就地映射的 `fb::RpcResponse` 直接交给回调，该视图只在回调期间有效
- **分布式追踪**：`trace_id` + `span_id` 全链路透传
- **多客户端并发**：SHM 路径服务端 dlmuduo `EventLoopThread` 线程池，per-client 独立 ring buffer；同一个 client 可被多线程共享，并发 send 由方向写锁串行化
- **可观测性**：内建 Prometheus `/metrics` 端点（文本协议 0.0.4），暴露请求量/延迟直方图/并发度/错误数/连接数/熔断状态/令牌桶余量/进程级指标，覆盖 brpc `/vars` 核心项
- **API 网关**：基于同一套 dlmuduo 基础设施的 HTTP→RPC 网关，支持路由匹配/限流/熔断/指标/全链路追踪，独立进程零侵入部署

## 性能：lyqtRpc vs brpc

新测量请使用 [TCP / SHM 多轮中位数脚本](docs/benchmark/reproduce.md)，与下表的历史最佳值分开报告。

测试环境：4C8G 云机, Ubuntu 22.04, g++ 11.4.0, 全部 Protobuf 序列化, echo 字符串回显。brpc 1.17.0。

测试方法：brpc 侧为逐秒采样取中位数（`-connection_type=single`，4 线程为 `pooled`），其输出只有平均延迟，故 P99 留空。lyqtRpc 各列均为同一台机器上的 30 秒稳态压测：**chenshuo muduo** 两列测于迁移到 dlmuduo 之前，**dlmuduo** 两列取各格 QPS 最高的一次实测，测量时宿主与网络库的 root logger 均设为 FATAL（网络库默认 DEBUG 级别每次 poll 打一行）。

### 单线程延迟与吞吐

| 载荷 | brpc TCP | lyqtRpc TCP Proto (chenshuo muduo) | lyqtRpc TCP Proto (dlmuduo) | lyqtRpc SHM Proto ZC (chenshuo muduo) | lyqtRpc SHM Proto ZC (dlmuduo) |
|---|---:|---:|---:|---:|---:|
| 16B QPS | 14,038 | 10,094 | 8,651 | **28,561** | 23,355 |
| 16B 平均延迟 | 69μs | 98μs | 115μs | — | — |
| 16B P99 | — | 146μs | 176μs | **36μs** | 59μs |
| 64KB QPS | 4,241 | 2,209 | 2,709 | **12,888** | 11,772 |
| 64KB 平均延迟 | 227μs | 444μs | 365μs | — | — |
| 64KB P99 | — | 707μs | 726μs | **120μs** | 124μs |

### 4 线程并发

| 指标 | brpc TCP | lyqtRpc TCP Proto (chenshuo muduo) | lyqtRpc TCP Proto (dlmuduo) | lyqtRpc SHM Proto ZC (chenshuo muduo) | lyqtRpc SHM Proto ZC (dlmuduo) |
|---|---:|---:|---:|---:|---:|
| QPS | 47,075 | 33,379 | 27,689 | 127,197 | **139,854** |
| 平均延迟 | 82μs | 119μs | 143μs | — | — |
| P99 | — | 217μs | 310μs | 52μs | **48μs** |

两组 lyqtRpc 列之间的差距来自各自运行时的代码与机器状态，而不只是换网络库：把迁移前的 chenshuo muduo 提交在本机重编重测，它只有此前 muduo 数字的 0.60–0.85 倍（SHM 4 线程除外，1.03 倍）。同机配对 A/B（当前构建与迁移前构建交错运行，每格 3 次）中，dlmuduo 相对旧 fork 在 TCP 16B 单线程为 1.09 倍、TCP 64KB 单线程 1.20 倍、TCP 16B 4 线程 0.95 倍；SHM 16B 单线程 / 64KB 单线程 / 16B 4 线程分别为 0.96 / 1.03 / 1.08 倍；这台共享云机的轮间波动大（TCP 64KB 最大约 2 倍，4 线程 SHM 约 30%），这些格子上两个库实际持平。按 dlmuduo 列看，SHM 在 16B 单线程是 brpc 的 1.7 倍、64KB 2.8 倍、4 线程 3.0 倍；TCP 在 16B 单线程约为 brpc 的 62%、64KB 约 64%、4 线程约 59%。

P2 矩阵（Flat 直写 / Flat 堆回退 / Proto / JSON 四条路径 × 四档载荷 × 1/4/8 线程，3 次重复，另含环尺寸扫描、共享 client 参照、逐请求 CPU 与分配计数）见 [docs/benchmark/shm-matrix.md](docs/benchmark/shm-matrix.md)，机器与工具链、编译参数、复现命令都在该报告中。

## 快速开始

环境要求：g++ 11 及以上（支持 C++20）。快速构建脚本使用 CMake 预设（格式版本 3），需要 CMake ≥ 3.21。

```bash
git clone https://github.com/lczllx/lyqtRpc.git
cd lyqtRpc
git submodule update --init --recursive
bash autobuild/quick_build.sh
```

### Docker 部署

```bash
bash autobuild/docker.sh doctor   # 诊断环境
bash autobuild/docker.sh setup    # 自动配网 + 构建镜像 + 启动
```

### 运行示例

```bash
# TCP RPC 示例（需先启动 etcd）
docker compose up -d etcd
bash demosh/demo.sh etcd

# SHM Proto 零拷贝示例（无需额外依赖）
cd rpc/build
./bin/shm_proto_server &
./bin/shm_proto_client

# 全路径压测
cd example/shm && bash run_shm_benchmark.sh all
```

### 查看 Prometheus 指标

```bash
cd rpc/build
./bin/benchmark_server 8889 0 8080 0 &
./bin/benchmark_client single echo 2000 1 1
curl localhost:9090/metrics    # 请求量/延迟直方图/错误数/连接数/process_*
```

接入 Prometheus 只需在 `prometheus.yml` 的 `scrape_configs` 里加上该地址；
P99 等分位数用查询侧计算：`histogram_quantile(0.99, rate(rpc_request_duration_us_bucket[1m]))`。

### API 网关

```bash
cd rpc/build
./bin/benchmark_server 8889 &      # 1. 起 RPC 后端
./bin/gateway_server &             # 2. 起网关（HTTP :8080, metrics :9091）

curl -d '{"data":"hello"}' localhost:8080/api/echo   # → RPC echo 后端
curl localhost:8080/api/health                        # → 网关健康检查
curl localhost:8080/diagnose                          # → 限流熔断诊断
curl localhost:9091/metrics | grep gateway            # → 网关专属指标
```

## 架构

```
Provider ──REGISTER/HEARTBEAT──> Registry(etcd) <──DISCOVER── Consumer
   │                                                          │
   └── RPC call ────────────────────────────────────────────>─┘
```

- **LV 协议帧**：`| 4B total_len | 4B msg_type | 4B id_len | id | body |`
- **SHM 传输**：Protobuf `SerializeToArray` / FlatBuffers 直接构建都写进 ring → `eventfd` → 就地读，传输层两端都不拷贝 body（仅当帧跨 ring 尾部或直接构建放不下时回退一次拷贝），绕过 TCP 协议栈；对端仍会把字段物化成消息对象，所以不是端到端零拷贝
- **注册存储**：`LCZ_ETCD` 环境变量切换 Memory/Etcd 后端，默认单机内存模式
- **熔断器**：三态（CLOSED→OPEN→HALF_OPEN），method×host 粒度，状态由进程内 `MemoryCircuitStore` 保存
- **负载均衡**：ROUND_ROBIN（默认）/ RANDOM / SOURCE_HASH / LOWEST_LOAD / CONSISTENT_HASH。CONSISTENT_HASH 为可选策略，需要调用方传 key，仓库内只有基准程序走这条路径；故障重试沿环换下一台主机，不承诺缓存亲和
- **流控**：`TokenBucket` + `BACKOFF` 自动退避重试
- **线程池**：dlmuduo `EventLoopThread`，per-client 独立 ring buffer，跨进程 SPSC（本进程内并发 send 由写锁串行化）

> 详细的流程图、注册发现、心跳摘除、超时控制见 [docs/cn/architecture.md](docs/cn/architecture.md)

## 目录

```text
lyqtRpc/
├── rpc/
│   ├── src/
│   │   ├── client/           # RpcClient, ClientDiscover, 熔断器, ShmClient 系列
│   │   ├── server/           # RpcServer, Registry, 选举, ShmServer 系列
│   │   └── general/          # ShmChannel, LVProtocol, 消息工厂, 序列化器
│   ├── tests/                # 314 个 GTest 单测
│   ├── example/              # 示例 + 压测
│   ├── proto/                # protobuf 定义
│   ├── log_system/           # 独立日志库（Git 子模块，dlmuduo 共用）
│   └── muduo/                # dlmuduo 网络库（Git 子模块）
├── gateway/
│   ├── src/                  # HttpServer, HttpRouter, GatewayHandler, DiagnoseHandler
│   └── example/              # gateway_server 启动入口
├── autobuild/                # 构建 + Docker 脚本
├── demosh/                   # 演示脚本
├── docs/                     # 设计文档（中英双语）
├── grafana/dashboards/       # Grafana 面板 JSON
├── Dockerfile
└── docker-compose.yml
```

## 构建

安装、源码接入和版本兼容性见 [C++ API 与 CMake 接入指南（英文）](docs/en/api.md)。

两种方式二选一 —— 系统依赖（快）或 vcpkg（零配置、跨平台）。

### 1. 系统依赖（apt）—— 推荐

**依赖**：（`apt install` 一行搞定）
```bash
sudo apt-get install -y build-essential cmake g++ make \
  libboost-dev libjsoncpp-dev libcurl4-openssl-dev \
  protobuf-compiler libprotobuf-dev \
  flatbuffers-compiler libflatbuffers-dev    # SHM FlatBuf 路径可选
```

**编译**（CMake presets）：
```bash
cd lyqtRpc/rpc
cmake --preset system -B build -DLCZ_RPC_BUILD_EXAMPLES=ON
cmake --build build -j$(nproc)
```

> 日志库 `log_system` 需要 {fmt} 12；如果系统只有旧版 fmt（如 Ubuntu 22.04 的 8.1.1），CMake 会自动下载并构建 fmt 12.2.0。

**运行单测**：加 `-DLCZ_RPC_BUILD_TESTS=ON`（需已安装 `libgtest-dev`），构建后 `./build/bin/lcz_rpc_unit_tests`。

[覆盖率报告](docs/en/coverage.md) 可通过 CI 下载，也可运行 `bash autobuild/coverage.sh` 生成。

### 2. vcpkg（零 apt 依赖、跨平台）

```bash
cd lyqtRpc/rpc
cmake --preset vcpkg -B build-vcpkg -DLCZ_RPC_BUILD_EXAMPLES=ON
cmake --build build-vcpkg -j$(nproc)
```

首次构建会从源码下载并编译全部依赖（protobuf / curl / jsoncpp / flatbuffers / gtest / benchmark / fmt），约 30 分钟；后续构建有缓存。

## 规划

- [x] Github Actions CI（编译 + etcd 下全量单测 + FlatBuffers 门控断言 + Prometheus /metrics、SHM 零拷贝、API 网关三个 smoke test + 一致性哈希分布检查 + Docker 镜像；另有 ASan/UBSan、TSan、libFuzzer 三个独立 job）
- [x] Docker 镜像 + docker-compose 编排
- [x] etcd 注册存储（Lease + 环境变量切换 Memory/Etcd 后端）
- [x] 三态熔断器（method×host 粒度，环境变量可配）
- [x] 注册中心多实例 HA（etcd lease + CAS 选举）
- [x] 令牌桶流控 + BACKOFF 退避
- [x] 分布式追踪（trace_id/span_id 全链路透传）
- [x] 序列化器抽象（ISerializer 接口 + ProtobufSerializer）
- [x] 监控导出（Prometheus /metrics，QPS/延迟直方图/错误码/进程级指标）

## 已知缺陷

- TCP 路径已按 host 复用长连接（连接池），但同一 host 仍是单连接，多线程打同一 host 时 `send()` 持锁排队；协议多路复用（stream_id）待做
- etcd 心跳每次 keepalive 失败后重新注册（Lease TTL 偏短），高频场景有写放大
- SHM 零拷贝的快速路径双向覆盖 Protobuf 与 FlatBuffers：FlatBuffers 在编码结果放得进 ring 剩余连续空间时直接构建，否则回退到堆构建 + 一次 body 拷贝（`LCZ_SHM_DISABLE_DIRECT_WRITE=1` 强制回退）；JSON 帧两端都拷贝；Protobuf 帧跨 ring 尾部时写端回退一次 string 拷贝。客户端只有设置 `setFlatResponseHandler()` 后 Flat 响应才跳过 `RpcResponse`/JSON 桥接，且回调拿到的视图只在回调期间有效（要保留必须拷贝）
- SHM 会话在客户端退出后回收，因此 `max_clients` 限的是**并发**会话数而非生命周期累计数：握手用的 AF_UNIX 连接在会话期间保持打开，作为存活通道由所属 worker 的 epoll 监听（`EPOLLIN`/`EPOLLHUP`），对端 EOF 时服务端 unlink 该会话的 shm 段、关闭两个 eventfd 与存活 socket，并归还槽位编号供复用。eventfd 两侧 fd 指向同一内核对象，无法感知对端关闭，所以需要这条额外 socket；客户端必须整段会话保持打开且不得在其上写数据，半关闭（`shutdown(SHUT_WR)`）也按退出处理。只有服务端监听该通道，未实现此机制的旧服务端或测试桩仍可正常工作
- 无鉴权/加密、无流式 RPC、Topic 无持久化
- 单测已覆盖核心模块、熔断器、注册中心、负载均衡、重试/退避、Topic、SHM 适配层、SHM 并发契约（同一通道多线程写、共享 client 多线程 `send()`/`send_flat()`、Flat 直写与堆回退（含同一环内两条路径并发混合）、响应方向快路径）与真实 TCP 链路：粘包/拆包/半包、乱序响应 ID、超时与迟到响应、服务端进程被中途杀死、非法帧与超长帧、断连不自动重连、共享 client 并发发送与关闭。尚未覆盖：注册中心与网关的真实 TCP、负长度帧（按设计永久等待）、≥10MB 的完整帧（10MB 上限只对不完整帧生效，这种帧在流式到达途中就会被关闭）。长跑行为有独立 soak 套件（`ShmSoakTest.*`）：持续收发并反复回绕、在同一个长期运行的服务端上高频连接/断开（累计会话数远超 `max_clients`，并断言每次断连后服务端 fd、线程数与 shm 段数回到基线）、server 反复 SIGKILL/重启。时长由 `LCZ_SHM_SOAK_SECONDS` 控制（CI 缺省 3 秒）；`rpc/tests/run_shm_soak.sh` 用同一批用例跑小时级（默认 6 小时，`SMOKE=1` 为 60 秒）

## 许可证

lyqtRpc 采用 [MIT 许可证](LICENSE)。[dlmuduo](rpc/muduo)、[log_system](rpc/log_system) 和其他第三方组件保留各自的许可证。

[更新日志](CHANGELOG.md)
