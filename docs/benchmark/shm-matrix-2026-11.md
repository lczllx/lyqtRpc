# P2 SHM 性能矩阵（2026-11-30，44 列版）

P2 阶段（SHM 四条路径对比）的实测记录。本版取代 2026-11-29 的 28 列版本：
测量逻辑（服务端统计窗口、失败分类、延迟采样）都变了，数字不能混用。
本版数据在独立克隆的干净工作区上测得：`a9e093d54ce8`（`main`），工作树无改动，
侧车记录 `commit=a9e093d54ce8 branch=main`。
旧版数据保留为 `shm-matrix-2026-11-legacy@2a1fc1e.csv`（28 列，`2a1fc1e58eb5`），
仅用于追溯；本报告的结论只引用同目录的 `shm-matrix-2026-11.csv`（186 案例 × 44 列）
与它的 `shm-matrix-2026-11.csv.meta.txt` 侧车。

## 1. 结论摘要

- **FlatBuffers 直写路径（`send_flat()` + `FlatResponseHandler` 就地视图）两端都是零分配**：
  客户端每请求 0 次堆分配，服务端进程每请求同样 0 次；被埋点的 body 拷贝两端都是 0。
  代价是每请求各 1 个 56 B 的 PAD 帧（请求、响应各一次）。
- **相对堆回退路径，直写的优势随载荷增大**：4 线程下 64KB/1MB 为 1.72×/2.33×；
  16B/1KB 为 1.04×/0.97×，但两组重复区间重叠，不能读成回退路径更快——直写省下的
  2–3 次分配和 1 次拷贝要在 64KB 以上才压过固定开销。
- **Proto 也不 memcpy body**（`reserve_request` → `SerializeToArray` 直写，读端就地解析），
  但客户端每请求 10 次、服务端 14 次堆分配；flat 在 4 线程下快 1.53×/1.54×/3.25×/9.83×
  （16B→1MB）。
- **JSON 每往返客户端 2 次拷贝（写请求 + 读响应）、服务端同样 2 次**，两端各 50–64 次
  堆分配；1MB 时只有 240 QPS，约为 flat 的 1/58。
- **这台 4 vCPU 机器上 4 线程已接近饱和**：8 线程没有带来吞吐收益（各路径的 4t/8t
  重复区间基本重叠或 8t 更低），尾延迟放大，18 次失败全部出现在 8 线程组。
- **“零拷贝”不能扩写成“所有 SHM 调用端到端零拷贝”**：它只覆盖 FlatBuffers 直写的 body
  数据面。帧头、PAD 帧、eventfd 通知、回调解引用仍在；JSON 与 flat-heap 明确有拷贝；
  回调视图只在回调期间有效。

以上数字对应 `a9e093d54ce8`。2026-12-01 在 `e49ec76c71ac` 上的复核见 §9：
吞吐与延迟结论不变，仅 proto 服务端分配数由 14 变为 15。

## 2. 版本对应与重跑原因

### 2.1 本次数据对应的代码

- 基线提交：`a9e093d54ce8`（`main`），在独立的干净 clone 上测量，`git status --short`
  为空；CSV 侧车记录为 `commit=a9e093d54ce8 branch=main`，无 `-dirty`。
- 子模块 `rpc/muduo`：`dac8809cd557`（`lczllx/dlmuduo`，URL 来自 `.gitmodules`）。
- 参与测量的源码（已随 `389f5a2` 提交）与二进制：

| 文件 | sha256 |
|---|---|
| `rpc/example/shm/run_shm_matrix.sh` | `3028ab42…` |
| `rpc/example/shm/shm_benchmark_matrix_client.cc` | `ab233c61…` |
| `rpc/example/shm/shm_benchmark_matrix_server.cc` | `96ba1bcd…` |
| `rpc/build-bench/bin/shm_benchmark_matrix_client` | `f6e7990e…` |
| `rpc/build-bench/bin/shm_benchmark_matrix_server` | `05ee3088…` |

本报告所在的提交只改 `docs/benchmark/`，不改 `rpc/`；因此在 `a9e093d54ce8` 或本提交上
按 4.3 重编译，得到的是同一代码版本。测量改动只影响统计与测量控制，不改 SHM 数据路径（见 2.2）。

2026-12-01 在后续提交 `e49ec76c71ac`（TCP 层集成测试与两处子模块 UAF 修复）上重跑了
核心矩阵：吞吐与延迟结论不变，唯一的数字变化是 proto 服务端 `srv_alloc/req` 由 14 变为 15。
验证范围、产物与逐格对照见 §9。

### 2.2 数据路径没有变

```bash
git diff --numstat 2a1fc1e a9e093d -- rpc/src rpc/muduo rpc/include rpc/CMakeLists.txt
# 输出为空：0 行改动
```

SHM 数据面（`rpc/src`）、dlmuduo 子模块、公共头文件与 CMake 配置在旧报告版本
`2a1fc1e` 与本次基线 `a9e093d` 之间没有改动（`2458f33` 的并发测试、`389f5a2` 的
测量改动、`a9e093d` 的文档都没有触碰这些路径）。编译参数也未变：Release、
`-O3 -DNDEBUG`、`-DLCZ_SHM_PROFILE=ON`、g++ 11.4.0（见侧车与侧车记录的构建目录）。

数据路径没变，意味着机制层面的结论（直写 body 不经过 memcpy、PAD 帧的来源、
回调视图的生命周期）不随版本变化；受影响的是数字：proto 的吞吐被旧日志压低，
服务端成本被预热膨胀。所以本报告更新数字与口径，不重写机制描述。

### 2.3 为什么仍然必须重跑

测量逻辑改了三处，都会改变可比性：

1. **dlmuduo 日志在旧数据里吃掉了 proto 的吞吐**（`3254856`）。旧矩阵 server 只把
   lcz logger 调到 ERROR，dlmuduo 的 root logger 仍是默认 DEBUG；proto 路径的
   `LoopThread` 每次 `Poll()` 都打一行不带换行的日志（单案例约 20 MB）。旧报告
   proto 4t 16B 的 114.7k QPS 是被日志格式化与写盘拖住的数字，本次为 225.8k。
   因此旧报告里 “flat 比 proto 快 2.60×（16B）” 不成立，本次是 1.53×。
2. **服务端统计的窗口**。旧版 server 在打印 “ready” 时取基线，而客户端随后还有
   2 s 预热；计数覆盖 12 s，却按 10 s 的 `ok` 相除，服务端 CPU/分配约 1.16–1.19 倍膨胀。
   本次每个发送线程在预热结束后发一个 `method="__measure_mark"` 的控制请求，
   server 收到第一个后把 CPU/分配/传输计数基线移到该时刻。侧车里
   `srv_heap_frames/ok`、`srv_alloc/ok` 等在可控项上落在 1.000/2.000/3.000/14.000
   这类整数上，说明预热确实被排除（若含预热会是 1.2 倍左右的非整数）。
   json 1MB 的 `srv_wr_frames/ok=1.0017` 来自每个案例 4 个 mark 响应分摊到约 2,400 个
   `ok`（4/2,400 ≈ 0.0017）。
3. **失败不再混为一类**。旧版把所有失败记为 `fail`；本次拆成 `send_fail`（发送返回
   false）与 `resp_timeout`（5 s 未收到响应）。此外延迟改为全量采样
   （`LCZ_MATRIX_LATENCY_SAMPLE=all`），不再每 8 个成功请求采 1 个。

旧数据已归档，不删除；但凡是数字与旧报告不同的地方，以本报告为准。
旧版脚本与二进制不在工作区保留，可用
`git show 2a1fc1e:rpc/example/shm/run_shm_matrix.sh` 取回；旧 CSV 见
`shm-matrix-2026-11-legacy@2a1fc1e.csv`（sha256 `a9e757fb…`）。

### 2.4 干净工作区的产出流程

本版数据不是“先改工作区、再就地测量”，而是：

1. 测量改动先提交（`389f5a2`），使被测源码有确定的 commit。
2. 独立 `git clone` 出干净目录（与 `origin/main` 同一提交），checkout `a9e093d54ce8`
   （`main`），`git status --short` 为空。
3. 初始化子模块 `rpc/muduo`（`dac8809cd557`；URL 由 `.gitmodules` 指向 `lczllx/dlmuduo`）。
4. 按 4.3 的完整命令重新配置、编译（显式固定 `/usr/bin/protoc`，原因见 3）。
5. 运行完整矩阵，CSV 与侧车由 `run_shm_matrix.sh` 直接生成。
6. 核对侧车 `commit=a9e093d54ce8 branch=main`、行数/列数/ERROR/哈希（见 4.4、5）。

因此别人 checkout `a9e093d54ce8` 或本报告所在提交，按 4.3 即可复现同一代码版本；
表中数字随机器与负载波动，但测量口径与产物结构一致。

## 3. 环境与构建

| 项 | 值 |
|---|---|
| 代码版本 | `a9e093d54ce8`（`main`，干净工作区） |
| 子模块 | `rpc/muduo @ dac8809cd557`（`lczllx/dlmuduo`） |
| 机器 | Intel Xeon Platinum 8336C @ 2.30GHz，4 vCPU |
| 内存 | 7.8 GiB |
| 系统 | Ubuntu 22.04，内核 5.15.0-100-generic |
| 编译器 | g++ 11.4.0 |
| protoc | `/usr/bin/protoc`（libprotoc 3.12.4，与系统库版本一致；不能落到 `/usr/local/bin/protoc` 27.x） |
| 构建 | `rpc/build-bench`：Release，`-O3 -DNDEBUG`，`LCZ_SHM_PROFILE=ON` |
| 矩阵参数 | 3 轮，预热 2 s，测量 10 s，server 4 worker，主环 8 MB |
| 延迟采样 | 全量（每线程容量上限默认 `1<<22`，本轮未触顶） |
| 绑核 | 无（`server_cpus=none client_cpus=none`） |

测量期间没有构建、编译或其它基准进程；除矩阵本身外没有持续负载。
矩阵以 `flock` 保证同一 CSV 只有一个实例在写。

## 4. 方法

### 4.1 矩阵

每个案例起一个独立 server 进程，预热 2 s 后测量 10 s。默认 4 个 server worker 线程，
客户端为每线程一个连接（`thread` 模式），QPS = 各线程成功数之和 / duration。

| 组 | 维度 | 案例/轮 |
|---|---|---:|
| 主矩阵 | 4 路径 × 4 payload × 3 线程数（1/4/8），8 MB 环 | 48 |
| 环尺寸扫描 | proto/flat × 64KB/1MB/8MB × 1/4 线程，1KB payload | 12 |
| 共享 client | json/flat × 16B × 4 线程，8 MB 环 | 2 |

共 62 案例/轮 × 3 轮 = 186。`flat-heap` 与 `flat` 使用同一个 server，
server 与 client 都加 `LCZ_SHM_DISABLE_DIRECT_WRITE=1`，两端都强制走堆 builder + 一次 ring 拷贝。
`shared` 模式是 4 个线程共享一个 client，只作为“通道写锁串行化”的语义参照，不是推荐用法。

### 4.2 计数口径

- **延迟**：全量记录每个成功请求的往返延迟，P50/P99/P999 在样本上计算；
  CSV 的百分位列是每轮各算一次后取中位数。不含失败请求。
- **堆分配**：client 与 server 都链接 `bench_alloc_counter`（替换全局
  `operator new/delete`），取测量窗口前后差值 / 成功数。计数是进程级的，
  包含该进程所有线程；每次案例起新进程，所以不跨案例累积。
- **服务端窗口**：`__measure_mark` 到达时移动基线（见 2.3）；4 个 mark 请求及其响应
  落在窗口内，量级 ≤4 次/案例，仅在大载荷、低 QPS 的组里可见（json 1MB 的 1.002）。
- **拷贝计数器**：`write_copy_frames` / `read_copy_frames` 只埋在本仓库旧的
  `write_request/read_*` 拷贝路径；`heap_flat_frames` 只埋 `flat_write_body`；
  `pad_frames` 只统计直写预留区的 PAD。直写路径的 builder 写 ring 与 protobuf 的
  `SerializeToArray` 不经过这些函数，因此显示 0 的含义是“未经过被埋点的 memcpy”，
  不是“没有写字节”。client 与 server 各自有独立的进程级计数器。
- **CPU**：`getrusage(RUSAGE_SELF)`，client/server 各取窗口差值；含各自进程内的所有线程，
  不是单 worker 口径。
- **失败**：`send_fail` = 发送返回 false；`resp_timeout` = 等待响应 5 s 超时。
  `notify_errors`（client 与 server）本轮全部为 0。
- **吞吐**：QPS 以 10 s 测量窗口计，不含 shutdown 收尾。

### 4.3 复现

```bash
git clone git@github.com:lczllx/lyqtRpc.git lyqtRpc-clean
cd lyqtRpc-clean
git checkout a9e093d54ce8
git submodule update --init rpc/muduo        # lczllx/dlmuduo @ dac8809cd557
cmake -S rpc -B rpc/build-bench -DCMAKE_BUILD_TYPE=Release \
  -DLCZ_SHM_PROFILE=ON -DLCZ_RPC_BUILD_TESTS=OFF \
  -DProtobuf_PROTOC_EXECUTABLE=/usr/bin/protoc
cmake --build rpc/build-bench -j4 \
  --target shm_benchmark_matrix_client shm_benchmark_matrix_server
cd rpc/example/shm
OUT=/tmp/shm_matrix.csv REPS=3 MATRIX_FULL=1 ./run_shm_matrix.sh
```

`-DProtobuf_PROTOC_EXECUTABLE=/usr/bin/protoc` 是必需的：若 PATH 里先找到
`/usr/local/bin/protoc`（27.x），生成的 `.pb.h` 与系统头文件/库（3.12.4）不匹配，
编译会因 `google/protobuf/runtime_version.h` 失败。
`MATRIX_FULL=1` 打开全量延迟采样并把轮数默认值提到 5；显式 `REPS=3` 优先。
快速冒烟：`MATRIX_QUICK=1 ./run_shm_matrix.sh`。脚本可覆盖
`REPS/WARMUP/DURATION/WORKERS/PAYLOADS/THREAD_COUNTS/RING_SIZES/MAIN_RING`；
绑核用 `PIN=1` 或 `SERVER_CPUS`/`CLIENT_CPUS`。同一 `OUT` 只允许一个实例，
第二个会因 `flock` 直接退出。

### 4.4 测试产物与校验

CSV 与 `CSV.meta.txt` 必须成对引用。侧车包含：起始/结束时间、commit 与 branch、
构建目录与 CMake 参数、编译器、CPU/内核、矩阵参数、采样口径，以及 CSV 的行数、
列数、ERROR 行数、字段数漂移行数和 sha256。侧车由脚本在运行目录生成，
其中 `csv=` 是原始运行路径；`csv_sha256` 对应当前提交的副本。复算方式：

```bash
sha256sum docs/benchmark/shm-matrix-2026-11.csv
# 33f882df7bba57e2f1555c0622e0c519dea31578528912c60ce6e92e19d0680c
head -n 1 docs/benchmark/shm-matrix-2026-11.csv | awk -F, '{print NF}'   # 44
grep -c ',ERROR$' docs/benchmark/shm-matrix-2026-11.csv                    # 0
```

## 5. 数据完整性

- CSV 187 行（含表头），186 个数据行，每行 44 字段，ERROR 行 0，字段数漂移行 0。
- `ok` 合计 182,053,869，`fail` 18（全部 `resp_timeout`，`send_fail` 为 0）；
  client/server `notify_errors` 均为 0。
- 58 个（路径, 模式, payload, 线程, 环）分组；54 组 3 轮，4 组 6 轮——
  proto/flat 的 1KB@8MB@1t/4t 在主矩阵与环扫描中各出现一次，聚合时按 6 个样本取中位数。
- 失败全部在 8 线程组：flat-heap 1MB 8 次、flat 1MB 2 次、json 16B 1 次、
  json 1KB 2 次、json 64KB 2 次、json 1MB 1 次、proto 64KB 1 次、proto 1MB 1 次。
- 侧车 `commit=a9e093d54ce8 branch=main`、`result=PASS ok=186 total=186`，
  `csv_sha256` 与本文引用的 CSV 一致。

## 6. 结果

### 6.1 主矩阵（8 MB 环，thread 模式）

QPS 为中位数 [最小–最大]；百分位为 4 线程每轮分位数取中位数；`alloc/req` 取 4 线程；
`fail` 为 1/4/8 线程合计（括号内 send_fail/resp_timeout）。

| path | payload | 1t QPS | 4t QPS | 8t QPS | 4t P50/P99/P999 (µs) | 8t P999 (µs) | alloc/req 4t | fail (sf/to) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| flat | 16 | 38,385 [36,541–42,114] | 346,095 [328,513–348,664] | 294,617 [239,413–307,681] | 9 / 28 / 53 | 499 | 0.00 | 0 (0/0) |
| flat | 1,024 | 38,258 [35,906–51,204] | 316,977 [257,002–336,271] | 211,948 [175,071–239,767] | 10 / 32 / 80 | 626 | 0.00 | 0 (0/0) |
| flat | 65,536 | 19,058 [18,150–21,456] | 107,199 [88,037–130,672] | 104,264 [96,903–116,048] | 32 / 91 / 288 | 1,108 | 0.00 | 0 (0/0) |
| flat | 1,048,576 | 2,503 [2,227–3,889] | 13,922 [13,582–14,665] | 13,714 [13,581–14,054] | 263 / 662 / 1,477 | 2,878 | 0.00 | 2 (0/2) |
| flat-heap | 16 | 40,219 [37,279–40,622] | 332,000 [320,324–356,447] | 220,266 [201,837–251,857] | 9 / 30 / 55 | 653 | 2.00 | 0 (0/0) |
| flat-heap | 1,024 | 36,504 [35,136–36,569] | 325,122 [301,198–326,154] | 214,836 [191,496–264,289] | 10 / 33 / 65 | 761 | 3.00 | 0 (0/0) |
| flat-heap | 65,536 | 15,582 [15,203–15,968] | 62,494 [59,511–63,993] | 51,839 [49,074–56,619] | 56 / 141 / 484 | 2,028 | 3.00 | 0 (0/0) |
| flat-heap | 1,048,576 | 1,307 [1,256–1,389] | 5,980 [5,851–6,278] | 6,069 [5,984–6,240] | 642 / 1,092 / 3,034 | 4,646 | 3.00 | 8 (0/8) |
| proto | 16 | 35,771 [34,814–37,564] | 225,824 [223,840–250,642] | 190,966 [182,619–267,463] | 14 / 40 / 92 | 785 | 10.00 | 0 (0/0) |
| proto | 1,024 | 34,555 [32,987–43,020] | 205,502 [180,469–244,492] | 187,938 [173,287–214,172] | 15 / 47 / 145 | 854 | 10.00 | 0 (0/0) |
| proto | 65,536 | 9,816 [8,813–10,846] | 32,984 [32,570–35,925] | 37,190 [36,187–41,624] | 102 / 293 / 1,197 | 3,133 | 10.00 | 1 (0/1) |
| proto | 1,048,576 | 408 [379–418] | 1,417 [1,363–1,504] | 1,352 [1,332–1,378] | 2,684 / 5,806 / 12,911 | 395,079 | 10.00 | 1 (0/1) |
| json | 16 | 17,255 [16,965–17,275] | 81,850 [68,141–85,206] | 83,246 [73,337–83,336] | 41 / 101 / 377 | 911 | 51.00 | 1 (0/1) |
| json | 1,024 | 13,875 [13,501–14,527] | 61,742 [57,032–66,204] | 63,624 [62,893–69,866] | 53 / 146 / 446 | 1,036 | 54.00 | 2 (0/2) |
| json | 65,536 | 876 [862–895] | 4,077 [3,961–4,149] | 4,092 [3,976–4,103] | 918 / 1,559 / 4,135 | 19,419 | 60.00 | 2 (0/2) |
| json | 1,048,576 | 57 [57–59] | 240 [239–242] | 234 [231–239] | 15,977 / 24,589 / 28,037 | 3,405,680 | 64.04 | 1 (0/1) |

读法：

- 小载荷（16B/1KB）四线程 QPS 主要由唤醒/系统调用决定，flat 与 flat-heap 的重复区间
  重叠（flat 1KB 的下界 257.0k 低于 heap 的 301.2k），不能据此判定哪条路径更快。
- 64KB/1MB 时内存带宽与序列化开始主导，直写相对堆回退的优势明确（6.2）。
- 8 线程在这台 4 vCPU 机器上是超订：flat/flat-heap 的 16B/1KB 吞吐明显低于 4t；
  proto 的 16B/1KB 也从 225.8k/205.5k 降到 191.0k/187.9k。json 的 8t 中位数略高，
  但重复区间与 4t 重叠（16B：4t 68.1–85.2k vs 8t 73.3–83.3k）。8t 的代价体现在尾延迟：
  json 1MB 的 8t P999 达 3.41 s，proto 1MB 为 395.1 ms。
- 18 次失败全部是 8 线程下的 5 s 响应超时，没有 send 失败；同一台机器上 4 线程组零失败。

### 6.2 flat 直写 vs 堆回退（4 线程）

| payload | flat QPS | heap QPS | 直写/回退 | flat alloc | heap alloc | flat PAD 帧/req | heap heap 帧/req |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 | 346,095 | 332,000 | 1.04× | 0.00 | 2.00 | 1.000 | 1.000 |
| 1,024 | 316,977 | 325,122 | 0.97× | 0.00 | 3.00 | 1.000 | 1.000 |
| 65,536 | 107,199 | 62,494 | 1.72× | 0.00 | 3.00 | 1.000 | 1.000 |
| 1,048,576 | 13,922 | 5,980 | 2.33× | 0.00 | 3.00 | 1.000 | 1.000 |

16B/1KB 的 0.97–1.04× 不应读成回退路径更快：两组 QPS 的重复区间重叠，
直写每请求省下 2–3 次堆分配和 1 次 body 拷贝，收益要到 64KB 以上才压过 PAD/预留的
固定开销。1MB 时直写每请求少一次 1 MB 级的堆分配与拷贝，差距扩大到 2.33×。

### 6.3 flat vs Proto vs JSON（4 线程）

| path | 16B | 1KB | 64KB | 1MB | alloc/req@1KB | 客户端 body 拷贝/req |
|---|---:|---:|---:|---:|---:|---|
| flat | 346,095 | 316,977 | 107,199 | 13,922 | 0.00 | 0（直写 + 就地读） |
| flat-heap | 332,000 | 325,122 | 62,494 | 5,980 | 3.00 | 1（heap builder 写 ring） |
| proto | 225,824 | 205,502 | 32,984 | 1,417 | 10.00 | 0（`SerializeToArray` 不计 memcpy） |
| json | 81,850 | 61,742 | 4,077 | 240 | 54.00 | 2（写请求 1 + 读响应 1） |

flat 相对 proto 的 1.53×/1.54×/3.25×/9.83×（16B→1MB）不是拷贝次数差异：
两者都把 body 直接写进/读出 ring，差距在 protobuf 的编解码 CPU 与每请求分配
（client 10 次、server 14 次；`e49ec76` 上 server 为 15，见 §9）。
JSON 的 2 次拷贝只是客户端进程内计数；服务端的计数见 6.4，同样是每往返 2 次。

### 6.4 服务端成本（4 线程，进程级，每成功请求）

服务端统计从 `__measure_mark` 起算，不含 2 s 预热。CPU 为 server 进程所有线程
（4 worker + 主线程）的窗口增量 / `ok`。

| path | payload | srv user µs/req | srv sys µs/req | srv alloc/req |
|---|---:|---:|---:|---:|
| flat | 16 | 1.04 | 2.63 | 0.00 |
| flat | 1,024 | 1.21 | 2.66 | 0.00 |
| flat | 65,536 | 8.43 | 4.89 | 0.00 |
| flat | 1,048,576 | 136.56 | 8.53 | 0.00 |
| flat-heap | 16 | 1.08 | 2.69 | 2.00 |
| flat-heap | 1,024 | 1.38 | 2.55 | 3.00 |
| flat-heap | 65,536 | 14.82 | 5.97 | 3.00 |
| flat-heap | 1,048,576 | 339.17 | 9.86 | 3.00 |
| proto | 16 | 2.55 | 2.79 | 14.00 |
| proto | 1,024 | 2.69 | 2.93 | 14.00 |
| proto | 65,536 | 29.51 | 46.19 | 14.15 |
| proto | 1,048,576 | 542.09 | 1,511.01 | 14.12 |
| json | 16 | 16.68 | 3.67 | 50.00 |
| json | 1,024 | 22.50 | 3.99 | 53.00 |
| json | 65,536 | 389.25 | 104.69 | 59.00 |
| json | 1,048,576 | 6,386.68 | 1,837.88 | 63.04 |

传输/拷贝账本（同为 4 线程中位数；`wr/rd 帧` 是旧拷贝路径的埋点，直写与 protobuf
不经过它；`heap 帧/B` 是 `flat_write_body` 的实际拷贝）：

| path | payload | 客户端 alloc | 客户端 wr/rd 帧 | 客户端 heap 帧 | 客户端 PAD 帧/B | 服务端 alloc | 服务端 heap 帧/B | 服务端 wr/rd 帧 | 服务端 rd 字节 | 服务端 PAD 帧 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| flat | 16 | 0.00 | 0.00/0.00 | 0.00 | 1.00/56 | 0.00 | 0.00/0 | 0.00/0.00 | 0 | 1.00 |
| flat | 1,024 | 0.00 | 0.00/0.00 | 0.00 | 1.00/56 | 0.00 | 0.00/0 | 0.00/0.00 | 0 | 1.00 |
| flat | 65,536 | 0.00 | 0.00/0.00 | 0.00 | 1.00/56 | 0.00 | 0.00/0 | 0.00/0.00 | 0 | 1.00 |
| flat | 1,048,576 | 0.00 | 0.00/0.00 | 0.00 | 1.00/56 | 0.00 | 0.00/0 | 0.00/0.00 | 0 | 1.00 |
| flat-heap | 16 | 2.00 | 0.00/0.00 | 1.00 | 0.00/0 | 2.00 | 1.00/60 | 0.00/0.00 | 0 | 0.00 |
| flat-heap | 1,024 | 3.00 | 0.00/0.00 | 1.00 | 0.00/0 | 3.00 | 1.00/1068 | 0.00/0.00 | 0 | 0.00 |
| flat-heap | 65,536 | 3.00 | 0.00/0.00 | 1.00 | 0.00/0 | 3.00 | 1.00/65580 | 0.00/0.00 | 0 | 0.00 |
| flat-heap | 1,048,576 | 3.00 | 0.00/0.00 | 1.00 | 0.00/0 | 3.00 | 1.00/1048620 | 0.00/0.00 | 0 | 0.00 |
| proto | 16 | 10.00 | 0.00/0.00 | 0.00 | 0.00/0 | 14.00 | 0.00/0 | 0.00/0.00 | 0 | 0.00 |
| proto | 1,024 | 10.00 | 0.00/0.00 | 0.00 | 0.00/0 | 14.00 | 0.00/0 | 0.00/0.00 | 0 | 0.00 |
| proto | 65,536 | 10.00 | 0.00/0.00 | 0.00 | 0.00/0 | 14.15 | 0.00/0 | 0.00/0.00 | 0 | 0.00 |
| proto | 1,048,576 | 10.00 | 0.00/0.00 | 0.00 | 0.00/0 | 14.12 | 0.00/0 | 0.00/0.00 | 0 | 0.00 |
| json | 16 | 51.00 | 1.00/1.00 | 0.00 | 0.00/0 | 50.00 | 0.00/0 | 1.00/1.00 | 95 | 0.00 |
| json | 1,024 | 54.00 | 1.00/1.00 | 0.00 | 0.00/0 | 53.00 | 0.00/0 | 1.00/1.00 | 1103 | 0.00 |
| json | 65,536 | 60.00 | 1.00/1.00 | 0.00 | 0.00/0 | 59.00 | 0.00/0 | 1.00/1.00 | 65617 | 0.00 |
| json | 1,048,576 | 64.04 | 1.00/1.00 | 0.00 | 0.00/0 | 63.04 | 0.00/0 | 1.00/1.00 | 1048655 | 0.00 |

注：本表是 `a9e093d` 的实测值。在 `e49ec76` 上复核时 proto 服务端的 `srv alloc/req`
变为 15.00 / 15.59 / 15.51（16B / 64KB / 1MB），其余路径与各列不变；原因与 A/B 复测见 §9。

读法：

- **flat 直写在服务端也是 0 分配**，且没有经过被埋点的拷贝路径；两端的唯一固定条是
  1 个 56 B PAD 帧。`flat-heap` 的服务端有 1 次 heap builder 拷贝，字节数约为
  payload + 44 B（FlatBuffers 结构与对齐开销）；客户端的 heap 帧字节数比服务端多 44 B，
  因为请求体还带 method 等字段。
- **JSON 的拷贝在两端对称**：每端 1 次写帧拷贝 + 1 次读帧拷贝，服务端读帧字节数
  约为 payload + 79 B（64KB 为 +81 B）。两端的分配次数也接近（client 51–64、server 50–63）。
- **proto 的 0 拷贝计数只说明没有走旧拷贝函数**，服务端仍有 14 次/请求的解析分配。
- **1MB 时 proto/json 的服务端 sys 时间异常高**（1.51 ms、1.84 ms/请求）。这只是观测：
  可能与每请求大块内存的分配/释放触发 mmap/munmap 有关，本轮没有对内核路径做归因，
  不能当成结论。flat 与 flat-heap 在同样载荷下 sys 只有 8.5/9.9 µs。

### 6.5 环尺寸扫描（1KB，4 线程，中位数）

| path | ring | QPS | tail_skips/req | PAD 帧/req | PAD 字节/req | fallbacks/req |
|---|---:|---:|---:|---:|---:|---:|
| flat | 64KB | 339,253 [243,438–339,856] | 0.0182 | 1.000 | 56.0 | 0.0000 |
| flat | 1MB | 275,759 [268,356–300,324] | 0.0011 | 1.000 | 56.0 | 0.0000 |
| flat | 8MB | 316,977 [257,002–336,271] | 0.0001 | 1.000 | 56.0 | 0.0000 |
| proto | 64KB | 220,108 [183,443–240,704] | 0.0161 | 0.000 | 0.0 | 0.0000 |
| proto | 1MB | 214,456 [213,616–229,808] | 0.0010 | 0.000 | 0.0 | 0.0000 |
| proto | 8MB | 205,502 [180,469–244,492] | 0.0001 | 0.000 | 0.0 | 0.0000 |

- 环从 64KB 缩到 8MB，flat 与 proto 的 QPS 都没有单调趋势，三档的重复区间大部分重叠，
  说明 1KB 场景不是环容量瓶颈。
- 环越小，环尾跳过越多（64KB 时 flat 1.82%/req、proto 1.61%/req），但没有影响吞吐。
- flat 直写每请求固定 1 个 56 B PAD 帧（请求方向；服务端响应方向同样 1 个，见 6.4），
  1KB 时约占 5.5% 的环字节。`fallbacks` 在所有扫描组都是 0。

### 6.6 共享 client vs 每线程 client（16B，4 线程）

| path | mode | QPS | P50/P99/P999 (µs) | alloc/req |
|---|---|---:|---:|---:|
| json | thread | 81,850 [68,141–85,206] | 41 / 101 / 377 | 51.00 |
| json | shared | 42,071 [41,427–42,755] | 86 / 245 / 878 | 52.00 |
| flat | thread | 346,095 [328,513–348,664] | 9 / 28 / 53 | 0.00 |
| flat | shared | 102,298 [93,342–103,460] | 33 / 99 / 386 | 0.00 |

共享一个 client 时，通道写锁把并发写串行化：flat 降到 0.30×、P50 从 9 µs 升到 33 µs；
JSON 降到 0.51×。这是语义参照，默认应使用每线程一个 client。

### 6.7 客户端 CPU（4 线程，中位数，µs/请求）

只含客户端进程；server 的 CPU 见 6.4。

| path | 16B user/sys | 1KB user/sys | 64KB user/sys | 1MB user/sys |
|---|---:|---:|---:|---:|
| flat | 2.0 / 5.1 | 2.2 / 5.2 | 11.3 / 7.1 | 110.0 / 10.5 |
| flat-heap | 2.2 / 5.4 | 2.3 / 5.2 | 17.9 / 18.7 | 299.4 / 12.2 |
| proto | 3.6 / 7.1 | 3.8 / 7.4 | 22.4 / 9.7 | 577.5 / 25.5 |
| json | 19.4 / 6.2 | 24.8 / 6.8 | 394.7 / 63.3 | 6,465.3 / 1,654.9 |

小载荷下 sys 大于 user（事件通知、等待/唤醒），所以提升小消息 QPS 的着力点在唤醒路径；
大载荷下 user 占主导（proto/JSON 的序列化与解析）。JSON 1MB 每请求 6.5 ms user + 1.65 ms sys
是它吞吐只有 240 QPS 的直接原因。结合 6.4，1MB 时服务端与客户端的 CPU 处于同一量级
（flat 137 vs 110 µs user；json 6.39 vs 6.47 ms user），成本不是只压在客户端。

### 6.8 1MB 载荷带宽（4 线程）

| path | 单向 GB/s | 双向合计 GB/s | P50 (µs) |
|---|---:|---:|---:|
| flat | 14.60 | 29.20 | 263 |
| flat-heap | 6.27 | 12.54 | 642 |
| proto | 1.49 | 2.97 | 2,684 |
| json | 0.25 | 0.50 | 15,977 |

单向 = 中位 QPS × payload；双向合计 = QPS × 2 × payload（请求与响应各一份）。
这是应用层 payload 口径，不含帧头、PAD 与拷贝，不等于内存带宽上限。

## 7. 结论与“零拷贝”边界

1. **FlatBuffers 直写的 body 数据面在两端都是零拷贝、零分配**：客户端与服务端每请求
   0 次堆分配，0 次被埋点的拷贝；builder 直接写进 ring 预留区，响应通过租约视图就地读。
   64KB/1MB 相对堆回退 1.72×/2.33×。
2. **“零拷贝”的边界是 body 数据面**：每请求两端各 1 个 56 B PAD 帧、帧头写、
   eventfd 通知与回调调用仍在；回调视图只在回调期间有效，不能保存或跨线程使用。
3. **Proto 也不 memcpy body**（直写 + 就地解析），但每请求 client 10 次、server 14 次分配
   （`e49ec76` 上 server 为 15，见 §9）和编解码 CPU 使它比 flat 慢 1.53–9.83×。
   把“无 memcpy”当成“与 flat 等价”是错的。
4. **JSON 路径有真实拷贝与高分配**：每往返两端各 2 次拷贝、各 50–64 次分配，
   适合兼容性场景，不适合作为 SHM 性能代表。
5. **资源成本要两端一起看**：1MB 时服务端 CPU 与客户端同量级；proto/json 的服务端
   sys 时间还显著高于用户态（原因未归因，见 6.4）。只报客户端成本会低估 1MB 场景。
6. **容量结论取 4 线程**：4 vCPU 上 8 线程是超订，吞吐没有提升、尾延迟放大、
   失败全部出现在这一组，不能当作扩展性曲线。

## 8. 局限

- 服务端 CPU 与分配是**进程级**的：包含 4 个 worker、主线程与事件循环，不是单线程口径；
  无法从本数据拆分每个 worker 的份额。
- 拷贝计数器只覆盖被埋点的旧拷贝路径与 `flat_write_body`。直写路径的写 ring、
  protobuf 的 `SerializeToArray`/`ParseFromArray` 不计数；0 不等于“没有字节流动”。
- 服务端统计窗口由第一个 `__measure_mark` 决定，4 个 mark 请求及其响应落在窗口内
  （≤4 次/案例）；在 json 1MB 这类低 QPS 组里表现为 0.2% 的帧数偏差。
- 未绑核，机器是共享 VM；每轮 10 s、共 3 轮，表中给中位数与重复区间，不取单次值。
- 延迟为全量采样的分位数（每轮每线程容量上限 `1<<22`，本轮未触顶）；
  百分位列是每轮分位数取中位数，不是把 3 轮样本合并后重算。
- 8 线程失败只区分了发送失败与 5 s 超时，没有记录失败请求各自的等待时长；
  本轮 18 次全部是超时。
- 1MB proto/json 的服务端 sys 时间异常高，只记录观测值，未做内核归因。
- 本矩阵只比较本仓库四条路径，不含与 brpc 等其它 RPC 实现的横向对比。

## 9. 当前 HEAD 验证（2026-12-01）

### 9.1 为什么重跑

§2–§8 的数据对应 `a9e093d54ce8`。此后 `main` 上的提交改动了被测程序：`7a6b475`
（`rpc/src/general/net.hpp`，`MuduoClient` 连接状态的线程安全修复，外加 7 个 TCP
集成测试）与 `e49ec76`（把 `rpc/muduo` 指到两个 UAF 修复：`2711745e` 在
`Channel::HandleEvent` 先快照回调再派发，`67e91526` 让排队中的 `SendInLoop` 任务
持有 `shared_from_this()`）。

这些改动不触碰 SHM 数据面源码，但 `ShmServerProto` 的 worker 事件循环用 dlmuduo
`Channel` 包装客户端 `req_fd`（`rpc/src/server/shm_server_proto.hpp:155`），因此不能
只凭 diff 断言无影响。本轮在 `e49ec76c71ac` 上重跑核心矩阵，确认旧矩阵是否仍可
代表 SHM 数据路径。

### 9.2 代码与构建

| 项 | 值 |
|---|---|
| HEAD | `e49ec76c71ac`（`main`，已跟踪文件无改动） |
| 子模块 | `rpc/muduo @ 67e9152601f0`（`lczllx/dlmuduo`） |
| 构建 | `rpc/build-bench`：Release，`-O3 -DNDEBUG`，`LCZ_SHM_PROFILE=ON` |
| 工具链 | g++ 11.4.0，`/usr/bin/protoc` 3.12.4 |
| 机器 | 同 §3（4 vCPU Xeon 8336C，内核 5.15.0-100） |
| 矩阵参数 | 3 轮，预热 2 s，测量 10 s，server 4 worker，8 MB 主环，无绑核，全量延迟采样 |
| 二进制 sha256 | client `c5c8eff3…`，server `84b72a6b…` |

相对基线，被测量的 SHM 相关源码与子模块的改动范围：

```bash
git diff --stat a9e093d e49ec76 -- rpc/src rpc/include rpc/example/shm rpc/CMakeLists.txt
#  rpc/src/general/net.hpp | 107 +++++++++++++++++++++++++++++++++++++++++++-----
#  1 file changed, 96 insertions(+), 11 deletions(-)
git diff a9e093d e49ec76 -- rpc/muduo
#  -Subproject commit dac8809cd557
#  +Subproject commit 67e9152601f0
```

子模块 `dac8809c..67e9152` 只改 `src/Channel.cc` 与 `src/Connection.cc` 两个文件
（+27/−16），没有碰 SHM 相关代码。

### 9.3 产物与范围

- CSV：`shm-matrix-2026-12-01-core@e49ec76.csv`，55 行（表头 + 54 数据行），44 列，
  ERROR 行 0，字段数漂移行 0，sha256 `fb3f0d841d989f09cba9db0e532b10faec1b8c171bcaca306a092885d7a19e25`。
- 侧车 `shm-matrix-2026-12-01-core@e49ec76.csv.meta.txt`：`commit=e49ec76c71ac
  branch=main`、`result=PASS ok=54 total=54`，起止 `2026-12-01T01:54:47Z`–`02:06:31Z`。
- 范围：proto / flat / flat-heap × 16B / 64KB / 1MB × 1/4 线程，8 MB 环，3 轮，共 54 案例。
  未跑 json，未跑环尺寸扫描与 shared 组。
- 实现方式：把 `run_shm_matrix.sh` 复制为同目录的临时脚本，只做两处修改——主矩阵
  路径表改为 `proto flat flat-heap`、删去第 2/3 组循环；CSV 契约、`__measure_mark`
  口径与侧车生成逻辑均未改。复现：

```bash
cd rpc/example/shm
cp run_shm_matrix.sh .run_core_matrix.sh    # 按上述两处修改后再运行
OUT=/tmp/shm_core.csv REPS=3 WARMUP=2 DURATION=10 WORKERS=4 \
  PAYLOADS="16 65536 1048576" THREAD_COUNTS="1 4" MAIN_RING=8388608 \
  LCZ_MATRIX_LATENCY_SAMPLE=all ./.run_core_matrix.sh
```

### 9.4 结果

QPS 为 3 轮中位数；P50/P99 为 4 线程每轮分位数取中位数。

| path | payload | 1t QPS 旧 → 新 | 4t QPS 旧 → 新 | 4t P50/P99 旧 → 新 (µs) |
|---|---:|---:|---:|---:|
| flat | 16 | 38,385 → 39,327 | 346,095 → 356,478 | 9/28 → 9/19 |
| flat | 65,536 | 19,058 → 19,913 | 107,199 → 123,253 | 32/91 → 28/76 |
| flat | 1,048,576 | 2,503 → 3,490 | 13,922 → 13,846 | 263/662 → 271/653 |
| flat-heap | 16 | 40,219 → 37,566 | 332,000 → 330,228 | 9/30 → 9/30 |
| flat-heap | 65,536 | 15,582 → 15,865 | 62,494 → 66,150 | 56/141 → 53/134 |
| flat-heap | 1,048,576 | 1,307 → 1,276 | 5,980 → 5,933 | 642/1,092 → 660/1,226 |
| proto | 16 | 35,771 → 37,072 | 225,824 → 253,829 | 14/40 → 14/34 |
| proto | 65,536 | 9,816 → 10,074 | 32,984 → 31,437 | 102/293 → 117/279 |
| proto | 1,048,576 | 408 → 406 | 1,417 → 1,455 | 2,684/5,806 → 2,681/4,186 |

与旧矩阵逐格对齐（只看 `mode=thread` 的 3 个旧样本的 min–max）：18 格中 14 格的新
中位数落在旧区间内；4 格越界，但只越过边缘 1.3–3.5%，方向两上两下——`flat 16B 4t`
+2.2%、`flat-heap 64KB 4t` +3.4%、`proto 16B 4t` +1.3%、`proto 64KB 4t` −3.5%。
旧矩阵自身轮间跨度就有 10–40%（如 `flat 64KB 4t` 为 88,037–130,672），这些偏差在
重复噪声内。

比值：

| 4t 比值 | 旧 | 新 |
|---|---:|---:|
| flat / flat-heap @16B | 1.04× | 1.08× |
| flat / flat-heap @64KB | 1.72× | 1.86× |
| flat / flat-heap @1MB | 2.33× | 2.33× |
| flat / proto @16B | 1.53× | 1.40× |
| flat / proto @64KB | 3.25× | 3.92× |
| flat / proto @1MB | 9.83× | 9.52× |

小载荷的倍数对轮间波动敏感（分子分母各自有 ±10–15% 的重复区间），1MB 的两行
变化在 5% 以内，支撑 §6.2/§6.3 的结论不变。

### 9.5 结论

- **吞吐、延迟与拷贝/分配结构仍由旧矩阵代表**。除下面一条外，两端 `alloc/req`
  （flat 0、flat-heap 2/3、proto client 10）、PAD 帧（flat 每请求 1 个 56 B，双向）、
  heap 帧（flat-heap 每请求 1 次）都与旧矩阵一致。
- **唯一真实差异：proto 服务端 `srv_alloc/req` 由 14 变为 15**（16B 15.0003，
  64KB 15.59，1MB 15.51）。`ShmServerProto` 用 dlmuduo `Channel` 包装 `req_fd`，其读
  回调按值捕获 `[this, entry, req_fd]`（`shared_ptr` 16 B + 指针 8 B + fd 4 B，超出
  libstdc++ `std::function` 的 16 B 小对象缓冲）；`Channel::HandleEvent` 为修 UAF 在
  入口把五个回调拷贝到栈上，每次事件因此多一次堆分配。flat/flat-heap 的服务端是
  各自手写的 epoll 循环，不经过 `Channel`，分配数不变。A/B 证据：在同一台机器上用
  §2.1 记录的旧二进制（server sha256 `05ee3088…`）复测 proto 16B 4t，得到
  `srv_alloc/ok = 14.0003`（33,367,106 / 2,383,320），新二进制为 15.0003，差异来自
  该修复而非环境漂移；吞吐与延迟没有可见代价（9.4）。这是 UAF 修复的固定成本，
  若要去掉，可让回调持 `shared_ptr`、快照时只拷贝指针，属于另一项改动。
- 因此：**旧矩阵仍可代表 SHM 数据路径**；需要改读的数字只有 §6.4 与 §7 中 proto
  服务端的分配数（14 → 15），其它数字与结论不更新。
