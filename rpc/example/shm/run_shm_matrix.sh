#!/usr/bin/env bash
# ==================================================================
# run_shm_matrix.sh — P2 SHM 性能矩阵
#
# 需要先配置并构建 build-bench：
#   cmake -S rpc -B rpc/build-bench -DLCZ_SHM_PROFILE=ON -DLCZ_RPC_BUILD_TESTS=OFF
#   cmake --build rpc/build-bench -j"$(nproc)" --target shm_benchmark_matrix_client shm_benchmark_matrix_server
#
# 快速冒烟：
#   MATRIX_QUICK=1 ./run_shm_matrix.sh
#
# 可覆盖的环境变量：
#   BIN_DIR     产物目录（默认 rpc/build-bench/bin）
#   OUT         CSV 输出路径（默认 /tmp/lcz_shm_matrix.csv）
#   REPS        重复次数（默认 3）
#   WARMUP      预热秒数（默认 2）
#   DURATION    测量秒数（默认 10）
#   WORKERS     服务端 worker 线程数（默认 4）
#   PAYLOADS / THREAD_COUNTS / RING_SIZES
#
# 绑核（可选）：
#   PIN=1       自动划分：前 WORKERS 个核给服务端，其余给客户端
#   SERVER_CPUS / CLIENT_CPUS  显式 CPU 列表（taskset -c 格式，如 0,1），
#               设置后覆盖 PIN 的自动划分；不设置则不绑核
#
# 延迟采样（传给客户端）：
#   LCZ_MATRIX_LATENCY_SAMPLE=all|1|N  全量 / 每 N 个成功请求记录 1 个（默认 8）
#   LCZ_MATRIX_LATENCY_CAP   每线程采样向量容量（默认 1M，全量模式 4M）
#
# 预设：
#   MATRIX_QUICK=1  1 轮、3 s、16B/1KB、1/4 线程（冒烟）
#   MATRIX_FULL=1   5 轮 + 全量延迟采样；显式设置的 REPS / 采样率优先
#
# 退出码：全部案例成功为 0；任一案例写 ERROR 行、或输出行格式不符为 1。
#
# 服务端统计（srv_* 列）：客户端预热结束、进入测量窗口前会发一个
# method="__measure_mark" 请求，服务端收到后把 CPU/分配/传输计数器的基线移到
# 该时刻；srv_* 全是相对这条基线的增量，即测量窗口内的服务端开销。
# 客户端连接前没有流量，mark 之前的预热流量不计入。
#
# 同目录同时写 $OUT.meta.txt：commit/分支、CMake 构建参数、编译器与机器信息、
# 矩阵参数，以及跑完后的 CSV 行数/列数/ERROR 行/字段漂移行/sha256。
# 报告引用数据时连同它一起引用。
# ==================================================================
set -u
set -o pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
BIN_DIR=${BIN_DIR:-$SCRIPT_DIR/../../build-bench/bin}
CLIENT=$BIN_DIR/shm_benchmark_matrix_client
SERVER=$BIN_DIR/shm_benchmark_matrix_server

if [ ! -x "$CLIENT" ] || [ ! -x "$SERVER" ]; then
  echo "缺少矩阵程序：$CLIENT / $SERVER" >&2
  echo "先按脚本头部注释配置并构建 build-bench。" >&2
  exit 1
fi

OUT=${OUT:-/tmp/lcz_shm_matrix.csv}
# REPS 的默认值放在预设块之后：预设里的 ${REPS:-5} 只有在这之前未赋值才生效。
REPS=${REPS:-}
WARMUP=${WARMUP:-2}
DURATION=${DURATION:-10}
WORKERS=${WORKERS:-4}
PAYLOADS=${PAYLOADS:-"16 1024 65536 1048576"}
THREAD_COUNTS=${THREAD_COUNTS:-"1 4 8"}
RING_SIZES=${RING_SIZES:-"65536 1048576 8388608"}
MAIN_RING=${MAIN_RING:-8388608}

if [ "${MATRIX_FULL:-0}" = "1" ]; then
  REPS=${REPS:-5}
  export LCZ_MATRIX_LATENCY_SAMPLE=${LCZ_MATRIX_LATENCY_SAMPLE:-all}
fi

if [ "${MATRIX_QUICK:-0}" = "1" ]; then
  REPS=1
  WARMUP=1
  DURATION=3
  PAYLOADS="16 1024"
  THREAD_COUNTS="1 4"
  RING_SIZES="1048576 8388608"
fi

REPS=${REPS:-3}

# 绑核：显式 CPU 列表优先；PIN=1 按 worker 数自动切分。
SERVER_CPUS=${SERVER_CPUS:-}
CLIENT_CPUS=${CLIENT_CPUS:-}
if [ "${PIN:-0}" = "1" ] && [ -z "$SERVER_CPUS" ] && [ -z "$CLIENT_CPUS" ]; then
  NCPU=$(nproc)
  if [ "$NCPU" -gt "$WORKERS" ]; then
    SERVER_CPUS=$(seq -s, 0 $((WORKERS - 1)))
    CLIENT_CPUS=$(seq -s, "$WORKERS" $((NCPU - 1)))
  else
    echo "[matrix] WARN: nproc=$NCPU <= workers=$WORKERS，PIN=1 不生效" >&2
  fi
fi
if [ -n "$SERVER_CPUS" ] || [ -n "$CLIENT_CPUS" ]; then
  if ! command -v taskset >/dev/null 2>&1; then
    echo "[matrix] 需要 taskset 做 CPU 绑核" >&2
    exit 1
  fi
fi

RUN_DIR=$(mktemp -d /tmp/lcz_shm_matrix_run.XXXXXX)
SERVER_PID=""
CASES_OK=0
CASES_FAILED=0

# 与 CSV 同目录保存的运行元数据：代码版本、构建参数、矩阵参数，以及结束时
# 的 CSV 校验（行数/列数/ERROR 行/字段数漂移/sha256）。报告引用数据时必须
# 连同这份元数据一起引用，才能说清数字对应哪版代码、什么口径。
META=${META:-$OUT.meta.txt}

# 同一 OUT 只允许一个实例写入。否则后启动的实例用 `>` 清空 CSV 之后，
# 先启动的实例仍会继续追加（它按自己的节奏逐案例运行），两份数据混在一起，
# 且后者的 meta 校验会在错误的时刻给前者写结论。
LOCK_FILE=${LOCK_FILE:-$OUT.lock}
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[matrix] 已有实例在写 $OUT（锁 $LOCK_FILE 被占用），拒绝并发运行" >&2
  rm -rf "$RUN_DIR"
  exit 1
fi

build_info() {
  local key=$1 build_dir cache
  build_dir=$(cd "$BIN_DIR/.." 2>/dev/null && pwd) || { echo "unknown"; return; }
  cache=$build_dir/CMakeCache.txt
  [ -f "$cache" ] || { echo "unknown"; return; }
  sed -n "s/^${key}:[^=]*=//p" "$cache" | head -n 1
}

compiler_info() {
  local cxx
  cxx=$(build_info CMAKE_CXX_COMPILER)
  if [ "$cxx" = "unknown" ] || [ -z "$cxx" ]; then
    cxx=g++
  fi
  "$cxx" --version 2>/dev/null | head -n 1 || echo "unknown"
}

write_meta_start() {
  local commit
  commit=$(git -C "$SCRIPT_DIR" rev-parse --short=12 HEAD 2>/dev/null || echo unknown)
  if [ "$commit" != "unknown" ] &&
     [ -n "$(git -C "$SCRIPT_DIR" status --porcelain --untracked-files=no 2>/dev/null | head -n 1)" ]; then
    commit="${commit}-dirty"
  fi
  {
    echo "# run_shm_matrix.sh metadata"
    echo "start_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "commit=$commit branch=$(git -C "$SCRIPT_DIR" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
    echo "build_dir=$(cd "$BIN_DIR/.." 2>/dev/null && pwd || echo unknown)"
    echo "cmake_build_type=$(build_info CMAKE_BUILD_TYPE)"
    echo "cmake_cxx_flags=$(build_info CMAKE_CXX_FLAGS)"
    echo "cmake_cxx_flags_release=$(build_info CMAKE_CXX_FLAGS_RELEASE)"
    echo "lcz_shm_profile=$(build_info LCZ_SHM_PROFILE)"
    echo "compiler=$(compiler_info)"
    echo "cpu=$(awk -F: '/model name/{sub(/^ /,"",$2); print $2; exit}' /proc/cpuinfo 2>/dev/null || echo unknown)"
    echo "logical_cpus=$(nproc) kernel=$(uname -r)"
    echo "reps=$REPS warmup=${WARMUP}s duration=${DURATION}s workers=$WORKERS"
    echo "payloads=$PAYLOADS thread_counts=$THREAD_COUNTS ring_sizes=$RING_SIZES main_ring=$MAIN_RING"
    echo "server_cpus=${SERVER_CPUS:-none} client_cpus=${CLIENT_CPUS:-none}"
    echo "latency_sample=${LCZ_MATRIX_LATENCY_SAMPLE:-8} latency_cap=${LCZ_MATRIX_LATENCY_CAP:-default}"
  } > "$META"
}

finalize_meta() {
  local result=$1 cols lines error_rows data_rows bad_cols sha
  cols=$(head -n 1 "$OUT" | awk -F, '{print NF}')
  lines=$(wc -l < "$OUT" | tr -d ' ')
  error_rows=$(grep -c ',ERROR$' "$OUT" 2>/dev/null || true)
  error_rows=${error_rows:-0}
  # ERROR 行只有前 8 列，是失败占位行，不参与列数一致性检查
  bad_cols=$(awk -F, -v want="$cols" '$NF != "ERROR" && NF != want' "$OUT" | wc -l | tr -d ' ')
  data_rows=$((lines - 1 - error_rows))
  sha=$(sha256sum "$OUT" | awk '{print $1}')
  {
    echo "end_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "csv=$OUT"
    echo "csv_lines=$lines csv_data_rows=$data_rows csv_error_rows=$error_rows"
    echo "csv_columns=$cols csv_bad_column_rows=$bad_cols csv_sha256=$sha"
    echo "result=$result ok=$CASES_OK total=$((CASES_OK + CASES_FAILED))"
  } >> "$META"
}

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
  fi
  rm -rf "$RUN_DIR"
}
on_signal() {
  # 收到 TERM/INT 后必须退出：只 trap 不 exit 会让脚本带着已删除的
  # RUN_DIR 继续跑，把余下案例全部写成 “server 未就绪” 的假 ERROR。
  cleanup
  exit 130
}
trap cleanup EXIT
trap on_signal INT TERM

# 上次异常退出可能留下共享内存段（正常 SIGTERM 会自己清理）
rm -f /dev/shm/lcz_shm_matrix_* 2>/dev/null

if ! echo "path,mode,payload,threads,ring,workers,rep,wall_ms,ok,fail,send_fail,resp_timeout,qps,p50_us,p99_us,p999_us,alloc_per_req,wr_frames,wr_bytes,rd_frames,rd_bytes,pad_frames,pad_bytes,tail_skips,heap_frames,heap_bytes,fallbacks,notify_errors,user_ms,sys_ms,srv_user_ms,srv_sys_ms,srv_alloc,srv_wr_frames,srv_wr_bytes,srv_rd_frames,srv_rd_bytes,srv_pad_frames,srv_pad_bytes,srv_tail_skips,srv_heap_frames,srv_heap_bytes,srv_fallbacks,srv_notify_errors" > "$OUT"; then
  echo "[matrix] 无法写入 CSV: $OUT" >&2
  exit 1
fi

notify_of() {
  case "$1" in
    json) echo "lcz_shm_matrix_json_notify" ;;
    proto) echo "lcz_shm_matrix_proto_notify" ;;
    flat | flat-heap) echo "lcz_shm_matrix_flat_notify" ;;
  esac
}

server_path_of() {
  case "$1" in
    flat-heap) echo "flat" ;;
    *) echo "$1" ;;
  esac
}

# 写一行 ERROR 并给出原因；返回 1 供调用方计数
record_error() {
  local path=$1 mode=$2 payload=$3 threads=$4 ring=$5 rep=$6 reason=$7
  echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,ERROR" >> "$OUT"
  echo "[matrix] ERROR path=$path mode=$mode payload=$payload threads=$threads ring=$ring: $reason" >&2
  return 1
}

# 从服务端的 stats 行按固定顺序取 14 个值；缺失字段交给调用方校验
server_stats_of() {
  awk '{
    for (i = 1; i <= NF; i++) { split($i, kv, "="); v[kv[1]] = kv[2] }
    print v["user_ms"], v["sys_ms"], v["alloc"], v["wr_frames"], v["wr_bytes"],
          v["rd_frames"], v["rd_bytes"], v["pad_frames"], v["pad_bytes"],
          v["tail_skips"], v["heap_frames"], v["heap_bytes"], v["fallbacks"],
          v["notify_errors"]
  }' <<< "$1"
}

# run_case <path> <mode> <payload> <threads> <ring> <rep>
run_case() {
  local path=$1 mode=$2 payload=$3 threads=$4 ring=$5 rep=$6
  local srv_path notify env_disable line
  local pin_srv=() pin_cli=()
  srv_path=$(server_path_of "$path")
  notify=$(notify_of "$path")
  env_disable=""
  [ "$path" = "flat-heap" ] && env_disable="LCZ_SHM_DISABLE_DIRECT_WRITE=1"
  [ -n "$SERVER_CPUS" ] && pin_srv=(taskset -c "$SERVER_CPUS")
  [ -n "$CLIENT_CPUS" ] && pin_cli=(taskset -c "$CLIENT_CPUS")

  rm -f "$RUN_DIR/$notify"
  (
    cd "$RUN_DIR" || exit 1
    # shellcheck disable=SC2086
    exec env $env_disable "${pin_srv[@]}" "$SERVER" "$srv_path" "$ring" "$WORKERS"
  ) >"$RUN_DIR/server.log" 2>&1 &
  SERVER_PID=$!

  local i ready=0
  for i in $(seq 1 100); do
    if [ -S "$RUN_DIR/$notify" ]; then
      ready=1
      break
    fi
    sleep 0.05
  done
  if [ "$ready" != "1" ]; then
    tail -n 5 "$RUN_DIR/server.log" >&2
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
    SERVER_PID=""
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" "server 未就绪"
    return 1
  fi
  sleep 0.1

  # 客户端 stdout 落到文件而不是接管道：管道下 head 的退出码会掩盖客户端退出码，
  # 且客户端被 SIGPIPE 终止时也无法区分。
  (
    cd "$RUN_DIR" || exit 1
    # shellcheck disable=SC2086
    exec env $env_disable "${pin_cli[@]}" "$CLIENT" "$path" "$mode" "$payload" "$threads" "$DURATION" "$WARMUP"
  ) >"$RUN_DIR/client.out" 2>>"$RUN_DIR/client.log"
  local client_rc=$?
  line=$(head -n 1 "$RUN_DIR/client.out")

  kill "$SERVER_PID" 2>/dev/null
  wait "$SERVER_PID" 2>/dev/null
  SERVER_PID=""
  rm -f "$RUN_DIR/$notify"

  if [ "$client_rc" -ne 0 ]; then
    tail -n 3 "$RUN_DIR/client.log" >&2
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
      "client 退出码 $client_rc"
    return 1
  fi
  case "$line" in
    CSV,*) ;;
    '')
      record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" "client 无输出"
      return 1
      ;;
    *)
      echo "[matrix] 非预期输出: ${line:0:120}" >&2
      record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" "client 输出格式不符"
      return 1
      ;;
  esac

  line=${line#CSV,}
  # 客户端行自带 path,mode,payload,threads（单独运行时可读）；脚本列里已有，去掉重复
  line=${line#"$path,$mode,$payload,$threads,"}
  # 去掉重复列后应为 23 个字段；字段数不符说明客户端 CSV 契约被改坏，不能静默写入
  local fields=()
  IFS=',' read -r -a fields <<< "$line"
  if [ "${#fields[@]}" -ne 23 ]; then
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
      "CSV 字段数 ${#fields[@]}，期望 23"
    return 1
  fi

  # 服务端在收到 SIGTERM 后正常退出并打印 stats；没有这行说明统计契约被破坏。
  # 不按行首锚定：dlmuduo 的 Poller::Poll() 调试日志不带换行，会把整份日志
  # 连成一行把 stats 埋在中间，只提取 stats 子串再解析。
  local stats_line srv_fields srv=() v
  stats_line=$(grep -o '\[matrix_server\] stats[^[:cntrl:]]*' "$RUN_DIR/server.log" | tail -n 1)
  stats_line=${stats_line#\[matrix_server\] stats }
  if [ -z "$stats_line" ]; then
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
      "server 未输出退出统计"
    return 1
  fi
  srv_fields=$(server_stats_of "$stats_line")
  read -r -a srv <<< "$srv_fields"
  if [ "${#srv[@]}" -ne 14 ]; then
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
      "server 统计字段数 ${#srv[@]}，期望 14"
    return 1
  fi
  for v in "${srv[@]}"; do
    case "$v" in
      ''|*[!0-9]*)
        record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
          "server 统计字段非法: $stats_line"
        return 1
        ;;
    esac
  done
  local srv_csv
  srv_csv=$(IFS=,; echo "${srv[*]}")
  echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,$line,$srv_csv" >> "$OUT"
}

# 跑一个案例并按结果计数；失败不中断矩阵，最后统一以非零退出码报告
run_case_counted() {
  if run_case "$@"; then
    CASES_OK=$((CASES_OK + 1))
  else
    CASES_FAILED=$((CASES_FAILED + 1))
  fi
}

echo "[matrix] 输出: $OUT" >&2
echo "[matrix] 元数据: $META" >&2
echo "[matrix] reps=$REPS warmup=${WARMUP}s duration=${DURATION}s workers=$WORKERS" >&2
echo "[matrix] server_cpus=${SERVER_CPUS:-none} client_cpus=${CLIENT_CPUS:-none} latency_sample=${LCZ_MATRIX_LATENCY_SAMPLE:-8}" >&2
write_meta_start

# 1) 主矩阵：四条路径 × payload × 线程数（8MB 环）
for rep in $(seq 1 "$REPS"); do
  for path in json proto flat flat-heap; do
    for payload in $PAYLOADS; do
      for threads in $THREAD_COUNTS; do
        run_case_counted "$path" thread "$payload" "$threads" "$MAIN_RING" "$rep"
      done
    done
  done
done

# 2) 环尺寸扫描：proto / flat，1KB payload（64KB~8MB）
for rep in $(seq 1 "$REPS"); do
  for path in proto flat; do
    for ring in $RING_SIZES; do
      for threads in 1 4; do
        run_case_counted "$path" thread 1024 "$threads" "$ring" "$rep"
      done
    done
  done
done

# 3) 共享 client 列：json / flat，16B payload，4 线程（写锁串行化的语义参照）
for rep in $(seq 1 "$REPS"); do
  for path in json flat; do
    run_case_counted "$path" shared 16 4 "$MAIN_RING" "$rep"
  done
done

TOTAL=$((CASES_OK + CASES_FAILED))
# 与计数交叉核对：CSV 里的 ERROR 行数必须等于失败案例数，防止有失败没被记到
ERROR_ROWS=$(grep -c ',ERROR$' "$OUT" 2>/dev/null || true)
ERROR_ROWS=${ERROR_ROWS:-0}
echo "[matrix] 完成: $OUT（成功 $CASES_OK / $TOTAL 案例，ERROR 行 $ERROR_ROWS）" >&2
if [ "$CASES_FAILED" -ne 0 ] || [ "$ERROR_ROWS" -ne 0 ]; then
  finalize_meta FAIL
  echo "[matrix] FAIL: $CASES_FAILED / $TOTAL 案例失败" >&2
  exit 1
fi
finalize_meta PASS
echo "[matrix] PASS: $TOTAL / $TOTAL 案例成功" >&2
