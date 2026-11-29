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
# 退出码：全部案例成功为 0；任一案例写 ERROR 行、或输出行格式不符为 1。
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
REPS=${REPS:-3}
WARMUP=${WARMUP:-2}
DURATION=${DURATION:-10}
WORKERS=${WORKERS:-4}
PAYLOADS=${PAYLOADS:-"16 1024 65536 1048576"}
THREAD_COUNTS=${THREAD_COUNTS:-"1 4 8"}
RING_SIZES=${RING_SIZES:-"65536 1048576 8388608"}
MAIN_RING=${MAIN_RING:-8388608}

if [ "${MATRIX_QUICK:-0}" = "1" ]; then
  REPS=1
  WARMUP=1
  DURATION=3
  PAYLOADS="16 1024"
  THREAD_COUNTS="1 4"
  RING_SIZES="1048576 8388608"
fi

RUN_DIR=$(mktemp -d /tmp/lcz_shm_matrix_run.XXXXXX)
SERVER_PID=""
CASES_OK=0
CASES_FAILED=0

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
  fi
  rm -rf "$RUN_DIR"
}
trap cleanup EXIT INT TERM

# 上次异常退出可能留下共享内存段（正常 SIGTERM 会自己清理）
rm -f /dev/shm/lcz_shm_matrix_* 2>/dev/null

if ! echo "path,mode,payload,threads,ring,workers,rep,wall_ms,ok,fail,qps,p50_us,p99_us,p999_us,alloc_per_req,wr_frames,wr_bytes,rd_frames,rd_bytes,pad_frames,pad_bytes,tail_skips,heap_frames,heap_bytes,fallbacks,notify_errors,user_ms,sys_ms" > "$OUT"; then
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

# run_case <path> <mode> <payload> <threads> <ring> <rep>
run_case() {
  local path=$1 mode=$2 payload=$3 threads=$4 ring=$5 rep=$6
  local srv_path notify env_disable line
  srv_path=$(server_path_of "$path")
  notify=$(notify_of "$path")
  env_disable=""
  [ "$path" = "flat-heap" ] && env_disable="LCZ_SHM_DISABLE_DIRECT_WRITE=1"

  rm -f "$RUN_DIR/$notify"
  (
    cd "$RUN_DIR" || exit 1
    # shellcheck disable=SC2086
    exec env $env_disable "$SERVER" "$srv_path" "$ring" "$WORKERS"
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
    exec env $env_disable "$CLIENT" "$path" "$mode" "$payload" "$threads" "$DURATION" "$WARMUP"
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
  # 去掉重复列后应为 21 个字段；字段数不符说明客户端 CSV 契约被改坏，不能静默写入
  local fields=()
  IFS=',' read -r -a fields <<< "$line"
  if [ "${#fields[@]}" -ne 21 ]; then
    record_error "$path" "$mode" "$payload" "$threads" "$ring" "$rep" \
      "CSV 字段数 ${#fields[@]}，期望 21"
    return 1
  fi
  echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,$line" >> "$OUT"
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
echo "[matrix] reps=$REPS warmup=${WARMUP}s duration=${DURATION}s workers=$WORKERS" >&2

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
  echo "[matrix] FAIL: $CASES_FAILED / $TOTAL 案例失败" >&2
  exit 1
fi
echo "[matrix] PASS: $TOTAL / $TOTAL 案例成功" >&2
