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
# ==================================================================
set -u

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

echo "path,mode,payload,threads,ring,workers,rep,wall_ms,ok,fail,qps,p50_us,p99_us,p999_us,alloc_per_req,wr_frames,wr_bytes,rd_frames,rd_bytes,pad_frames,pad_bytes,tail_skips,heap_frames,heap_bytes,fallbacks,notify_errors,user_ms,sys_ms" > "$OUT"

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
    echo "server 未就绪: path=$path ring=$ring" >&2
    tail -n 5 "$RUN_DIR/server.log" >&2
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
    SERVER_PID=""
    echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,ERROR" >> "$OUT"
    return 1
  fi
  sleep 0.1

  line=$(
    cd "$RUN_DIR" || exit 1
    # shellcheck disable=SC2086
    env $env_disable "$CLIENT" "$path" "$mode" "$payload" "$threads" "$DURATION" "$WARMUP" 2>>"$RUN_DIR/client.log" | head -n 1
  )

  kill "$SERVER_PID" 2>/dev/null
  wait "$SERVER_PID" 2>/dev/null
  SERVER_PID=""
  rm -f "$RUN_DIR/$notify"

  if [ -z "$line" ]; then
    echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,ERROR" >> "$OUT"
    echo "[matrix] ERROR path=$path mode=$mode payload=$payload threads=$threads ring=$ring" >&2
    return 1
  fi
  line=${line#CSV,}
  # 客户端行自带 path,mode,payload,threads（单独运行时可读）；脚本列里已有，去掉重复
  line=${line#"$path,$mode,$payload,$threads,"}
  echo "$path,$mode,$payload,$threads,$ring,$WORKERS,$rep,$line" >> "$OUT"
}

echo "[matrix] 输出: $OUT" >&2
echo "[matrix] reps=$REPS warmup=${WARMUP}s duration=${DURATION}s workers=$WORKERS" >&2

# 1) 主矩阵：四条路径 × payload × 线程数（8MB 环）
for rep in $(seq 1 "$REPS"); do
  for path in json proto flat flat-heap; do
    for payload in $PAYLOADS; do
      for threads in $THREAD_COUNTS; do
        run_case "$path" thread "$payload" "$threads" "$MAIN_RING" "$rep"
      done
    done
  done
done

# 2) 环尺寸扫描：proto / flat，1KB payload（64KB~8MB）
for rep in $(seq 1 "$REPS"); do
  for path in proto flat; do
    for ring in $RING_SIZES; do
      for threads in 1 4; do
        run_case "$path" thread 1024 "$threads" "$ring" "$rep"
      done
    done
  done
done

# 3) 共享 client 列：json / flat，16B payload，4 线程（写锁串行化的语义参照）
for rep in $(seq 1 "$REPS"); do
  for path in json flat; do
    run_case "$path" shared 16 4 "$MAIN_RING" "$rep"
  done
done

echo "[matrix] 完成: $OUT" >&2
