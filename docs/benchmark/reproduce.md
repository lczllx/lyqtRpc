# Repeated Protobuf echo runs

Use an isolated Linux host with working Unix sockets and writable `/dev/shm`. Start from a clean recursive checkout with the [system build dependencies](../../README.md#build). Keep the same CPU allocation, compiler, build flags, server settings and background load across comparisons.

## TCP and SHM

From the repository root, build both server/client pairs and run a single workload:

```bash
cmake -S rpc -B rpc/build-bench -DCMAKE_BUILD_TYPE=Release -DLCZ_RPC_BUILD_GATEWAY=OFF
cmake --build rpc/build-bench -j2 --target benchmark_server benchmark_client \
  shm_benchmark_proto_server shm_benchmark_proto_client
(
  set -e
  bin=rpc/build-bench/bin
  "$bin/benchmark_server" 18889 0 8080 0 0 & tcp=$!
  "$bin/shm_benchmark_proto_server" & shm=$!
  trap 'kill "$tcp" "$shm" 2>/dev/null || true' EXIT
  sleep 1
  kill -0 "$tcp" "$shm"
  python3 rpc/example/benchmark/proto_medians.py /tmp/echo-16-1 --threads 1 --payload 16
)
```

Use a fresh output directory for each run. Repeat for 65536 bytes with one thread and 16 bytes with four threads. Use `--transport tcp` or `--transport shm` for one server. Both clients use their duration-based multi mode. TCP shares a client across threads, while SHM creates one per worker. The TCP server runs without discovery, rate limiting or metrics. Reserve the port and the fixed SHM notification name for this run.

The default is one discarded warm-up round followed by five 30-second rounds, alternating TCP and SHM within each round. Set `--seconds` and `--reps` explicitly to change this. Keep `environment.json`, all logs (round zero is warm-up), `runs.csv` and `medians.csv` together. Record any custom server commands and CPU pinning alongside them. A failed client, timeout, missing metric or failed request stops the run. Report median QPS and its range, and the median of each per-run latency percentile in microseconds. P999 means P99.9. Percentiles are never pooled across runs.

The README's historical best-run columns and brpc's per-second samples use different methods. The repository does not contain matching raw rounds for those cells. Do not relabel them as medians or use a CI smoke run as a performance baseline.

## Existing SHM matrix

Follow [the matrix procedure](shm-matrix.md#43-复现) for the detailed transport counters. Use the current summarizer on the resulting CSV with its adjacent `.meta.txt`, or replay a checked-in pair:

```bash
python3 rpc/example/shm/summarize_matrix.py \
  docs/benchmark/shm-matrix-2026-12-22-core@28a2b77.csv > /tmp/summary.csv
```

The script checks run status, SHA-256, row counts and balanced repetition IDs. It groups by path, mode, payload, threads, ring size and worker count. A main-matrix case repeated in the ring scan contributes both samples each round. Review the failure total before comparing any case. A PASS in the metadata describes matrix completion and can include failed requests. The legacy CSV without metadata and one-round smoke runs cannot support this check.
