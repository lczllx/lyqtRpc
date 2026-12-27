"""Run the existing Protobuf echo clients against local benchmark servers."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess


ROOT = Path(__file__).resolve().parents[3]
METRICS = ("QPS", "P50", "P99", "P999")


def output(*cmd):
    return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()


def parse(log):
    def field(pattern):
        match = re.search(pattern + r":\s*(\S+)", log)
        if not match:
            raise ValueError(f"missing {pattern} in {log[-500:]}")
        value = float(match[1])
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid {pattern}")
        return value

    if field(r"失败(?:请求)?") or not field(r"成功(?:请求)?"):
        raise ValueError("request failures or no successful requests")
    return [field(name) for name in METRICS]


def run(args):
    dest = args.output
    dest.mkdir(parents=True, exist_ok=False)
    build = args.build.resolve()
    cache = (build / "CMakeCache.txt").read_text().splitlines()
    settings = {line.split(":")[0]: line.split("=", 1)[1] for line in cache
                if line.startswith(("CMAKE_CXX_FLAGS", "CMAKE_BUILD_TYPE:", "CMAKE_CXX_COMPILER:"))}
    meta = dict(commit=output("git", "rev-parse", "HEAD"),
                changes=output("git", "status", "--short", "--untracked-files=no"),
                muduo=output("git", "submodule", "status", "rpc/muduo"),
                cpu=Path("/proc/cpuinfo").read_text().split("\n\n")[0],
                affinity=sorted(os.sched_getaffinity(0)),
                system=platform.platform(), cmake=settings,
                compiler=output(settings["CMAKE_CXX_COMPILER"], "--version"),
                options=vars(args), commands={})
    rows = []
    for rep in range(args.reps + 1):  # round 0 warms up the servers
        for transport in args.transport:
            tcp = transport == "tcp"
            name = "benchmark_client" if tcp else "shm_benchmark_proto_client"
            cmd = [str(build / "bin" / name), "multi", "echo", "0",
                   str(args.threads), str(args.seconds)]
            if tcp:
                cmd += ["0", "127.0.0.1", str(args.port), "0"]
            cmd += [str(args.payload)]
            meta["commands"][transport] = cmd
            (dest / "environment.json").write_text(json.dumps(meta, default=str, indent=2))
            log = dest / f"{transport}-{rep}.log"
            with log.open("w") as stream:
                subprocess.run(cmd, stdout=stream, stderr=subprocess.STDOUT,
                               timeout=args.seconds + 30, check=True)
            values = parse(log.read_text())
            if rep:
                rows.append([transport, rep, *values])
    with (dest / "runs.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["transport", "round", "qps", "p50_us", "p99_us", "p999_us"])
        writer.writerows(rows)
    with (dest / "medians.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["transport", "rounds", "min_qps", "max_qps", "median_qps",
                         "median_p50_us", "median_p99_us", "median_p999_us"])
        for transport in args.transport:
            values = [row[2:] for row in rows if row[0] == transport]
            rates = [row[0] for row in values]
            writer.writerow([transport, len(values), min(rates), max(rates),
                             *map(statistics.median, zip(*values))])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for one workload")
    parser.add_argument("--build", type=Path, default=ROOT / "rpc/build-bench")
    parser.add_argument("--transport", nargs="+", choices=["tcp", "shm"], default=["tcp", "shm"])
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--payload", type=int, default=16)
    parser.add_argument("--port", type=int, default=18889)
    args = parser.parse_args()
    if args.reps < 3 or min(args.seconds, args.payload, args.threads) < 1:
        parser.error("use at least three rounds and positive duration, payload and threads")
    if len(set(args.transport)) != len(args.transport):
        parser.error("duplicate transport")
    run(args)
