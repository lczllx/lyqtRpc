"""Summarize one run_shm_matrix.sh CSV and its matching metadata."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import math
from pathlib import Path
import re
from statistics import median
import sys


KEY = ("path", "mode", "payload", "threads", "ring", "workers")
METRICS = ("qps", "p50_us", "p99_us", "p999_us", "alloc_per_req")


def summarize(path):
    meta = dict(re.findall(r"(\w+)=(\S+)", Path(str(path) + ".meta.txt").read_text()))
    if meta["result"] != "PASS" or meta["csv_sha256"] != hashlib.sha256(path.read_bytes()).hexdigest():
        raise ValueError("failed run or CSV checksum mismatch")
    reps = int(meta["reps"])
    if reps < 3:
        raise ValueError("need at least three rounds")
    groups = defaultdict(list)
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        for row in reader:
            if None in row or None in row.values() or len(row) != int(meta["csv_columns"]):
                raise ValueError(f"invalid CSV row {reader.line_num}")
            if int(row["ok"]) <= 0 or int(row["fail"]) < 0:
                raise ValueError(f"invalid request counts at {reader.line_num}")
            for name in METRICS:
                value = float(row[name])
                if not math.isfinite(value) or value < 0:
                    raise ValueError(f"invalid {name} at {reader.line_num}")
            groups[tuple(row[k] for k in KEY)].append(row)
    if not groups or sum(map(len, groups.values())) != int(meta["total"]):
        raise ValueError("incomplete matrix")

    results = []
    for key, rows in sorted(groups.items()):
        counts = Counter(int(r["rep"]) for r in rows)
        # The main matrix and ring scan can measure the same case in each round.
        if set(counts) != set(range(1, reps + 1)) or len(set(counts.values())) != 1:
            raise ValueError(f"unbalanced rounds for {key}")
        rates = [float(r["qps"]) for r in rows]
        results.append([*key, len(rows), sum(int(r["fail"]) for r in rows),
                        min(rates), max(rates),
                        *(median(float(r[m]) for r in rows) for m in METRICS)])
    writer = csv.writer(sys.stdout)
    writer.writerow([*KEY, "samples", "failures", "min_qps", "max_qps",
                     *("median_" + m for m in METRICS)])
    writer.writerows(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    try:
        summarize(parser.parse_args().csv)
    except (KeyError, OSError, ValueError, csv.Error) as error:
        parser.error(str(error))
