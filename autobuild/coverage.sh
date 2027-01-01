#!/usr/bin/env bash
# 从空目录构建，避免把上一次运行的 gcda 计数叠加进报告。
set -euo pipefail
cd "$(dirname "$0")/.."
build=$(mktemp -d "$PWD/rpc/build-coverage.XXXXXX")
report="$build/report"
echo "Coverage directory: $report"

cmake -S rpc -B "$build" -DCMAKE_CXX_COMPILER=g++ -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS="-Werror=return-type -Werror=mismatched-new-delete" \
    -DCMAKE_CXX_FLAGS_DEBUG="--coverage -O0 -g0 -fprofile-update=atomic" \
    -DCMAKE_DISABLE_FIND_PACKAGE_fmt=TRUE \
    -DLCZ_RPC_BUILD_TESTS=ON -DLCZ_RPC_BUILD_EXAMPLES=OFF -DLCZ_RPC_BUILD_GATEWAY=OFF
cmake --build "$build" --target lcz_rpc_unit_tests -j"${JOBS:-2}"
(cd "$build" && ./bin/lcz_rpc_unit_tests)
mkdir "$report"
gcovr --root . --filter '^rpc/src/' --html-details "$report/index.html" \
    --cobertura "$report/coverage.xml" --json-summary "$report/summary.json" \
    --print-summary "$build"
python3 - "$report/summary.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as source:
    data = json.load(source)
if not data["line_covered"] or not data["files"]:
    sys.exit("No RPC coverage collected")
PY
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    echo "report=$report" >> "$GITHUB_OUTPUT"
fi
