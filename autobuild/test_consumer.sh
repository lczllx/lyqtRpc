#!/usr/bin/env bash
# 在独立目录中测试移动后的安装包和 add_subdirectory，两种方式都走真实 TCP。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
pid=
cleanup() {
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
cp -R "$root/examples/consumer" "$tmp/app"
prefix="$tmp/sdk"
if [[ -n "${CMAKE_PREFIX_PATH:-}" ]]; then prefix="$prefix;$CMAKE_PREFIX_PATH"; fi
cmake -S "$root/rpc" -B "$tmp/build" -DLCZ_RPC_BUILD_EXAMPLES=OFF -DLCZ_RPC_BUILD_GATEWAY=OFF \
    -DCMAKE_PREFIX_PATH="$prefix"
cmake --build "$tmp/build" -j2
cmake --install "$tmp/build" --prefix "$tmp/stage"
mv "$tmp/stage" "$tmp/sdk"
test -s "$tmp/sdk/include/log_system/lcz_log.h"
test -s "$tmp/sdk/include/lyqtRpc/rpc_envelope.pb.h"
if [[ -f "$tmp/build/flatbuf_generated/rpc_message_generated.h" ]]; then
    test -s "$tmp/sdk/include/lyqtRpc/rpc_message_generated.h"
fi

for mode in installed source; do
    args=(-DCMAKE_PREFIX_PATH="$prefix")
    if [[ "$mode" == source ]]; then args=(-DLYQTRPC_SOURCE_DIR="$root"); fi
    cmake -S "$tmp/app" -B "$tmp/$mode" "${args[@]}"
    cmake --build "$tmp/$mode" -j2
    "$tmp/$mode/server" &
    pid=$!
    for i in {1..50}; do
        kill -0 "$pid"
        if (: >/dev/tcp/127.0.0.1/18879) 2>/dev/null; then break; fi
        sleep 0.1
    done
    timeout 15 "$tmp/$mode/client"
    kill "$pid"
    wait "$pid" || true
    pid=
done
