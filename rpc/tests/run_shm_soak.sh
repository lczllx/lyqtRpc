#!/usr/bin/env bash
# run_shm_soak.sh — ShmSoakTest 的小时级入口
#
# 三个用例各跑一个独立进程，时长均分 DURATION，逐条 tee 到 LOG_DIR。
# 缺省跑 6 小时；冒烟用 SMOKE=1（总时长 60 秒）。
#
#   DURATION=21600 bash rpc/tests/run_shm_soak.sh
#   SMOKE=1 bash rpc/tests/run_shm_soak.sh
#   CLEAN=1 bash rpc/tests/run_shm_soak.sh   # 结束后清掉 /dev/shm 与 /tmp 残留
#
# 环境变量：
#   DURATION  总时长秒数（默认 21600）
#   SMOKE     1 = DURATION 强制 60
#   BIN       被测可执行文件（默认 <repo>/rpc/build/bin/lcz_rpc_unit_tests）
#   LOG_DIR   日志目录（默认 /tmp/lcz_shm_soak_<时间戳>）

set -u

DURATION="${DURATION:-21600}"
if [ "${SMOKE:-0}" = "1" ]; then
    DURATION=60
fi

TEST_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "${TEST_DIR}/../.." && pwd)"
BIN="${BIN:-${REPO_DIR}/rpc/build/bin/lcz_rpc_unit_tests}"
LOG_DIR="${LOG_DIR:-/tmp/lcz_shm_soak_$(date +%Y%m%d_%H%M%S)}"

if [ ! -x "${BIN}" ]; then
    echo "error: test binary not found: ${BIN}" >&2
    echo "build it with: cmake --build <build> --target lcz_rpc_unit_tests" >&2
    exit 1
fi

mkdir -p "${LOG_DIR}"

PER_TEST=$((DURATION / 3))
[ "${PER_TEST}" -lt 1 ] && PER_TEST=1
GUARD=$((PER_TEST * 4 + 120))

TESTS=(
    "ShmSoakTest.FlatRingWrapsUnderSustainedTraffic"
    "ShmSoakTest.ClientChurnLeavesNoClientSideResidue"
    "ShmSoakTest.ServerRestartReclaimsSegments"
)

shm_count() {
    ls /dev/shm 2>/dev/null | grep -c '^lcz_soak_' || true
}

{
    echo "bin:        ${BIN}"
    echo "duration:   ${DURATION}s (per test ${PER_TEST}s, guard ${GUARD}s)"
    echo "log dir:    ${LOG_DIR}"
    echo "head:       $(git -C "${REPO_DIR}" rev-parse HEAD 2>/dev/null || echo 'n/a')"
    echo "shm before: $(shm_count) lcz_soak_* segments"
} | tee "${LOG_DIR}/summary.txt"

FAILED=0
for TEST in "${TESTS[@]}"; do
    LOG="${LOG_DIR}/${TEST##*.}.log"
    echo "=== ${TEST} (${PER_TEST}s) -> ${LOG}"
    LCZ_SHM_SOAK_SECONDS="${PER_TEST}" \
        timeout "${GUARD}" "${BIN}" --gtest_filter="${TEST}" 2>&1 | tee "${LOG}"
    STATUS=${PIPESTATUS[0]}
    case "${STATUS}" in
        0)  echo "--- ${TEST}: PASS" ;;
        124) echo "--- ${TEST}: TIMEOUT after ${GUARD}s"; FAILED=1 ;;
        *)   echo "--- ${TEST}: FAIL (exit ${STATUS})"; FAILED=1 ;;
    esac
done

{
    echo "shm after:  $(shm_count) lcz_soak_* segments"
    echo "result:     $([ "${FAILED}" -eq 0 ] && echo PASS || echo FAIL)"
} | tee -a "${LOG_DIR}/summary.txt"

if [ "${CLEAN:-0}" = "1" ]; then
    echo "cleaning /dev/shm/lcz_soak_* and /tmp/lcz_soak_*_notify_*"
    rm -f /dev/shm/lcz_soak_*
    rm -f /tmp/lcz_soak_*_notify_*
fi

exit "${FAILED}"
