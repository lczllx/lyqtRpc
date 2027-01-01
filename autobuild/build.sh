#!/usr/bin/env bash

# RPC框架自动构建脚本
# 功能：检查依赖、拉取dlmuduo子模块、配置并编译项目
# 用法: bash build.sh   （不要用 sh build.sh）

set -e  # 遇到错误立即退出

# ====== bash 守卫：防止用 sh/dash 运行 ======
if [ -z "${BASH_VERSION:-}" ]; then
    echo "[ERROR] 请用 bash 运行此脚本: bash $0" >&2
    exit 1
fi

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# 打印带颜色的消息
print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# 检查命令是否存在（POSIX 兼容写法：>/dev/null 2>&1 替代 &>）
check_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        print_error "$1 未安装，请先安装 $1"
        exit 1
    fi
}

# 尝试安装系统依赖（无则安装）
# 用法: try_install_pkg "检测命令或条件" "apt包名" "yum/dnf包名"
try_install_pkg() {
    local check="$1"
    local pkg_apt="$2"
    local pkg_yum="$3"
    if eval "$check" 2>/dev/null; then
        return 0
    fi
    print_warn "未检测到依赖，尝试自动安装..."
    if command -v apt-get >/dev/null 2>&1; then
        sudo -n apt-get update -qq 2>/dev/null || true
        if sudo apt-get install -y "$pkg_apt"; then
            print_info "已安装 $pkg_apt ✓"
            return 0
        fi
    elif command -v dnf >/dev/null 2>&1; then
        if sudo dnf install -y "$pkg_yum"; then
            print_info "已安装 $pkg_yum ✓"
            return 0
        fi
    elif command -v yum >/dev/null 2>&1; then
        if sudo yum install -y "$pkg_yum"; then
            print_info "已安装 $pkg_yum ✓"
            return 0
        fi
    fi
    print_error "自动安装失败。请手动安装："
    echo "  Ubuntu/Debian: sudo apt-get install $pkg_apt"
    echo "  CentOS/RHEL:   sudo yum install $pkg_yum"
    exit 1
}

# 获取脚本所在目录（根目录的autobuild），然后切换到rpc目录
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
RPC_DIR="$PROJECT_ROOT/rpc"
cd "$RPC_DIR"

print_info "开始构建 RPC 框架..."
print_info "脚本目录: $SCRIPT_DIR"
print_info "项目根目录: $PROJECT_ROOT"
print_info "RPC 目录: $RPC_DIR"

# 1. 检查必要的工具
print_info "检查构建工具..."
check_command git
check_command cmake
check_command g++

# 检查CMake版本
CMAKE_VERSION=$(cmake --version | head -n1 | cut -d' ' -f3)
CMAKE_MAJOR=$(echo "$CMAKE_VERSION" | cut -d'.' -f1)
CMAKE_MINOR=$(echo "$CMAKE_VERSION" | cut -d'.' -f2)
if [ "$CMAKE_MAJOR" -lt 3 ] || ([ "$CMAKE_MAJOR" -eq 3 ] && [ "$CMAKE_MINOR" -lt 16 ]); then
    print_error "CMake 版本过低，需要 >= 3.16，当前版本: $CMAKE_VERSION"
    exit 1
fi
print_info "CMake 版本: $CMAKE_VERSION ✓"

# 检查g++版本
GXX_VERSION=$(g++ --version | head -n1 | cut -d' ' -f4)
print_info "g++ 版本: $GXX_VERSION ✓"

# 2. 检查并安装系统依赖（没有则自动安装）
print_info "检查系统依赖..."

# Boost（etcd base64 编解码需要）
try_install_pkg "dpkg -l libboost-dev 2>/dev/null | grep -q '^ii' || test -d /usr/include/boost" "libboost-dev" "boost-devel"
print_info "Boost 库已就绪 ✓"

# jsoncpp（需有头文件或 pkg-config，仅运行时库不够）
try_install_pkg "pkg-config --exists jsoncpp 2>/dev/null || test -f /usr/include/jsoncpp/json/json.h" "libjsoncpp-dev" "jsoncpp-devel"
print_info "jsoncpp 已就绪 ✓"

# Protobuf（rpc 需要 protobuf-compiler + libprotobuf-dev）
try_install_pkg "pkg-config --exists protobuf 2>/dev/null || test -f /usr/include/google/protobuf/descriptor.h" "protobuf-compiler libprotobuf-dev" "protobuf-compiler protobuf-devel"
print_info "Protobuf 已就绪 ✓"

# CURL（etcd 注册中心需要 libcurl）
try_install_pkg "ldconfig -p 2>/dev/null | grep -q libcurl || test -f /usr/include/x86_64-linux-gnu/curl/curl.h || test -f /usr/include/curl/curl.h" "libcurl4-openssl-dev" "libcurl-devel"
print_info "CURL 已就绪 ✓"

# FlatBuffers（SHM 零拷贝 FlatBuf 路径，可选依赖；缺失则询问是否安装）
try_install_optional() {
    local check="$1" label="$2" pkg_apt="$3" pkg_yum="$4"
    if eval "$check" 2>/dev/null; then
        print_info "$label 已就绪 ✓"
        return 0
    fi
    print_warn "$label 未安装（可选，用于 SHM FlatBuf ZC 示例）"
    read -r -p "是否安装？(y/n) " -n 1
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        try_install_pkg "$check" "$pkg_apt" "$pkg_yum"
    else
        print_info "跳过 $label（SHM FlatBuf ZC 示例将不出现在编译中）"
    fi
}
try_install_optional \
  "ldconfig -p 2>/dev/null | grep -q libflatbuffers || test -f /usr/include/flatbuffers/flatbuffers.h || test -f $PROJECT_ROOT/flatbuffers_install/include/flatbuffers/flatbuffers.h" \
  "FlatBuffers" \
  "flatbuffers-compiler libflatbuffers-dev" \
  "flatbuffers-compiler flatbuffers-devel"

# 3. 初始化并更新git子模块（dlmuduo / log_system）
print_info "初始化 git 子模块（dlmuduo / log_system）..."

# 在 rpc 目录下执行 git submodule（git 会自动处理相对路径）
if [ ! -d "muduo" ] || [ -z "$(ls -A muduo 2>/dev/null)" ] \
   || [ ! -d "log_system" ] || [ -z "$(ls -A log_system 2>/dev/null)" ]; then
    print_info "子模块目录为空，初始化子模块..."
    git submodule update --init --recursive
else
    print_info "子模块目录已存在，同步父项目记录的提交（不拉远程）..."
    git submodule update --recursive
fi

if [ ! -d "muduo" ] || [ -z "$(ls -A muduo 2>/dev/null)" ] \
   || [ ! -d "log_system" ] || [ -z "$(ls -A log_system 2>/dev/null)" ]; then
    print_error "子模块初始化失败"
    exit 1
fi

print_info "dlmuduo / log_system 子模块已就绪 ✓"

# 4. 创建构建目录
BUILD_DIR="build"
print_info "创建构建目录: $BUILD_DIR"
mkdir -p "$BUILD_DIR"

# 5. 配置CMake
print_info "配置 CMake..."

# 检查是否已有CMakeCache，如果有则询问是否清理
if [ -f "$BUILD_DIR/CMakeCache.txt" ]; then
    print_warn "检测到已存在的构建配置"
    read -r -p "是否清理并重新配置？(y/n) " -n 1
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        print_info "清理构建目录..."
        rm -rf "$BUILD_DIR"/*
    fi
fi

print_info "CMake 配置（预设: system）..."
cmake --preset system -B "$BUILD_DIR"

if [ $? -ne 0 ]; then
    print_error "CMake 配置失败"
    exit 1
fi

print_info "CMake 配置成功 ✓"

# 6. 编译项目
print_info "开始编译项目..."
CPU_CORES=$(nproc 2>/dev/null || echo 4)
print_info "使用 $CPU_CORES 个CPU核心进行并行编译"

cmake --build "$BUILD_DIR" -j"$CPU_CORES"

if [ $? -ne 0 ]; then
    print_error "编译失败"
    exit 1
fi

print_info "编译成功 ✓"

# 7. 显示构建结果
cd "$PROJECT_ROOT"
echo ""
print_info "=========================================="
print_info "构建完成！"
print_info "=========================================="
echo ""
echo -e "${YELLOW}注意：以下命令均在项目根目录 RPC/ 下执行${NC}"
echo ""
print_info "所有可执行文件 (统一输出到 rpc/$BUILD_DIR/bin/):"
if [ -d "rpc/$BUILD_DIR/bin" ]; then
    find "rpc/$BUILD_DIR/bin" -type f -executable | sort | while read -r file; do
        echo "  - $file"
    done
fi

echo ""
print_info "常用运行示例:"
echo "  # 基本 RPC（etcd 注册中心 + Provider + Consumer）"
echo "  ./rpc/$BUILD_DIR/bin/test1_registry_server     # 注册中心（etcd）"
echo "  ./rpc/$BUILD_DIR/bin/test1_rpc_server          # Provider（add 服务）"
echo "  ./rpc/$BUILD_DIR/bin/test1_rpc_client          # Consumer（调用 add）"
echo ""
echo "  # 注册中心 + 服务发现（test4，Provider 注册/发现）"
echo "  ./rpc/$BUILD_DIR/bin/test4_registry_server     # 注册中心"
echo "  ./rpc/$BUILD_DIR/bin/test4_provider_server     # Provider"
echo "  ./rpc/$BUILD_DIR/bin/test4_consumer_client     # Consumer"
echo ""
echo "  # 发布/订阅（test3，Topic 创建/订阅/发布）"
echo "  ./rpc/$BUILD_DIR/bin/test3_topic_server        # Topic 服务端"
echo "  ./rpc/$BUILD_DIR/bin/test3_subscribe_client    # 订阅者"
echo "  ./rpc/$BUILD_DIR/bin/test3_publish_client      # 发布者"
echo ""
echo "  # 熔断/超时"
echo "  ./rpc/$BUILD_DIR/bin/circuit_breaker_test_server   # 熔断器服务端"
echo "  ./rpc/$BUILD_DIR/bin/circuit_breaker_test_client   # 熔断器客户端"
echo "  ./rpc/$BUILD_DIR/bin/test1_slow_rpc_server         # 慢服务（触发超时）"
echo "  ./rpc/$BUILD_DIR/bin/test1_timeout_test_client     # 超时测试客户端"
echo ""
echo "  # 共享内存 — JSON 路径"
echo "  ./rpc/$BUILD_DIR/bin/shm_server     # SHM JSON 服务端"
echo "  ./rpc/$BUILD_DIR/bin/shm_client     # SHM JSON 客户端"
echo ""
echo "  # 共享内存 — Protobuf 零拷贝（推荐）"
echo "  ./rpc/$BUILD_DIR/bin/shm_proto_server     # SHM Proto ZC 服务端（4 worker）"
echo "  ./rpc/$BUILD_DIR/bin/shm_proto_client     # SHM Proto ZC 客户端"
echo ""
echo "  # 压测（TCP / SHM JSON / SHM FlatBuf ZC / SHM Proto ZC）"
echo "  ./rpc/$BUILD_DIR/bin/benchmark_server             # TCP 压测服务端（Protobuf）"
echo "  ./rpc/$BUILD_DIR/bin/benchmark_client             # TCP 压测客户端"
echo "  ./rpc/$BUILD_DIR/bin/benchmark_server_json        # TCP 压测服务端（JSON 对照）"
echo "  cd example/benchmark && bash run_benchmark.sh     # TCP 全套（含 30s 稳态档）"
echo "  cd example/shm && bash run_shm_benchmark.sh all   # SHM 全路径对比压测（Proto/JSON/FlatBuf）"
echo "  cd example/benchmark && bash run_consistent_hash_bench.sh  # 一致性哈希分布 + 重映射率"
echo ""
echo "  # API 网关（HTTP→RPC，默认后端 127.0.0.1:8889，HTTP :8080，metrics :9091）"
echo "  ./rpc/$BUILD_DIR/bin/gateway_server"
echo ""
echo "  # 一键演示脚本（需 etcd 已启动）"
echo "  bash demosh/demo.sh etcd"
echo "  bash demosh/demo.sh all"
echo ""
print_info "构建脚本执行完成！"
echo ""
echo -e "${YELLOW}Docker 部署: bash autobuild/docker.sh build|compose|clean${NC}"
