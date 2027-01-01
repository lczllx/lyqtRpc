# =============================================================================
# LCZ RPC — 多阶段镜像
# =============================================================================
# 构建（无需手动初始化子模块，dlmuduo / log_system 缺失时自动从 GitHub 拉取）：
#   docker compose up -d
#   docker compose logs -f          # 查看日志
#   docker compose down -v          # 停止并清理数据卷
# =============================================================================

# ---------- 阶段 1：编译 ----------
FROM ubuntu:22.04 AS builder
ENV DEBIAN_FRONTEND=noninteractive

ARG http_proxy
ARG https_proxy

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    pkg-config \
    g++ \
    make \
    libboost-dev \
    libjsoncpp-dev \
    libcurl4-openssl-dev \
    protobuf-compiler \
    libprotobuf-dev \
    flatbuffers-compiler \
    libflatbuffers-dev \
    wget \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY rpc/ /src/rpc/
COPY gateway/ /src/gateway/

# 若 clone 时没用 --recursive，dlmuduo 子模块目录为空 → 自动下载。
# 下载固定在子模块指向的 commit（与 git ls-tree HEAD rpc/muduo 一致），
# 不用 main 分支：否则镜像里的 dlmuduo 会随上游漂移，与源码树记录不同。
# 升级子模块时这个 hash 要一起改。
RUN if [ ! -f /src/rpc/muduo/CMakeLists.txt ]; then \
        echo ">>> dlmuduo 子模块未初始化，自动拉取..."; \
        mkdir -p /src/rpc/muduo && \
        wget -qO- https://github.com/lczllx/dlmuduo/archive/1ee4a1d58a50a0f930dff718a51a02cc0ead22e6.tar.gz | \
        tar -xz --strip-components=1 -C /src/rpc/muduo && \
        echo ">>> dlmuduo 拉取完成"; \
    fi

# log_system 子模块同样固定到 gitlink 记录的 commit。
RUN if [ ! -f /src/rpc/log_system/CMakeLists.txt ]; then \
        echo ">>> log_system 子模块未初始化，自动拉取..."; \
        mkdir -p /src/rpc/log_system && \
        wget -qO- https://github.com/lczllx/ly_bifurc-/archive/3a05cdf845581e48e69f29c70e50996b4d6f9484.tar.gz | \
        tar -xz --strip-components=1 -C /src/rpc/log_system && \
        echo ">>> log_system 拉取完成"; \
    fi

WORKDIR /src/rpc
RUN cmake --preset system -B build \
    -DLCZ_RPC_BUILD_EXAMPLES=ON \
    -DLCZ_RPC_BUILD_GATEWAY=ON \
    -DLCZ_RPC_BUILD_TESTS=OFF
RUN cmake --build build -j$(nproc)

WORKDIR /src
COPY LICENSE THIRD_PARTY_NOTICES.md ./
COPY autobuild/package_notices.sh autobuild/
RUN bash autobuild/package_notices.sh /notices docker

# ---------- 阶段 2：运行 ----------
FROM ubuntu:22.04

ARG http_proxy
ARG https_proxy

RUN apt-get update && apt-get install -y --no-install-recommends \
    libjsoncpp-dev \
    libprotobuf-dev \
    libcurl4 \
    zlib1g \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /notices/ /opt/rpc/
COPY --from=builder /src/rpc/build/bin /opt/rpc/bin

WORKDIR /opt/rpc
ENV PATH="/opt/rpc/bin:${PATH}"
CMD ["/bin/bash", "-lc", "echo 'LCZ RPC — 可执行文件位于 /opt/rpc/bin'; ls -la /opt/rpc/bin"]
