#找系统已安装的 CURL 库，方便后续链接
find_package(CURL QUIET)
if(NOT CURL_FOUND)
    message(FATAL_ERROR "未找到 CURL。请安装:\n  Ubuntu/Debian: sudo apt install libcurl4-openssl-dev\n  CentOS/RHEL:   sudo yum install libcurl-devel\n或运行 autobuild/build.sh 自动安装")
endif()

# 归一化 CMake 路径中的 .. —— g++ 不会归一化 -I 参数，
# rpc/src/../src/server/rpc_server.hpp 这样的 __FILE__ 导致日志难看且 IDE 无法跳转。
# 这里算一次，下面三个 target 复用。
get_filename_component(LRPC_SRC_PARENT "${CMAKE_CURRENT_SOURCE_DIR}/.." REALPATH)
get_filename_component(LRPC_MUDUO_DIR  "${CMAKE_CURRENT_SOURCE_DIR}/../muduo/include" REALPATH)
get_filename_component(LRPC_BLD_PARENT "${CMAKE_CURRENT_BINARY_DIR}/.." REALPATH)

#新增静态库 编译 registry_store 实现，给 lcz_rpc 链接用
add_library(lcz_registry_store STATIC
    server/memory_registry_store.cpp
    server/etcd_registry_store.cpp
    server/etcd_leader_election.cpp
    server/memory_circuit_store.cpp
    client/node_breaker.cpp
    client/circuit_breaker.cpp
)
target_include_directories(lcz_registry_store
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<BUILD_INTERFACE:${LRPC_SRC_PARENT}>
    $<BUILD_INTERFACE:${LRPC_MUDUO_DIR}>
    $<BUILD_INTERFACE:${LRPC_BLD_PARENT}>
)
target_link_libraries(lcz_registry_store
  PUBLIC
    CURL::libcurl
    lcz::log_system
    $<BUILD_INTERFACE:jsoncpp_lib>
    $<INSTALL_INTERFACE:jsoncpp_lib>
)

# SHM Transport（共享内存零拷贝通道）
add_library(lcz_shm STATIC
    general/shm_channel.cc
)
target_include_directories(lcz_shm
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<BUILD_INTERFACE:${LRPC_SRC_PARENT}>
    $<BUILD_INTERFACE:${LRPC_MUDUO_DIR}>
    $<BUILD_INTERFACE:${LRPC_BLD_PARENT}>
)
target_link_libraries(lcz_shm
  PUBLIC
    lcz_rpc_proto
    lcz::log_system
    pthread
)

#接口库 不产出动静态库，只做为头文件路径和链接依赖的聚合目标
add_library(lcz_rpc INTERFACE)

# 生成头在上级 build 目录（rpc/build/proto/），由 lcz_rpc_proto 提供
target_include_directories(lcz_rpc
  INTERFACE # 链接此库的目标继承这些路径
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<BUILD_INTERFACE:${LRPC_SRC_PARENT}>
    $<BUILD_INTERFACE:${LRPC_MUDUO_DIR}>
    $<BUILD_INTERFACE:${LRPC_BLD_PARENT}>
    $<INSTALL_INTERFACE:include/lyqtRpc>
    $<INSTALL_INTERFACE:include/lyqtRpc/src>
)
#任何链接 lcz_rpc 的可执行文件，自动带上这些库
target_link_libraries(lcz_rpc
  INTERFACE
    lcz_registry_store
    lcz_shm
    lczmuduo
    lcz::log_system
    $<BUILD_INTERFACE:jsoncpp_lib>
    $<INSTALL_INTERFACE:jsoncpp_lib>
    lcz_rpc_proto
    pthread
)
if(LCZ_HAVE_FLATBUFFERS)
    target_link_libraries(lcz_rpc INTERFACE $<BUILD_INTERFACE:lcz_flatbuf>)
endif()
target_compile_features(lcz_rpc INTERFACE cxx_std_20)
target_compile_definitions(lcz_rpc INTERFACE
    LCZ_RPC_VERSION="${PROJECT_VERSION}"
    LCZ_GIT_COMMIT="${LCZ_GIT_COMMIT}"
    LCZ_BUILD_TIME="${LCZ_BUILD_TIME}"
)
