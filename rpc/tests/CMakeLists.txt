# =============================================================================
# tests/CMakeLists.txt — 汇总单元测试可执行文件 lcz_rpc_unit_tests
# -----------------------------------------------------------------------------
# 默认关闭：cmake -DLCZ_RPC_BUILD_TESTS=ON 开启。
# 依赖：系统 GTest（如 Ubuntu: sudo apt install libgtest-dev），见各 .cc 文件头注释。
#
# 源文件职责概览：
#   string_buffer.hpp          测试用 BaseBuffer，供 LV 测试注入字节流
#   test_lv_protocol.cc        LV 基础：JSON RPC/Service 发现、半包、粘包
#   test_lv_more_messages.cc   LV 扩展：Topic/Service/Proto 全路径往返
#   test_message_factory.cc    MessageFactory 分组冒烟 + 非法 MsgType
#   test_message_factory_exhaustive.cc  12 种合法 MsgType 表驱动
#   test_message_checks.cc     check() 负例
#   test_err_reason.cc         errReason 文案
#   test_log_macro.cc          LCZ_* 日志宏调用点级别检查（关闭级别不求值实参）
#   test_rate_limiter.cc        TokenBucket 令牌桶限流器
#   test_serializer.cc          ISerializer / ProtobufSerializer 编解码
#   test_shm_channel.cc         ShmChannel 共享内存单进程闭环
#   test_shm_memory_order.cc    SHM ring 内存序：同映射双线程（TSan）+ fork 跨进程往返
#   test_shm_fault.cc           SHM 故障注入：创建者崩溃/半写/残留段/满环 BACKOFF/notify 丢失
#   test_shm_concurrency.cc     SHM 多线程发送契约：同一通道并发写 + 单 client 多线程 send + flat 直写/回退与响应方向快路径
#   test_shm_zc_adaptor.cc      zc 适配层：RingBufAllocator 分配/越界、FlatBuffers 上界、ShmZcReader
#   test_shm_zc_direct.cc       zc 直接构建在 ring 内：请求/响应往返（含环尾 PAD）+ 堆回退
#   test_shm_zero_copy_path.cc  零拷贝路径通道级验收：0 拷贝指针证明、坏 FlatBuffer、
#                               大载荷、Flat/Proto 回绕、fork+exec 独立进程、服务端退出
#   test_shm_soak.cc            SHM 长跑：持续收发 + 高频回绕、client 高频连接/断开、
#                               server 高频重启/被杀；断言 fd/线程/段数长期稳定
#   shm_zc_fork_exec_helper.cc  fork+exec 用例的辅助进程（独立地址空间）
#   shm_soak_server_helper.cc   长跑 churn/restart 用例的常驻 SHM 服务端（被 SIGKILL）
#   test_tcp_integration.cc     真实 TCP 链路：LV 定帧、乱序 rid、超时/迟到响应、
#                               服务端进程被杀、非法帧、断连重连、共享 client 并发
#   tcp_fault_server_helper.cc  TCP 用例的辅助服务端进程（被 SIGKILL）
#   test_metrics.cc             Prometheus 指标内存模型（Counter/Gauge/Histogram/导出格式）
#   test_metrics_server.cc      /metrics HTTP 端点起停 + process_* 采集
#   test_memory_circuit_store.cc  熔断状态内存存储 save/load/remove
#   test_circuit_breaker.cc        NodeBreaker 状态机 + CircuitBreaker 管理/持久化
#   test_memory_registry_store.cc  Provider 注册/发现/负载/心跳/扫描/断开
#   test_dispacher.cc              按 MsgType 派发到类型化 handler，未知类型关连接
#   test_rpc_router.cc             ServiceDescribe/Factory/Manager + JSON/Proto 路由派发
#   test_rpc_registry.cc           DiscoverManager 通知 + PwithDManager 注册/发现/负载/心跳
#   test_load_balance.cc           MethodHost 一致性哈希：确定性/分布/增删节点最小重映射
#   test_selection_profile.cc      选主机在位采样：开关/线程缓冲合并/分位数口径
#   test_leader_election.cc        内存模式单实例恒为 leader，start/stop 无副作用
# =============================================================================
find_package(GTest REQUIRED CONFIG)

add_executable(lcz_rpc_unit_tests
  test_lv_protocol.cc
  test_lv_more_messages.cc
  test_message_factory.cc
  test_message_factory_exhaustive.cc
  test_message_checks.cc
  test_err_reason.cc
  test_log_macro.cc
  test_rate_limiter.cc
  test_serializer.cc
  test_shm_channel.cc
  test_shm_memory_order.cc
  test_shm_fault.cc
  test_shm_concurrency.cc
  test_metrics.cc
  test_metrics_server.cc
  test_memory_circuit_store.cc
  test_circuit_breaker.cc
  test_memory_registry_store.cc
  test_dispacher.cc
  test_rpc_router.cc
  test_rpc_registry.cc
  test_load_balance.cc
  test_selection_profile.cc
  test_leader_election.cc
  test_publicconfig.cc
  test_json.cc
  test_caller.cc
  test_requestor.cc
  test_backoff.cc
  test_topic.cc
  test_tcp_integration.cc
)

# shm_zc_adaptor / zc 直接写 / 零拷贝路径验收依赖本地安装的 FlatBuffers（含生成头
# rpc_message_generated.h），flatc 缺失（LCZ_HAVE_FLATBUFFERS=FALSE）时跳过。
if(TARGET lcz_flatbuf)
  target_sources(lcz_rpc_unit_tests PRIVATE
    test_shm_zc_adaptor.cc
    test_shm_zc_direct.cc
    test_shm_zero_copy_path.cc
    test_shm_soak.cc)
  target_link_libraries(lcz_rpc_unit_tests PRIVATE lcz_flatbuf)

  # fork + exec 用例的辅助进程：exec 不继承父进程 mmap，helper 自己 open 段
  add_executable(lcz_shm_zc_fork_exec_helper shm_zc_fork_exec_helper.cc)
  target_link_libraries(lcz_shm_zc_fork_exec_helper PRIVATE lcz_rpc lcz_flatbuf)
  set_target_properties(lcz_shm_zc_fork_exec_helper PROPERTIES
      RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
  add_dependencies(lcz_rpc_unit_tests lcz_shm_zc_fork_exec_helper)
  target_compile_definitions(lcz_rpc_unit_tests PRIVATE
      LCZ_ZC_FORK_EXEC_HELPER="$<TARGET_FILE:lcz_shm_zc_fork_exec_helper>")

  # 长跑 churn / restart 用例的常驻服务端：测试进程 fork+exec，按轮 SIGKILL
  add_executable(lcz_shm_soak_server_helper shm_soak_server_helper.cc)
  target_link_libraries(lcz_shm_soak_server_helper PRIVATE lcz_rpc lcz_flatbuf)
  set_target_properties(lcz_shm_soak_server_helper PROPERTIES
      RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
  add_dependencies(lcz_rpc_unit_tests lcz_shm_soak_server_helper)
  target_compile_definitions(lcz_rpc_unit_tests PRIVATE
      LCZ_SHM_SOAK_HELPER="$<TARGET_FILE:lcz_shm_soak_server_helper>")
endif()

target_include_directories(lcz_rpc_unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

# TCP「服务端进程异常退出」用例的辅助服务端：子进程 fork+exec 它，父进程 SIGKILL。
add_executable(lcz_tcp_fault_server_helper tcp_fault_server_helper.cc)
target_link_libraries(lcz_tcp_fault_server_helper PRIVATE lcz_rpc)
set_target_properties(lcz_tcp_fault_server_helper PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
add_dependencies(lcz_rpc_unit_tests lcz_tcp_fault_server_helper)
target_compile_definitions(lcz_rpc_unit_tests PRIVATE
    LCZ_TCP_FAULT_HELPER="$<TARGET_FILE:lcz_tcp_fault_server_helper>")

target_link_libraries(lcz_rpc_unit_tests
  PRIVATE
    lcz_rpc
    GTest::gtest_main
)
set_target_properties(lcz_rpc_unit_tests PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)

include(GoogleTest)
gtest_discover_tests(lcz_rpc_unit_tests)
