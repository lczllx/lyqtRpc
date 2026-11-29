add_executable(shm_server shm_server.cc)
target_link_libraries(shm_server PRIVATE lcz_rpc)
set_target_properties(shm_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_client shm_client.cc)
target_link_libraries(shm_client PRIVATE lcz_rpc)
set_target_properties(shm_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_benchmark_server shm_benchmark_server.cc)
target_link_libraries(shm_benchmark_server PRIVATE lcz_rpc)
set_target_properties(shm_benchmark_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_benchmark_client shm_benchmark_client.cc)
target_link_libraries(shm_benchmark_client PRIVATE lcz_rpc)
set_target_properties(shm_benchmark_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

# SHM + Protobuf 零拷贝（写端 SerializeToArray 直写 ring buffer）
add_executable(shm_proto_server shm_proto_server.cc)
target_link_libraries(shm_proto_server PRIVATE lcz_rpc)
set_target_properties(shm_proto_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_proto_client shm_proto_client.cc)
target_link_libraries(shm_proto_client PRIVATE lcz_rpc)
set_target_properties(shm_proto_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(metrics_proto_server metrics_proto_server.cc)
target_link_libraries(metrics_proto_server PRIVATE lcz_rpc)
set_target_properties(metrics_proto_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_benchmark_proto_server shm_benchmark_proto_server.cc)
target_link_libraries(shm_benchmark_proto_server PRIVATE lcz_rpc)
set_target_properties(shm_benchmark_proto_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

add_executable(shm_benchmark_proto_client shm_benchmark_proto_client.cc)
target_link_libraries(shm_benchmark_proto_client PRIVATE lcz_rpc)
set_target_properties(shm_benchmark_proto_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

# 零拷贝 FlatBuffers 示例（仅在 FlatBuffers 可用时构建）
if(LCZ_HAVE_FLATBUFFERS)
  add_executable(shm_server_zc shm_server_zc.cc)
  target_link_libraries(shm_server_zc PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_server_zc PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_server_zc PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

  add_executable(shm_client_zc shm_client_zc.cc)
  target_link_libraries(shm_client_zc PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_client_zc PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_client_zc PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

  add_executable(shm_benchmark_server_zc shm_benchmark_server_zc.cc)
  target_link_libraries(shm_benchmark_server_zc PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_benchmark_server_zc PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_benchmark_server_zc PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

  add_executable(shm_benchmark_client_zc shm_benchmark_client_zc.cc)
  target_link_libraries(shm_benchmark_client_zc PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_benchmark_client_zc PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_benchmark_client_zc PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

  # P2 性能矩阵：四条路径统一客户端/服务端 + 每请求堆分配计数。
  # 传输层计数器需要 -DLCZ_SHM_PROFILE=ON；未开时 CSV 的计数列恒为 0。
  add_executable(shm_benchmark_matrix_client shm_benchmark_matrix_client.cc bench_alloc_counter.cc)
  target_link_libraries(shm_benchmark_matrix_client PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_benchmark_matrix_client PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_benchmark_matrix_client PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

  # 服务端也链分配计数实现：与客户端同口径统计每请求堆分配，operator new
  # 替换只作用于各自进程。
  add_executable(shm_benchmark_matrix_server shm_benchmark_matrix_server.cc bench_alloc_counter.cc)
  target_link_libraries(shm_benchmark_matrix_server PRIVATE lcz_rpc lcz_flatbuf)
  target_include_directories(shm_benchmark_matrix_server PRIVATE ${FLATBUFFERS_GEN_DIR})
  set_target_properties(shm_benchmark_matrix_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
endif()
