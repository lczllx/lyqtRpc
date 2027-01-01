include(CMakePackageConfigHelpers)
set(_config_dir lib/cmake/lyqtRpc)

# 保留现有 src/...、client/... 及 dlmuduo 的头文件引用方式。
install(DIRECTORY src/ DESTINATION include/lyqtRpc/src
        FILES_MATCHING PATTERN "*.hpp" PATTERN "*.h")
install(DIRECTORY muduo/include/ DESTINATION include/lczmuduo
        FILES_MATCHING PATTERN "*.hpp" PATTERN "*.h")
install(DIRECTORY log_system/include/ DESTINATION include
        FILES_MATCHING PATTERN "*.hpp" PATTERN "*.h")
install(FILES ${LCZ_PROTO_HDRS} DESTINATION include/lyqtRpc)
if(LCZ_HAVE_FLATBUFFERS)
    install(FILES "${FLATBUFFERS_GEN_DIR}/rpc_message_generated.h" DESTINATION include/lyqtRpc)
endif()
install(FILES muduo/LICENSE DESTINATION share/lyqtRpc RENAME dlmuduo-LICENSE)
install(FILES ../LICENSE DESTINATION share/lyqtRpc OPTIONAL)

install(TARGETS lcz_rpc lcz_registry_store lcz_shm lcz_rpc_proto lczmuduo
        EXPORT lyqtRpcTargets ARCHIVE DESTINATION lib)
install(EXPORT lyqtRpcTargets NAMESPACE lyqtRpc:: DESTINATION ${_config_dir})
install(TARGETS lcz_log_system EXPORT lcz_log_systemTargets)
install(EXPORT lcz_log_systemTargets FILE lcz_log_systemTargets.cmake
        NAMESPACE lcz:: DESTINATION ${_config_dir})
configure_package_config_file(cmake/lyqtRpcConfig.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/lyqtRpcConfig.cmake"
    INSTALL_DESTINATION ${_config_dir})
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/lyqtRpcConfigVersion.cmake"
    VERSION ${PROJECT_VERSION} COMPATIBILITY ExactVersion)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/lyqtRpcConfig.cmake"
              "${CMAKE_CURRENT_BINARY_DIR}/lyqtRpcConfigVersion.cmake"
        DESTINATION ${_config_dir})
