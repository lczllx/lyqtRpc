cmake_minimum_required(VERSION 3.16)

# vcpkg.json 是版本来源。保留 CMake 3.16 对非预设构建的支持。
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/vcpkg.json")
file(READ "${CMAKE_CURRENT_SOURCE_DIR}/vcpkg.json" _manifest)
if(CMAKE_VERSION VERSION_LESS 3.19)
    string(REGEX MATCH [["version" *: *"([0-9]+[.][0-9]+[.][0-9]+)"]] _match "${_manifest}")
    set(_version "${CMAKE_MATCH_1}")
else()
    string(JSON _version GET "${_manifest}" version)
endif()
if(NOT _version MATCHES "^[0-9]+[.][0-9]+[.][0-9]+$")
    message(FATAL_ERROR "rpc/vcpkg.json 需要 major.minor.patch 版本号")
endif()
project(lcz_rpc VERSION ${_version} LANGUAGES CXX)

set(_standalone OFF)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(_standalone ON)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON) #编译器必须支持 C++20
set(CMAKE_CXX_EXTENSIONS OFF)  #不要 GNU 扩展
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-omit-frame-pointer") #perf 采样需要帧指针
# 用 add_compile_options 而不是只靠 set(CMAKE_CXX_FLAGS)：前者走 COMPILE_OPTIONS 目录属性，
# 能穿透到子目录（muduo/ 里的 dlmuduo），保证 fp 回溯在 dlmuduo 这层不断、火焰图不出现 [unknown]。
add_compile_options(-fno-omit-frame-pointer)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON) #生成 compile_commands.json（给 IDE）

# ---- lyqtrpc_build_info 版本元数据 ----
# 在 cmake 配置时捕获 git commit（HEAD），构建时有此定义则嵌入二进制
execute_process(COMMAND git rev-parse --short=8 HEAD
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    OUTPUT_VARIABLE LCZ_GIT_COMMIT
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET)
if(NOT LCZ_GIT_COMMIT)
    set(LCZ_GIT_COMMIT "unknown")
endif()
string(TIMESTAMP LCZ_BUILD_TIME "%Y-%m-%dT%H:%M:%SZ")
add_compile_definitions(
    LCZ_RPC_VERSION="${PROJECT_VERSION}"
    LCZ_GIT_COMMIT="${LCZ_GIT_COMMIT}"
    LCZ_BUILD_TIME="${LCZ_BUILD_TIME}"
)

option(LCZ_RPC_BUILD_EXAMPLES "构建 example 目录中的示例程序" ${_standalone})
option(LCZ_RPC_BUILD_TESTS "构建单元测试（GoogleTest，需系统已安装，如 Ubuntu: libgtest-dev）" OFF)
option(LCZ_RPC_SANITIZE "启用 AddressSanitizer + UndefinedBehaviorSanitizer（仅测试用，会拖慢 2~5 倍，勿用于生产）" OFF)
option(LCZ_RPC_TSAN "启用 ThreadSanitizer（数据竞争 / 内存序检测；与 ASan 互斥，需单独建目录）" OFF)
option(LCZ_RPC_BUILD_FUZZER "构建 libFuzzer 模糊测试目标（需 Clang，-fsanitize=fuzzer 仅 Clang 支持）" OFF)
option(LCZ_SHM_PROFILE "启用 SHM 传输层计数器（仅供 benchmark 构建；默认 OFF，宏展开为空操作、零开销）" OFF)

# ---- Sanitizers：内存错误 / 未定义行为检测 ----
# ASan 抓越界/use-after-free/double-free/泄漏；UBSan 抓整数溢出/除零/空指针解引用。
# 只应在测试阶段开启；生产构建保持 OFF。TSan 因与 ASan 冲突，需单独编译，这里不混入。
if(LCZ_RPC_SANITIZE)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=address,undefined)
    message(STATUS "Sanitizers: ASan + UBSan 已启用")
endif()

# ---- TSan：把「release/acquire 建立了 happens-before」从推理变成机器检查 ----
# 功能测试在 x86 上无法暴露缺失的 release（store-store 天然有序）：需要
#   cmake -S rpc -B rpc/build-tsan -DLCZ_RPC_SANITIZE=OFF -DLCZ_RPC_TSAN=ON -DLCZ_RPC_BUILD_TESTS=ON
#   ./rpc/build-tsan/bin/lcz_rpc_unit_tests --gtest_filter='ShmMemoryOrderTest.*'
if(LCZ_RPC_TSAN)
    if(LCZ_RPC_SANITIZE)
        message(FATAL_ERROR "TSan 与 ASan/UBSan 不能同时启用：-fsanitize=thread 需单独建目录")
    endif()
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=thread)
    message(STATUS "Sanitizers: TSan 已启用")
endif()

# ---- SHM 传输层计数器：只在 benchmark 构建里打开（P2 性能矩阵）----
# 宏在头文件里定义、默认展开为 ((void)0)，生产构建不引入任何原子操作。
if(LCZ_SHM_PROFILE)
    add_compile_options(-DLCZ_SHM_PROFILE=1)
    message(STATUS "SHM profile counters: ON（仅 benchmark 构建使用）")
endif()

# jsoncpp：CONFIG（vcpkg）→ MODULE（apt FindJsonCpp.cmake）→ pkg-config → 手动找
find_package(jsoncpp CONFIG QUIET)
if(NOT jsoncpp_FOUND)
    find_package(jsoncpp MODULE QUIET)
endif()
if(jsoncpp_FOUND)
    if(NOT TARGET jsoncpp_lib)
        add_library(jsoncpp_lib INTERFACE)
        # vcpkg 的 target 是 JsonCpp::JsonCpp，apt/system 的是 jsoncpp::jsoncpp
        if(TARGET JsonCpp::JsonCpp)
            target_link_libraries(jsoncpp_lib INTERFACE JsonCpp::JsonCpp)
        elseif(TARGET jsoncpp::jsoncpp)
            target_link_libraries(jsoncpp_lib INTERFACE jsoncpp::jsoncpp)
        endif()
    endif()
    message(STATUS "jsoncpp: CMake find_package ✓")
else()
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(JsonCpp jsoncpp)
        if(NOT JsonCpp_FOUND)
            pkg_check_modules(JsonCpp libjsoncpp)
        endif()
    endif()
    if(JsonCpp_FOUND)
        add_library(jsoncpp_lib INTERFACE)
        target_include_directories(jsoncpp_lib INTERFACE ${JsonCpp_INCLUDE_DIRS})
        target_link_libraries(jsoncpp_lib INTERFACE ${JsonCpp_LINK_LIBRARIES})
        message(STATUS "jsoncpp: pkg-config ✓")
    else()
        find_path(JSONCPP_INCLUDE_DIR jsoncpp/json/json.h PATHS /usr/include /usr/local/include)
        find_library(JSONCPP_LIBRARY jsoncpp PATHS /usr/lib /usr/local/lib /usr/lib/x86_64-linux-gnu)
        if(JSONCPP_INCLUDE_DIR AND JSONCPP_LIBRARY)
            add_library(jsoncpp_lib INTERFACE)
            target_include_directories(jsoncpp_lib INTERFACE ${JSONCPP_INCLUDE_DIR})
            target_link_libraries(jsoncpp_lib INTERFACE ${JSONCPP_LIBRARY})
            message(STATUS "使用系统安装的 jsoncpp (find_path/find_library)")
        else()
            message(FATAL_ERROR "未找到 jsoncpp。请安装: Ubuntu/Debian: sudo apt install libjsoncpp-dev; CentOS/RHEL: sudo yum install jsoncpp-devel")
        endif()
    endif()
endif()

# Protobuf：CONFIG（vcpkg）→ MODULE（apt FindProtobuf.cmake）
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
    find_package(Protobuf MODULE QUIET)
endif()
if(NOT Protobuf_FOUND)
    message(FATAL_ERROR "未找到 Protobuf。请安装:\n  Ubuntu/Debian: sudo apt install protobuf-compiler libprotobuf-dev\n  CentOS/RHEL:   sudo yum install protobuf-compiler protobuf-devel\n或运行 autobuild/build.sh 自动安装")
endif()
set(LCZ_PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_envelope.proto")#protoc 编译 → .pb.cc + .pb.h
set(LCZ_PROTOBUF_IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR})
protobuf_generate_cpp(LCZ_PROTO_SRCS LCZ_PROTO_HDRS ${LCZ_PROTO_FILE})
add_library(lcz_rpc_proto STATIC ${LCZ_PROTO_SRCS}) #产物：liblcz_rpc_proto.a
target_link_libraries(lcz_rpc_proto PUBLIC protobuf::libprotobuf)
target_include_directories(lcz_rpc_proto PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>
  $<INSTALL_INTERFACE:include/lyqtRpc>
)

# log_system 需要 {fmt} 12（fmt/std.h 与 basic_format_string::get）。宿主若只有旧版
# 系统 fmt（如 Ubuntu 22.04 的 8.1.1），禁用查找，让 log_system 回退到固定版本源码构建。
if(NOT TARGET fmt::fmt-header-only)
    find_package(fmt 12 CONFIG QUIET)
    if(NOT TARGET fmt::fmt-header-only)
        set(CMAKE_DISABLE_FIND_PACKAGE_fmt TRUE)
    endif()
endif()

# log_system（独立日志库）作为外部依赖在 muduo/ 之前引入：先创建 lcz::log_system，
# dlmuduo 的子目录构建会复用已存在的目标，不再重复引入它自己的 log_system 子模块。
if(NOT TARGET lcz::log_system)
    if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/log_system/CMakeLists.txt")
        message(FATAL_ERROR
            "log_system 子模块未初始化：请运行 git submodule update --init --recursive")
    endif()
    add_subdirectory(log_system)
endif()

# dlmuduo（自有网络库）已作为子目录 vendored 在 muduo/，直接随本工程编译，无需拉取外部子模块。
# 它的 CMakeLists 通过 LCZMUDUO_TOP_LEVEL 识别子目录模式，只构建 lczmuduo 静态库。

# FlatBuffers（SHM 零拷贝序列化适配层）
# 优先使用项目本地安装，其次系统安装
set(_fb_prefix "${CMAKE_CURRENT_SOURCE_DIR}/../flatbuffers_install")

# 两个分支必须这样写，不能写成"先把 _fb_flatc/_fb_inc 赋成本地前缀路径，再在
# if(NOT EXISTS) 里用 find_* 覆盖"：find_program/find_path 遇到已定义为非
# NOTFOUND 的变量会直接跳过搜索，那样回退分支就是死代码。容器里正踩过这个坑——
# Dockerfile 装了 flatbuffers-compiler，但 /src/flatbuffers_install 不存在
# （COPY 只取 rpc/ 与 gateway/，而容器里 rpc 的上一级是 /src 而非仓库根），
# 于是判定"未找到 FlatBuffers"，SHM FlatBuffers 示例被静默跳过，镜像里少 4 个
# *_zc 二进制（33 → 37）。
if(EXISTS "${_fb_prefix}/bin/flatc" AND EXISTS "${_fb_prefix}/include/flatbuffers/flatbuffers.h")
  set(_fb_flatc "${_fb_prefix}/bin/flatc")
  set(_fb_inc  "${_fb_prefix}/include")
else()
  # 回退系统安装
  find_program(_fb_flatc NAMES flatc)
  find_path(_fb_inc NAMES flatbuffers/flatbuffers.h PATHS /usr/include /usr/local/include)
endif()

if(EXISTS "${_fb_flatc}" AND EXISTS "${_fb_inc}")
  set(FLATBUFFERS_COMPILER    "${_fb_flatc}")
  set(FLATBUFFERS_INCLUDE_DIR "${_fb_inc}")
  message(STATUS "FlatBuffers: flatc=${FLATBUFFERS_COMPILER} include=${FLATBUFFERS_INCLUDE_DIR}")
else()
  message(WARNING "未找到 FlatBuffers。SHM 零拷贝示例将跳过编译。\n  安装: sudo apt install flatbuffers-compiler libflatbuffers-dev")
endif()

# FlatBuffers schema 编译
set(FLATBUFFERS_FBS_FILE "${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_message.fbs")
set(FLATBUFFERS_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/flatbuf_generated")
if(EXISTS "${FLATBUFFERS_COMPILER}" AND EXISTS "${FLATBUFFERS_FBS_FILE}")
  file(MAKE_DIRECTORY "${FLATBUFFERS_GEN_DIR}")
  execute_process(
    COMMAND "${FLATBUFFERS_COMPILER}" --cpp --gen-object-api
            -o "${FLATBUFFERS_GEN_DIR}"
            "${FLATBUFFERS_FBS_FILE}"
    RESULT_VARIABLE flatc_result
    OUTPUT_VARIABLE flatc_output
    ERROR_VARIABLE  flatc_error
  )
  if(flatc_result EQUAL 0)
    message(STATUS "FlatBuffers schema 编译成功 → ${FLATBUFFERS_GEN_DIR}")
    # 创建 FlatBuffers 接口库
    add_library(lcz_flatbuf INTERFACE)
    target_include_directories(lcz_flatbuf INTERFACE
      "${FLATBUFFERS_GEN_DIR}"
      "${FLATBUFFERS_INCLUDE_DIR}"
    )
    set(LCZ_HAVE_FLATBUFFERS TRUE)
  else()
    message(WARNING "FlatBuffers schema 编译失败: ${flatc_error}")
    set(LCZ_HAVE_FLATBUFFERS FALSE)
  endif()
else()
  message(STATUS "FlatBuffers 编译器或 schema 不可用，跳过零拷贝示例")
  set(LCZ_HAVE_FLATBUFFERS FALSE)
endif()

# 进入 muduo/（dlmuduo）的 CMakeLists.txt → 创建 lczmuduo (STATIC) → liblczmuduo.a → 回到当前文件
add_subdirectory(muduo)

add_subdirectory(src)
add_library(lyqtRpc::lcz_rpc ALIAS lcz_rpc)
if(_standalone)
    include(cmake/install.cmake)
endif()

# ---- Fuzzing：libFuzzer 驱动 LV 协议解析 ----
if(LCZ_RPC_BUILD_FUZZER)
    if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
        message(FATAL_ERROR "libFuzzer 需要 Clang 编译器（-fsanitize=fuzzer 仅 Clang 支持），当前是 ${CMAKE_CXX_COMPILER_ID}。请用 fuzz preset：cmake --preset fuzz -B build-fuzz")
    endif()
    add_subdirectory(fuzz)
endif()

if(LCZ_RPC_BUILD_EXAMPLES)
  add_subdirectory(example)
endif()

if(LCZ_RPC_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

option(LCZ_RPC_BUILD_GATEWAY "Build API Gateway" ${_standalone})
if(LCZ_RPC_BUILD_GATEWAY)
  add_subdirectory(../gateway ${CMAKE_CURRENT_BINARY_DIR}/gateway)
endif()

