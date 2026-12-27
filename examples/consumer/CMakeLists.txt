cmake_minimum_required(VERSION 3.16)
project(consumer LANGUAGES CXX)

if(LYQTRPC_SOURCE_DIR)
    add_subdirectory("${LYQTRPC_SOURCE_DIR}/rpc" lyqtRpc)
else()
    find_package(lyqtRpc CONFIG REQUIRED)
endif()

foreach(app IN ITEMS client server)
    add_executable(${app} ${app}.cc)
    target_link_libraries(${app} PRIVATE lyqtRpc::lcz_rpc)
endforeach()
