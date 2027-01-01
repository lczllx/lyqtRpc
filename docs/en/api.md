# C++ API and package integration

This guide covers the current Linux source tree. Start with a recursive checkout and the [system dependencies](../../README.md#build). Use a C++20 compiler. The standalone build needs Boost headers, protoc and the Protobuf development files, JsonCpp, libcurl, {fmt} 12 and threads. If {fmt} 12 is not installed, the build downloads and builds fmt 12.2.0 from source. Install the matching development packages on the consumer machine too. The SDK does not bundle system libraries.

## Install and consume

From the repository root:

```bash
cmake -S rpc -B rpc/build-sdk -DCMAKE_BUILD_TYPE=Release \
  -DLCZ_RPC_BUILD_EXAMPLES=OFF -DLCZ_RPC_BUILD_GATEWAY=OFF
cmake --build rpc/build-sdk -j2
cmake --install rpc/build-sdk --prefix "$PWD/rpc/build-sdk/prefix"
cmake -S examples/consumer -B rpc/build-app \
  -DCMAKE_PREFIX_PATH="$PWD/rpc/build-sdk/prefix"
cmake --build rpc/build-app -j2
```

Run `rpc/build-app/server` and then `rpc/build-app/client` in separate terminals on a trusted test host. The client connects to 127.0.0.1:18879 and checks that the response is 42. No registry is required. Stop the server after the test.

In an external CMake project with an existing executable target:

```cmake
find_package(lyqtRpc CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE lyqtRpc::lcz_rpc)
```

The target supplies C++20, include paths, static archives and transitive links. Use a JsonCpp installation with a CMake config package. The Protobuf envelope header is generated at build time. Install flatc and matching FlatBuffers headers before configuring to generate the optional SHM header. Keep matching FlatBuffers headers on the consumer include path when using those APIs.

## Build from source inside another project

Replace the `find_package` line with `add_subdirectory(path/to/lyqtRpc/rpc lyqtRpc)`. Initialize the `rpc/muduo` and `rpc/log_system` submodules first (`git submodule update --init --recursive`). Examples and the HTTP gateway default to off in this mode. The same target is available. [The example](../../examples/consumer/CMakeLists.txt) accepts `-DLYQTRPC_SOURCE_DIR=/absolute/path/to/lyqtRpc`. Run `bash autobuild/test_consumer.sh` to check both modes outside the source tree.

## API reference

Names below are relative to `lcz_rpc`. See the [server](../../examples/consumer/server.cc) and [client](../../examples/consumer/client.cc) for a complete JSON round trip.

| Entry point | Contract |
| --- | --- |
| [server::ServiceFactory](../../rpc/src/server/rpc_router.hpp) | Set the method name, named parameters with `setParamdescribe`, return type and callback. The callback reads a `const Json::Value &` and writes the result through `Json::Value &`. Pass `build()` to `registerMethod`. |
| [server::RpcServer](../../rpc/src/server/rpc_server.hpp) | Construct with a provider address. For discovery, pass `true` and a registry address as the next two arguments. Register methods before calling the blocking `start()`. The provider address is advertised for discovery. Do not rely on its host field to restrict listening interfaces. |
| [client::RpcClient](../../rpc/src/client/rpc_client.hpp) | Construct with `(false, host, port)` for a direct connection or `(true, host, port)` for a registry. Check the boolean from `call(method, params, result[, key])` before using the synchronous result. Future and callback overloads accept mutable parameters. A successful submission does not guarantee a successful remote response. |
| `registerProtoHandler<Req, Resp>` and `call_proto(method, req, &resp[, timeout, key])` | Use matching generated message types on both ends. The handler receives a connection, a const request reference and a response pointer. The default timeout argument is five seconds. Retries can extend elapsed time. Use idempotent operations when enabling retries. |
| [ShmClientZc::send_flat](../../rpc/src/client/shm_client_zc.hpp) | Sends an ID, method, trace ID, span ID and a byte span. Check the boolean for send failure. A successful send may use a heap fallback. Copy borrowed ring data before retaining it beyond the callback. |

## Compatibility

- [rpc/vcpkg.json](../../rpc/vcpkg.json) supplies the project and build-info version. The current value tracks the latest published release. Record the commit separately for unreleased work. The CMake version file accepts exact version matches only.
- The published v0.6.0 tag predates the C++20 migration and these package targets. A matching version string alone cannot identify a source revision or guarantee ABI compatibility.
- Rebuild consumers and static libraries together after compiler, standard library, schema or dependency changes. Keep protoc and libprotobuf compatible. No cross-version wire or SHM layout guarantee is made. Upgrade SHM peers together and recreate their segments after shutdown.
- The gateway and example binaries are separate build targets. The SDK exports the RPC library, not a gateway package.
