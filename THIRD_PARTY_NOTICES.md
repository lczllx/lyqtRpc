# Third-party notices

The [MIT license](LICENSE) covers lyqtRpc. The following components retain their own terms. The system build uses distribution packages. Exact versions and link modes can differ with vcpkg or a custom toolchain.

| Component | Use in this repository | License / source |
| --- | --- | --- |
| [dlmuduo](https://github.com/lczllx/dlmuduo/tree/1ee4a1d58a50a0f930dff718a51a02cc0ead22e6) | Static network library built from the submodule. Its separate WebBench tool is excluded. | [MIT, Copyright (c) 2024 lczllx](https://github.com/lczllx/dlmuduo/blob/1ee4a1d58a50a0f930dff718a51a02cc0ead22e6/LICENSE) |
| [log_system](https://github.com/lczllx/ly_bifurc-/tree/3a05cdf845581e48e69f29c70e50996b4d6f9484) | Header-only logging library built from the submodule; used by both lyqtRpc and dlmuduo. | [Source repository](https://github.com/lczllx/ly_bifurc-/tree/3a05cdf845581e48e69f29c70e50996b4d6f9484) (no license file at the pinned commit) |
| [Boost](https://www.boost.org/) | Header-only Base64 iterators used by the etcd store | [Boost Software License 1.0](https://www.boost.org/LICENSE_1_0.txt) |
| [Protobuf](https://github.com/protocolbuffers/protobuf) | protoc at build time, generated envelope in a static archive, system libprotobuf at runtime | [BSD-3-Clause and bundled notices](https://github.com/protocolbuffers/protobuf/blob/main/LICENSE) |
| [JsonCpp](https://github.com/open-source-parsers/jsoncpp) | JSON serialization, system shared library | [MIT / public domain terms](https://github.com/open-source-parsers/jsoncpp/blob/master/LICENSE) |
| [curl](https://curl.se/) | System libcurl for etcd HTTP requests | [curl license](https://curl.se/docs/copyright.html) |
| [FlatBuffers](https://github.com/google/flatbuffers) | Optional flatc and headers for SHM paths, used by the quick build and Docker image | [Apache-2.0](https://github.com/google/flatbuffers/blob/master/LICENSE) |
| [GoogleTest](https://github.com/google/googletest) | Test-only static libraries, linked into the test executable in the release ZIP | [BSD-3-Clause](https://github.com/google/googletest/blob/main/LICENSE) |

## Distribution

The binary ZIP contains executables, the project license, this file and a `licenses/` directory with dlmuduo and package notices. System shared libraries are not copied into the ZIP. The Docker image keeps distribution package documentation and includes build-time notices under `/opt/rpc/licenses`. Preserve the applicable notices when redistributing binaries. For a source checkout, initialize the submodules to obtain their sources and licenses.

The vcpkg manifest also lists [Google Benchmark](https://github.com/google/benchmark/blob/main/LICENSE) (Apache-2.0) and [fmt](https://github.com/fmtlib/fmt/blob/master/LICENSE) (MIT). The system release build uses fmt (header-only) through log_system and does not link Google Benchmark. etcd, Prometheus and Grafana run as separate services and are not included in the binary ZIP.
