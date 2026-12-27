# Contributing to lyqtRpc

Use [Issues](https://github.com/lczllx/lyqtRpc/issues) for reproducible bugs and feature proposals. For vulnerabilities, follow [SECURITY.md](SECURITY.md).

## Build and test

Start from `main` on Linux. Install the [system dependencies](README.md#build), including GoogleTest and FlatBuffers for the full test suite. Use a C++20 compiler and CMake 3.21 or newer for presets.

```bash
git submodule update --init --recursive
cd rpc
cmake --preset system -B build -DLCZ_RPC_BUILD_TESTS=ON -DLCZ_RPC_BUILD_EXAMPLES=ON
cmake --build build -j2
./build/bin/lcz_rpc_unit_tests
```

Run the tests on a host with loopback, Unix sockets and writable `/dev/shm`. For a focused run, append e.g. `--gtest_filter='ShmChannelTest.*'`. A filtered run can miss regressions in other transports.

## Pull requests

- Keep changes focused. Follow the surrounding C++ and CMake style and explain changes in a short subject such as `fix(shm): reclaim sessions on disconnect`.
- Include a regression test for a fix. Describe the observable change, rationale, implementation, commands run and any untested paths.
- Keep both READMEs in sync for user-facing changes. Add release notes under [Unreleased](CHANGELOG.md#unreleased).
- For performance claims include the commit, build flags, machine, workload, raw runs and aggregation method. See the [SHM matrix](docs/benchmark/shm-matrix.md).
- Run `git diff --check` and review the staged diff. Leave generated builds, logs and local credentials out of the PR.
