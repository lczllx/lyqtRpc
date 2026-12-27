# Changelog

## [Unreleased]

- Raised the C++ language requirement from C++17 to C++20.
- Added consistent hashing, request retries with exponential backoff, and tracing spans.
- Added direct FlatBuffers writes to the SHM ring via `send_flat()`, with a heap fallback.
- Fixed SHM session cleanup on disconnect, connection lifetime races, and server shutdown ordering.
- Added SHM concurrency and soak tests and server-side benchmark counters.
- Added the MIT license and release notices. Aligned the build metrics and vcpkg manifest with v0.6.0.

## [v0.6.0] - 2026-08-13

- Added CMake presets for system packages and vcpkg.
- Added ASan/UBSan builds and a libFuzzer target for the LV protocol, with CI checks.
- Fixed a reference cycle that kept SHM client connections alive.
- Hardened JSON parsing and LV frame length validation.

## [v0.5.0] - 2026-08-06

- Added shared-memory RPC with eventfd notifications and zero-copy support for Protobuf and FlatBuffers.
- Added Prometheus metrics, build information, and a Grafana dashboard.
- Added the HTTP-to-RPC gateway and improved Docker Compose health checks.

[Unreleased]: https://github.com/lczllx/lyqtRpc/compare/v0.6.0...main
[v0.6.0]: https://github.com/lczllx/lyqtRpc/releases/tag/v0.6.0
[v0.5.0]: https://github.com/lczllx/lyqtRpc/releases/tag/v0.5.0
