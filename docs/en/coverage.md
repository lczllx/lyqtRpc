# RPC coverage

From a recursive checkout with the [system packages](../../README.md#build), GoogleTest, FlatBuffers, GCC 13 and gcovr 7.2:

```bash
bash autobuild/coverage.sh
```

The script prints a fresh build directory on each run. Open `report/index.html` there for source annotations. The same directory contains Cobertura XML and a JSON summary. In GitHub Actions, download the **rpc-coverage** artifact from the CI run. Only a successful test and report run uploads the artifact.

Coverage measures instrumented files under `rpc/src/` reached by the test build, including instantiated headers. The gateway, examples, tests, generated code, dependencies and headers never compiled into the test build are outside the denominator. GCC updates counters atomically for threaded tests. Use the same compiler, gcovr version and test selection for comparisons. An empty report fails the job. No coverage percentage is assumed.

## Static checks

The instrumented build treats missing returns and mismatched allocation and deallocation diagnostics as errors. CI also runs ShellCheck at error severity on the build, packaging, coverage, soak and matrix entry points. These checks run alongside the existing sanitizer and fuzz jobs.
