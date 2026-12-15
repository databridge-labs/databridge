# Native execution engine

Accepted architectural direction: C++20 execution with a Python control plane.

Python retains configuration, connectors, orchestration, destinations, metadata, CLI and Streamlit. Native execution will handle performance-sensitive batch operations, validation and resource management using Apache Arrow C++ and, where appropriate, Acero. Python bindings are planned using pybind11 and the Arrow C Data Interface. Ownership and lifetime contracts must be tested before exchanging buffers; zero-copy is a goal, not a guarantee.

The existing Python extraction interface remains supported. Do not replace existing working functionality until equivalent behavior is tested. Retain Polars where it provides useful existing capabilities. Evaluate vcpkg and wheel packaging before introducing native dependencies.

## Current status

This is a standalone C++ library build scaffold and smoke test only. It does not process data or expose Python bindings.

## Build inside the Ubuntu development container

```sh
cmake -S native -B build-native -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build-native
ctest --test-dir build-native --output-on-failure
```

## Migration sequence

1. Verify the native toolchain and existing Python regression tests.
2. Pin compatible Arrow C++ and PyArrow versions and establish binding ownership contracts.
3. Implement and test one native Arrow batch operation, including nulls and empty batches.
4. Integrate that operation into the SQLite-to-CSV vertical slice.
5. Benchmark against existing PyArrow/Polars operations before adding custom kernels.
6. Add native packaging, sanitizers and platform CI before distribution.
