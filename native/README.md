# Native execution engine

Accepted architectural direction: C++20 execution with a Python control plane.

Python retains configuration, connectors, orchestration, destination policies and database loading, metadata, CLI and Streamlit. Native file serialization will reuse Arrow writers. Native execution will handle performance-sensitive batch operations, validation and resource management using Apache Arrow C++ and, where appropriate, Acero. Python bindings are planned using pybind11 and the Arrow C Data Interface. Ownership and lifetime contracts must be tested before exchanging buffers; zero-copy is a goal, not a guarantee.

The existing Python extraction interface remains supported. Do not replace existing working functionality until equivalent behavior is tested. Retain Polars where it provides useful existing capabilities. Evaluate vcpkg and wheel packaging before introducing native dependencies.

## Current status

The standalone library and smoke test are joined by an optional development-only CPython extension that inspects Arrow C Data Interface batch dimensions. It borrows exported capsules for the duration of a call, leaving release to the capsule owner. No data buffers are copied or retained. This is an interoperability probe with an experimental completeness primitive, not a full processing engine. Full Arrow C++ compute, pybind11 and wheel integration remain planned. The probe uses the ABI header from the existing locked PyArrow installation, avoiding a second Arrow runtime.

## Build inside the Ubuntu development container

```sh
uv sync --locked
cmake -S native -B build-native -G Ninja -DCMAKE_BUILD_TYPE=Release -DDATABRIDGE_ARROW=ON -DPython3_EXECUTABLE=/opt/venv/bin/python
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

## Native completeness primitive

The development extension exposes `column_null_counts(batch)` for trusted PyArrow RecordBatch exporters. It returns top-level null counts in column order, uses Arrow metadata when available and scans the validity bitmap when the count is unknown. Null arrays and sliced children are supported. Dictionary, union and run-end encoded columns are rejected explicitly; nested child nulls are not recursively counted. No raw pointers survive the call. This is wired into the standalone streaming validator via the Python quality API, but not an end-to-end pipeline or packaged wheels.

The Python quality API now exposes `check_completeness(batch, required_columns, native=True)` for explicit native execution. The default PyArrow backend remains available; requesting native execution never silently falls back. The development CTest verifies backend parity. Full pipeline integration and native packaging remain pending.

Streaming validation is available through `databridge.engine.validator.validate_batches`. Pipeline configuration accepts optional `quality.required_columns` and `quality.backend` (`pyarrow` or `native`). Schema drift and missing or null required columns fail explicitly. Consumers must stage output until all batches pass; destination orchestration is not yet implemented.

The transformation stage supports metadata-only Arrow projection and renaming through `transform_batches`. Configuration uses `transformations.select` (optional ordered list) and `transformations.rename` (mapping applied after selection). Existing Arrow buffers are reused; custom C++ kernels are unnecessary for these operations. Quality checks should run after transformations.

## Reuse and dependency policy

Follow [ADR-011](https://github.com/databridge-labs/docs/blob/main/architecture/hybrid-execution.md). Prefer Arrow Compute and Acero, existing memory pools and executors, and Arrow file writers. Replace experimental null counting with Arrow functionality when linked integration is ready. Use Polars selectively and DuckDB only for justified SQL workloads. Dependency acquisition (including vcpkg), pybind11 and scikit-build-core remain subject to compatibility tests. No custom general-purpose query engine, allocator or thread pool is planned. The transformation commit passed [CI](https://github.com/databridge-labs/databridge/actions/runs/49575067745); no benchmark or production readiness claim.
