# Contributing to DataBridge

Contributions are welcome. Discuss significant architecture changes in an issue before implementation.

## Development

Fork the repository, create a focused branch and use the Ubuntu development container described in the README.

Run inside the container:

```sh
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv run --locked pytest
uv build
```

Add regression tests, update documentation and explain limitations in your pull request. Commit dependency changes with the updated lockfile. Never include secrets, private datasets or employer-owned code without authorization.

## Native contributions

Follow [ADR-011](https://github.com/databridge-labs/docs/blob/main/architecture/hybrid-execution.md). Reuse existing Arrow kernels and execution facilities; justify new dependencies and custom algorithms with concrete requirements and benchmarks. Keep UI and orchestration in Python and native execution adapters in C++. Test ownership, sliced and empty batches, nulls, error propagation and backend parity. Run the [native CMake and CTest checks](native/README.md) in addition to Python checks. Do not claim zero-copy or bounded memory without evidence.

## Licensing

Contributions are submitted under Apache-2.0 as described in section 5 of the license. Submit only material you have the right to contribute and preserve applicable third-party notices.

Follow the [Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).
