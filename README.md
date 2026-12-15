<div align="center">
  <img src="https://avatars.githubusercontent.com/u/361218886?v=4" alt="DataBridge logo" width="144" />
  <h1>DataBridge</h1>
  <p><strong>Open-source data integration engine</strong></p>
  <p>Declarative pipelines. Columnar execution. Explicit data quality.</p>
  <p>
    <a href="https://github.com/databridge-labs/databridge/actions/workflows/ci.yml"><img src="https://github.com/databridge-labs/databridge/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="Apache 2.0" /></a>
    <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12" />
    <img src="https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white" alt="C++20" />
    <img src="https://img.shields.io/badge/status-early%20development-lightgrey" alt="Early development" />
  </p>
  <p>
    <a href="https://github.com/databridge-labs/docs">Documentation</a> ·
    <a href="#getting-started">Getting started</a> ·
    <a href="#architecture">Architecture</a> ·
    <a href="#roadmap">Roadmap</a> ·
    <a href="https://github.com/databridge-labs/databridge/issues">Issues</a>
  </p>
</div>

---

DataBridge is a data integration engine designed to connect heterogeneous sources, transform columnar data, enforce quality rules and deliver reliable datasets through declarative pipelines.

It combines a Python control plane with a developing C++ execution layer built around the Apache Arrow ecosystem. DataBridge is designed for local and self-hosted workloads without requiring a distributed cluster or a hosted service.

> [!IMPORTANT]
> DataBridge is in early development. Configuration, SQLite extraction, Arrow batch interoperability, completeness checks, streaming validation, projection and renaming have passed CI. The complete pipeline runner, atomic CSV destination and Arrow C++/Acero integration are not yet available. APIs and configuration contracts may change.

## Why DataBridge?

Data integration should not require a new collection of one-off scripts for every dataset. DataBridge aims to provide a common foundation for repeatable, observable and extensible data workflows.

| Principle | Design |
| --- | --- |
| Declarative pipelines | Validated YAML configuration rather than bespoke orchestration scripts |
| Columnar processing | Apache Arrow record batches as the common interchange format |
| Hybrid execution | Python orchestration with native execution adapters |
| Explicit quality | Schema consistency and completeness checks, with broader rules planned |
| Reliable delivery | Staged publication and explicit failure semantics, under development |
| Extensibility | Connector contracts and a planned plugin ecosystem |
| Local-first | No mandatory external control plane or cloud service |

## Capabilities

| Capability | Availability |
| --- | --- |
| YAML configuration and environment references | Implemented |
| SQLite extraction with parameterized queries | Implemented |
| Streaming Arrow record batches | Implemented |
| Column projection and renaming | Implemented |
| Schema consistency and required-column validation | Implemented |
| Native Arrow batch interoperability and completeness | Experimental |
| Atomic CSV destination and pipeline run command | Planned |
| Arrow C++ Compute, Acero and pybind11 | Planned |
| Additional connectors, scheduling, SDK and console | Planned |

## Pipeline configuration

Pipelines describe the source, destination and execution settings in a single configuration file. The following example is based on the repository's SQLite-to-CSV configuration:

```yaml
version: 1
pipeline:
  name: customers
source:
  type: sqlite
  path: input/example.db
  query: SELECT id, name FROM customers WHERE id >= :minimum_id
  parameters:
    minimum_id: 1
destination:
  type: csv
  path: output/customers.csv
  mode: error
execution:
  batch_size: 50000
transformations:
  select: [id, name]
  rename:
    id: customer_id
quality:
  required_columns: [customer_id, name]
  backend: pyarrow
```

The configuration can be validated today. Running the complete pipeline and publishing the CSV are future capabilities; the example does not imply that a run command exists.

## Architecture

The following diagram describes the target architecture, not the currently implemented feature set.

```mermaid
flowchart TD
    UI[CLI / SDK / Streamlit] --> P[Python control plane]
    P --> S[Source connectors / pushdown]
    S --> B[Arrow batches]
    B --> N[Native execution adapter]
    P --> N
    N --> A[Arrow Compute / Acero]
    A --> Q[Quality gates]
    Q --> D[Staged destination]
    D --> C[Commit or rollback]
    C --> M[Python metadata / checkpoints]
```

| Layer | Responsibility and reused technology | Status |
| --- | --- | --- |
| Python 3.12 | Configuration, connectors, orchestration, metadata, CLI and dashboard | Partial |
| C++20 | Native execution adapters, quality compute, resource policies | Scaffold and experimental completeness |
| Arrow interchange | PyArrow, Arrow C Data / Stream interfaces | Batch capsule bridge verified; stream planned |
| Native compute | Arrow C++ Compute and Acero | Planned |
| Bindings | pybind11 | Planned; current CPython extension |
| Additional processing | Selective Polars, optional DuckDB | Planned backend integration |
| Connectivity | sqlite3, SQLAlchemy, vendor drivers / ADBC | SQLite extraction verified |
| Destinations | Arrow CSV / IPC / Parquet, database drivers | Planned |
| Interfaces | Typer, Python SDK, native Streamlit | Initial CLI; SDK and dashboard planned |
| Build and tests | Ubuntu, Docker, uv, Hatchling, CMake, Ninja, pytest, CTest | Available |

DataBridge owns pipeline contracts, integration, validation policies, reliability and observability. Existing libraries own compute algorithms, memory allocation, file formats and wire protocols. Do not introduce redundant kernels or mandatory additional backends without evidence.

See [ADR-011 and the complete hybrid architecture](https://github.com/databridge-labs/docs/blob/main/architecture/hybrid-execution.md) and [native development](native/README.md).

## Getting started

### Prerequisites

Install [Git](https://git-scm.com/) and [Docker](https://docs.docker.com/get-docker/) with Docker Compose. On Windows, use Docker Desktop in Linux container mode. On Fedora and other Linux distributions, Docker Engine with the Compose plugin is sufficient. Host Python is not required.

Verify Docker from your host terminal:

```sh
docker version
docker compose version
```

### Container development (recommended)

Clone the repository and build the development image from PowerShell, Bash or Zsh:

```sh
git clone https://github.com/databridge-labs/databridge.git
cd databridge
docker compose build
docker compose run --rm databridge
```

The final command opens an Ubuntu Zsh session. Run the following **inside the container**:

```sh
uv sync --locked
uv run databridge version
uv run databridge --help
```

Validate the example pipeline without connecting to a database:

```sh
uv run databridge validate examples/pipelines/sqlite-to-csv.yaml
```

The configuration supports a single SQLite source, CSV destination, optional projection/renaming and required-column quality checks. The stages are implemented independently; end-to-end execution is not yet available. Environment references use `${VARIABLE}` in string values.

The version command currently reports `0.1.0`. Exit with `exit` when finished.

The repository is mounted at `/workspace`. The Python environment is retained in a named Docker volume at `/opt/venv`, so removing an interactive container does not remove the source tree or dependency volume.

### VS Code Dev Containers

Open the cloned folder in VS Code, install the [Dev Containers extension](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers), and select **Dev Containers: Reopen in Container** from the command palette. The workspace configuration provisions the development environment and runs dependency synchronization.

### Native development

For contributors with Python 3.12 and [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync --locked
uv run databridge --help
```

Native development is optional. Full cross-platform compatibility has not yet been verified.

## Development workflow

Run these checks inside the development container:

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
uv build
```

Python and native checks passed in [CI for the transformation commit](https://github.com/databridge-labs/databridge/actions/runs/49575067745). Package artifacts are generated in `dist/`; these do not yet include the experimental native extension. Run the native build and CTest commands in [native/README.md](native/README.md) as well.

To run a single command directly from the host:

```sh
docker compose run --rm databridge uv run pytest
```

To update an existing checkout, exit the interactive container, review local changes and run:

```sh
git status
git pull --ff-only origin main
docker compose build
docker compose run --rm databridge uv sync --locked
```

Rebuild when the Dockerfile changes. Resolve local changes or diverged history before pulling. Commit intentional dependency changes together with the generated `uv.lock`; use `uv sync --locked` for the tracked lockfile.

## Project layout

```text
databridge/
├── .devcontainer/
├── .github/workflows/
├── src/databridge/
│   ├── cli.py
│   ├── config.py
│   ├── connectors/
│   ├── engine/             # extraction, transformation, validation
│   ├── quality/
│   ├── monitoring/
│   └── security/
├── native/
│   ├── include/databridge/
│   ├── src/
│   ├── tests/
│   ├── CMakeLists.txt
│   └── README.md
├── tests/
├── examples/pipelines/
├── compose.yaml
├── Dockerfile
├── pyproject.toml
├── uv.lock
└── README.md
```

## Roadmap

| Milestone | Scope |
| --- | --- |
| Native foundation | Compatible Arrow C++ linking, pybind11, ownership and packaging strategy |
| First pipeline | SQLite, transformations, validation, atomic CSV, run command |
| Initial console | Streamlit configuration, execution and results |
| Advanced processing | Acero, filtering, safe casts, aggregation, joins and quality |
| Connectivity | PostgreSQL, MySQL, ClickHouse, file and cloud adapters |
| Reliability | Metadata, incremental extraction, checkpoints, scheduling and recovery |
| Production readiness | Plugins, benchmarks, sanitizers, cross-platform wheels and security |

See the [project roadmap](https://github.com/databridge-labs/docs/blob/main/project/roadmap.md). Milestones are targets, not release commitments.

## Troubleshooting

<details>
<summary>Common development environment issues</summary>

| Symptom | Action |
| --- | --- |
| Docker daemon unavailable | Start Docker Desktop or Docker Engine. |
| Zsh first-run prompt | Rebuild the image; on an older image, select 0 to continue. |
| EXE002 on mounted Python modules | Pull the current Ruff configuration, which accounts for bind-mount executable bits. |
| Dependency mismatch | Run `uv sync` inside the container. |
| Workspace permission errors | Check host ownership and Docker file sharing; avoid running as root as a blanket fix. |

</details>

## Contributing

Read the [architecture and development documentation](https://github.com/databridge-labs/docs) before proposing structural changes. Keep changes focused, add regression tests, run the development checks and document new behavior or limitations.

Report reproducible defects through [GitHub Issues](https://github.com/databridge-labs/databridge/issues). Do not include credentials, private datasets or sensitive logs in issues or commits.

## Security and licensing

Use environment variables for credentials and least-privilege database accounts. Never commit proprietary source code, customer data or secrets.

DataBridge is licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE), [Contributing](CONTRIBUTING.md), [Code of Conduct](CODE_OF_CONDUCT.md) and [Security Policy](SECURITY.md).

---

Maintained by [DataBridge Labs](https://github.com/databridge-labs).
