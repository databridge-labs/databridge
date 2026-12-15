# DataBridge

**A configuration-driven data integration platform.**

Connect heterogeneous data sources, transform records, validate data quality, and deliver reliable datasets through a common execution engine.

[Documentation](https://github.com/databridge-labs/docs) · [Architecture](https://github.com/databridge-labs/docs/blob/main/architecture/system-design.md) · [Roadmap](https://github.com/databridge-labs/docs/blob/main/project/roadmap.md) · [Issues](https://github.com/databridge-labs/databridge/issues)

[![CI](https://github.com/databridge-labs/databridge/actions/workflows/ci.yml/badge.svg)](https://github.com/databridge-labs/databridge/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB)
![Development environment](https://img.shields.io/badge/Ubuntu-24.04-E95420)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-early%20development-lightgrey)

> DataBridge is under active development. The current foundation provides a Python package, CLI, YAML configuration validation, containerized workspace and automated checks. Read-only SQLite extraction into Arrow batches is implemented. End-to-end pipeline execution is not yet available. C++20 native execution is the approved direction; native data processing and Python bindings are not implemented yet.

## Overview

Data integration often starts with a collection of one-off scripts for querying databases, joining datasets and exporting reports. As these workflows grow, inconsistent schemas, duplicated logic and insufficient validation make them difficult to maintain.

DataBridge aims to provide a reusable, vendor-neutral alternative: declarative pipelines, extensible connectors, columnar processing and explicit quality checks, without requiring a distributed computing platform or a hosted service.

### Design principles

- **Portable:** develop in a consistent Linux container; retain native Python distribution as a goal.
- **Extensible:** isolate source and destination implementations behind common contracts.
- **Declarative:** describe pipelines using validated configuration rather than bespoke orchestration scripts.
- **Reliable:** make validation failures explicit and publish outputs safely.
- **Local-first:** avoid mandatory external services and keep credentials outside source control.

## Architecture

The following diagram describes the target architecture, not the currently implemented feature set.

```mermaid
flowchart LR
    subgraph Interfaces
        CLI[CLI]
        SDK[Python SDK]
        UI[Operations console]
    end
    CLI --> Control
    SDK --> Control
    UI --> Control
    Control[Configuration and orchestration] --> Extract
    subgraph Engine[DataBridge engine]
        Extract[Extract] --> Arrow[Arrow batches]
        Arrow --> Transform[Transform]
        Transform --> Validate[Validate]
        Validate --> Load[Load]
    end
    Sources[(Sources)] --> Extract
    Load --> Destinations[(Destinations)]
    Control -.-> Metadata[(Run metadata)]
    Validate -.-> Metadata
```

| Layer | Technology | Status |
| --- | --- | --- |
| Control plane | Python 3.12 | Available |
| Native execution | C++20, CMake, Ninja | Initial build scaffold |
| Interoperability | pybind11, Arrow C Data Interface | Planned |
| CLI | Typer | Initial commands |
| Configuration | Pydantic, PyYAML | Initial SQLite-to-CSV schema |
| Data processing | Apache Arrow C++, Acero; existing PyArrow and Polars | Native processing planned |
| Connectivity | SQLite; SQLAlchemy and additional drivers | SQLite extraction available |
| Metadata | SQLite | Planned |
| Operations console | Streamlit | Planned |
| Development | Ubuntu 24.04, Docker Compose, uv | Available |

See [native engine design](native/README.md) for the migration boundary and build instructions.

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
uv sync
uv run databridge version
uv run databridge --help
```

Validate the example pipeline without connecting to a database:

```sh
uv run databridge validate examples/pipelines/sqlite-to-csv.yaml
```

The initial configuration schema supports a single SQLite source and CSV destination. Execution is not implemented yet. Environment references use `${VARIABLE}` in string values.

The version command currently reports `0.1.0`. Exit with `exit` when finished.

The repository is mounted at `/workspace`. The Python environment is retained in a named Docker volume at `/opt/venv`, so removing an interactive container does not remove the source tree or dependency volume.

### VS Code Dev Containers

Open the cloned folder in VS Code, install the [Dev Containers extension](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers), and select **Dev Containers: Reopen in Container** from the command palette. The workspace configuration provisions the development environment and runs dependency synchronization.

### Native development

For contributors with Python 3.12 and [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync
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

The initial foundation was verified locally using Docker on Windows: both CLI tests passed, as did linting, formatting, strict type checking and source/wheel builds. Package artifacts are generated in `dist/`.

To run a single command directly from the host:

```sh
docker compose run --rm databridge uv run pytest
```

To update an existing checkout, exit the interactive container, review local changes and run:

```sh
git status
git pull --ff-only origin main
docker compose build
docker compose run --rm databridge uv sync
```

Rebuild when the Dockerfile changes. Resolve local changes or diverged history before pulling. Commit intentional dependency changes together with the generated `uv.lock`; use `uv sync --locked` once a current lockfile is tracked.

## Project layout

```text
databridge/
├── .devcontainer/             # VS Code container configuration
├── .github/workflows/        # Continuous integration
├── src/databridge/           # Python package
│   ├── __init__.py
│   ├── __main__.py
│   ├── cli.py
│   ├── exceptions.py
│   └── py.typed
├── tests/unit/               # Unit tests
├── compose.yaml              # Development services
├── Dockerfile                # Ubuntu development image
├── pyproject.toml            # Package and tool configuration
└── README.md
```

Additional engine modules will be introduced as their functionality is implemented.

## Roadmap

| Milestone | Scope |
| --- | --- |
| Foundation | Container workspace, Python package, CLI, CI |
| First pipeline | SQLite source, Arrow batches, validation, atomic CSV export |
| Core integration | PostgreSQL, MySQL, ClickHouse, Excel |
| Data processing | Multi-source joins, transformations, quality rules, Parquet |
| Advanced execution | Incremental extraction, checkpoints, scheduling and recovery |
| Operations | Streamlit console, execution history, additional connectors and plugins |

See the [project roadmap](https://github.com/databridge-labs/docs/blob/main/project/roadmap.md) for the broader release plan. Milestones are targets, not release commitments.

## Troubleshooting

| Symptom | Action |
| --- | --- |
| Docker daemon unavailable | Start Docker Desktop or Docker Engine. |
| Zsh first-run prompt | Rebuild the image; on an older image, select 0 to continue. |
| EXE002 on mounted Python modules | Pull the current Ruff configuration, which accounts for bind-mount executable bits. |
| Dependency mismatch | Run `uv sync` inside the container. |
| Workspace permission errors | Check host ownership and Docker file sharing; avoid running as root as a blanket fix. |

## Contributing

Read the [architecture and development documentation](https://github.com/databridge-labs/docs) before proposing structural changes. Keep changes focused, add regression tests, run the development checks and document new behavior or limitations.

Report reproducible defects through [GitHub Issues](https://github.com/databridge-labs/databridge/issues). Do not include credentials, private datasets or sensitive logs in issues or commits.

## Security and licensing

Use environment variables for credentials and least-privilege database accounts. Never commit proprietary source code, customer data or secrets.

DataBridge is licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE), [Contributing](CONTRIBUTING.md), [Code of Conduct](CODE_OF_CONDUCT.md) and [Security Policy](SECURITY.md).

---

Maintained by [DataBridge Labs](https://github.com/databridge-labs).
