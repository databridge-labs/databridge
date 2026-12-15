# DataBridge

**Connect. Transform. Deliver.**

DataBridge is a cloud-agnostic, configuration-driven data integration project designed to connect data sources, transform records, enforce data quality and deliver reliable outputs.

> **Status: v0.1.0 development foundation.** The CLI, development container and package build have been verified locally on Windows using Docker. The ETL engine is not yet implemented.

## Architecture

```mermaid
flowchart LR
    A[Sources] --> B[Arrow batches]
    B --> C[Transformations]
    C --> D[Quality checks]
    D --> E[Destinations]
```

The diagram represents the target architecture. The first planned pipeline is SQLite → Arrow → validation → CSV.

## Technology stack

| Component | Technology |
| --- | --- |
| Development environment | Ubuntu 24.04 LTS, Docker Compose, Zsh |
| Runtime | Python 3.12 |
| Dependencies | uv |
| Packaging | Hatchling |
| CLI | Typer |
| Planned processing | Polars, PyArrow |
| Planned configuration | Pydantic, PyYAML |
| Planned connectivity | SQLAlchemy and native drivers |
| Quality tooling | Ruff, mypy, pytest |
| CI | GitHub Actions |

## Quick start

### 1. Prerequisites

- Git.
- Docker Desktop with Linux containers on Windows or macOS, or Docker Engine with the Compose plugin on Linux (including Fedora).
- VS Code and the Dev Containers extension are optional.

Start Docker and verify it from your host terminal (PowerShell, Bash or Zsh):

```sh
docker version
docker compose version
```

You do not need Python or uv installed on the host for container-based development.

### 2. Clone and build

Run on the host:

```sh
git clone https://github.com/databridge-labs/databridge.git
cd databridge
docker compose build
```

### 3. Enter the Ubuntu container

```sh
docker compose run --rm databridge
```

The shell prompt will change to the container's Zsh prompt. The repository is mounted at `/workspace`; the Python environment is stored in a named Docker volume at `/opt/venv`.

### 4. Install dependencies and run

Run **inside the container**:

```sh
uv sync
uv run databridge version
uv run databridge --help
```

Expected version: `0.1.0`. The CLI currently exposes the `version` command and help; pipeline execution is not available yet.

### 5. Verify the development environment

Inside the container:

```sh
cat /etc/os-release
python3 --version
uv --version
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
uv build
```

The initial local verification passed two unit tests, linting, formatting, strict type checking and package building. Build artifacts are written to `dist/`.

### 6. Exit

```sh
exit
```

The disposable container is removed automatically. Your source files remain on the host, and the named dependency volume is retained.

## Run commands without entering the container

From the host repository directory:

```sh
docker compose run --rm databridge uv sync
docker compose run --rm databridge uv run databridge version
docker compose run --rm databridge uv run pytest
docker compose run --rm databridge uv build
```

## VS Code development

Open the cloned folder in VS Code, install the Dev Containers extension, and select **Dev Containers: Reopen in Container** from the command palette. The configuration installs Python and Ruff editor extensions and runs `uv sync` after creation.

## Update your workspace

Exit any running interactive container before updating the repository. On the host, review local changes and pull:

```sh
git status
git pull --ff-only origin main
docker compose build
docker compose run --rm databridge uv sync
```

Rebuild when the Dockerfile changes. If Git reports local changes or diverged history, resolve those before pulling; do not discard your work.

## Dependency reproducibility

`uv sync` creates or updates `uv.lock`. Commit the generated lockfile when intentionally changing dependencies. Once it is tracked and current, use `uv sync --locked` for reproducible installs. CI should enforce locked installs after the lockfile is committed.

## Native development (optional)

With Python 3.12 and uv installed locally:

```sh
uv sync
uv run databridge --help
uv run pytest
```

Container development is the standard workflow. Native compatibility on all supported operating systems has not yet been verified.

## Troubleshooting

| Problem | Resolution |
| --- | --- |
| Docker daemon unavailable | Start Docker Desktop or Docker Engine. |
| Zsh first-run prompt | Press 0 if using an old image; rebuild to use the initialized startup file. |
| EXE002 on mounted Python files | Pull the latest configuration; source and test modules have a targeted exception for bind-mount permissions. |
| Dependencies out of date | Run `uv sync` inside the container. |
| Permission denied on mounted files | Check host ownership and Docker file sharing; do not switch to root as a blanket workaround. |

## Repository layout

```text
databridge/
├── .devcontainer/devcontainer.json
├── .github/workflows/ci.yml
├── src/databridge/
│   ├── __init__.py
│   ├── __main__.py
│   ├── cli.py
│   ├── exceptions.py
│   └── py.typed
├── tests/unit/test_cli.py
├── .dockerignore
├── .env.example
├── .gitignore
├── .python-version
├── compose.yaml
├── Dockerfile
├── pyproject.toml
└── README.md
```

## Roadmap

- [x] Ubuntu development container and initial Python package
- [x] CLI smoke tests and local package build
- [ ] Configuration models, YAML loader and secret resolution
- [ ] Connector interfaces and SQLite source
- [ ] Arrow extraction and quality validation
- [ ] Atomic CSV destination and end-to-end execution
- [ ] Additional databases, transformations and destinations
- [ ] Incremental execution, operations console and scheduling

## Documentation and contributing

See the [DataBridge documentation repository](https://github.com/databridge-labs/docs) for architecture, requirements and the roadmap. Keep changes focused, add tests, run the verification commands above and document limitations.

Never commit credentials, private datasets or proprietary code. Use environment variables for secrets. License selection and ownership review remain pending; public visibility alone does not grant an open-source license.
