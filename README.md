<div align="center">
  <img src="https://avatars.githubusercontent.com/u/361218886?v=4" alt="DataBridge logo" width="144" />
  <h1>DataBridge</h1>
  <p><strong>Open-source data integration engine</strong></p>
  <p>Data pipelines. Built as code.</p>
  <p>
    <a href="https://github.com/databridge-labs/databridge/actions/workflows/ci.yml"><img src="https://github.com/databridge-labs/databridge/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="Apache 2.0" /></a>
    <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12" />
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

DataBridge is implemented in Python and uses PyArrow for columnar processing. Existing optimized libraries provide computation without custom native extensions. DataBridge is designed for local and self-hosted workloads without requiring a distributed cluster or a hosted service.

> [!IMPORTANT]
> DataBridge is in early development. SQLite to CSV or Parquet execution, the CLI and Python SDK are available. ClickHouse is experimental and requires an optional driver; it is tested against a ClickHouse 26.12 server with synthetic data. PostgreSQL is experimental too, with live tests against a PostgreSQL server. Other connectors and managed execution are planned. APIs may change.

## Why DataBridge?

Data integration should not require a new collection of one-off scripts for every dataset. DataBridge aims to provide a common foundation for repeatable, observable and extensible data workflows.

| Principle | Design |
| --- | --- |
| Declarative pipelines | Validated YAML configuration rather than bespoke orchestration scripts |
| Columnar processing | Apache Arrow record batches as the common interchange format |
| Python-first execution | Python orchestration and optimized library APIs |
| Explicit quality | Schema consistency and completeness checks, with broader rules planned |
| Reliable delivery | Staged CSV and Parquet publication; other destinations are planned |
| Extensibility | Connector contracts and a planned plugin ecosystem |
| Local-first | No mandatory external control plane or cloud service |

## Capabilities

| Capability | Availability |
| --- | --- |
| YAML configuration and environment references | Available |
| SQLite extraction with parameterized queries | Available |
| Streaming Arrow record batches | Available |
| Column projection and renaming | Available |
| Schema consistency and required-column validation | Available |
| Atomic CSV destination | Available |
| Atomic Parquet destination | Available |
| Pipeline run command and Python SDK | Available |
| ClickHouse source (optional driver) | Experimental |
| PostgreSQL source (optional driver) | Experimental |
| Additional connectors, scheduling and console | Planned |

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

This configuration can be validated and executed once the referenced SQLite database exists. For a self-contained example, follow the quickstart below.

## Architecture

The following diagram describes the target architecture, not the currently implemented feature set.

```mermaid
flowchart TD
    UI[CLI / SDK / Streamlit] --> P[Python control plane]
    P --> S[Source connectors / pushdown]
    S --> B[Arrow batches]
    B --> A[PyArrow transformations]
    P --> A
    A --> Q[Quality gates]
    Q --> D[Staged destination]
    D --> C[Commit or rollback]
    C --> M[Python metadata / checkpoints]
```

| Layer | Responsibility and reused technology | Status |
| --- | --- | --- |
| Python 3.12 | Configuration, connectors, orchestration, metadata, CLI and dashboard | Partial |
| Arrow interchange and compute | PyArrow record batches and compute APIs | Partial |
| Additional processing | Optional Polars or DuckDB, added when a feature needs them | Planned |
| Connectivity | sqlite3, vendor drivers / ADBC | SQLite, ClickHouse and PostgreSQL extraction tested |
| Destinations | Arrow CSV / IPC / Parquet, database drivers | CSV and Parquet implemented; others planned |
| Interfaces | Typer, Python SDK, native Streamlit | CLI and SDK available; dashboard planned |
| Build and tests | Ubuntu, Docker, uv, Hatchling, pytest | Available |

DataBridge owns pipeline contracts, integration, validation policies, reliability and observability. Existing libraries own compute algorithms, memory allocation, file formats and wire protocols. Do not introduce redundant kernels or mandatory additional backends without evidence.

Custom native extensions are deferred until profiling demonstrates a concrete need.

## Getting started

### Quickstart (Python 3.12, Git and uv)

From a fresh checkout, run the following commands on a machine with [uv](https://docs.astral.sh/uv/) and Python 3.12 installed. The example creates synthetic data; no credentials or live database are needed.

```sh
git clone https://github.com/databridge-labs/databridge.git
cd databridge
uv sync --locked --no-dev
uv run --locked --no-dev python examples/quickstart.py
uv run --locked --no-dev databridge validate quickstart-demo/pipeline.yaml
uv run --locked --no-dev databridge run quickstart-demo/pipeline.yaml
cat quickstart-demo/customers.csv
```

Example output verified on a fresh Python 3.12 environment (duration varies):

```text
Configuration valid.
Rows loaded: 2
Duration: 0.010 seconds
"customer_id","name"
1,"Alice"
2,"Bob"
```

The demo creates a new `quickstart-demo/` directory and refuses to overwrite an existing one. Use a fresh checkout or rename your previous demo directory before repeating. For Windows PowerShell, use `Get-Content quickstart-demo/customers.csv` instead of `cat` if preferred. See the [website](https://databridge.xanmoy.com/) for the product overview and [documentation](https://databridge.xanmoy.com/docs/) for configuration details.

### Parquet destination

Parquet keeps column types that CSV turns into text. It uses the same staging, `mode` and file permission rules as CSV:

```yaml
destination:
  type: parquet
  path: output/customers.parquet
  mode: overwrite
  compression: zstd # snappy (default), zstd or none
```

Small batches are combined into row groups of about 128,000 rows or 64 MiB. For SQLite, declare `source.schema` if a column can be entirely null, so that it keeps its intended type.

### ClickHouse source (experimental)

Install the optional driver with `uv sync --locked --extra clickhouse`, then configure the source:

```yaml
source:
  type: clickhouse
  host: ${CLICKHOUSE_HOST}
  username: ${CLICKHOUSE_USER}
  password: ${CLICKHOUSE_PASSWORD}
  database: default
  query: SELECT number AS id FROM numbers(10000)
```

TLS on port 8443 is the default. `DateTime` columns are extracted as timestamps. Enum, IP address and 128/256-bit integer columns, and `DateTime` nested inside another type, are rejected because their Arrow form loses meaning; convert them in the query, for example with `toString(status)`.

### PostgreSQL source (experimental)

Install the optional driver with `uv sync --locked --extra postgresql`, then configure the source:

```yaml
source:
  type: postgresql
  host: ${POSTGRES_HOST}
  port: 5432
  username: ${POSTGRES_USER}
  password: ${POSTGRES_PASSWORD}
  database: shop
  query: SELECT id, total::numeric(12, 2) AS total FROM orders
```

The query runs in a read-only transaction and streams through `COPY`, so it must be a single `SELECT`, `VALUES` or `TABLE` statement. TLS with certificate and host name verification is the default. Set `sslrootcert` to a CA file for a private authority, or set `sslmode` to `require` (encrypted, not verified) or `disable`.

`numeric(p, s)` becomes a decimal, and `numeric` without a precision stays exact text. JSON becomes text. Types such as `money`, `oid` and `inet`, and infinite dates, are rejected; convert them in the query, for example with `::text`.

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

The configuration supports a single source, a CSV or Parquet destination, optional projection/renaming and required-column quality checks. Environment references use `${VARIABLE}` in string values, and can also supply port, TLS and batch size settings.

The version command currently reports `0.1.0`. Exit with `exit` when finished.

The repository is mounted at `/workspace`. The Python environment is retained in a named Docker volume at `/opt/venv`, so removing an interactive container does not remove the source tree or dependency volume.

### VS Code Dev Containers

Open the cloned folder in VS Code, install the [Dev Containers extension](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers), and select **Dev Containers: Reopen in Container** from the command palette. The workspace configuration provisions the development environment and runs dependency synchronization.

### Local Python development

For contributors with Python 3.12 and [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync --locked
uv run databridge --help
```

Docker is optional for local Python development. Full cross-platform compatibility has not yet been verified.

## Development workflow

Run these checks inside the development container:

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
uv build
```

Package artifacts are generated in `dist/`. Run all Python checks before submitting changes.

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
│   ├── destinations/       # staging, CSV, Parquet
│   ├── engine/             # extraction, transformation, validation
│   ├── quality/
│   ├── monitoring/
│   ├── security/
│   ├── registry.py
│   └── sdk.py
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
| First pipeline (available) | SQLite, transformations, validation, staged CSV and run command |
| Advanced processing | PyArrow and selective Polars, filtering, safe casts, aggregation, joins and quality |
| Connectivity | PostgreSQL, MySQL, ClickHouse, file and cloud adapters |
| Reliability | Metadata, incremental extraction, checkpoints, scheduling and recovery |
| Console | Streamlit configuration, execution and results after engine stabilization |
| Production readiness | Plugins, benchmarks, cross-platform testing and security |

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
