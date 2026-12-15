# DataBridge

**Connect. Transform. Deliver.**

A cloud-agnostic, configuration-driven data integration project in early development. The first milestone is SQLite → Arrow → validation → CSV. No ETL engine is implemented yet.

## Development

Install Docker with Compose and optionally VS Code Dev Containers.

```sh
git clone https://github.com/databridge-labs/databridge.git
cd databridge
docker compose build
docker compose run --rm databridge uv sync
docker compose run --rm databridge uv run databridge version
docker compose run --rm databridge uv run pytest
```

Alternatively reopen the workspace in VS Code using Dev Containers. Python 3.12 and uv run inside Ubuntu 24.04. The first successful dependency resolution should generate and commit uv.lock; switch CI to locked installs afterward.

## Documentation

[Architecture, requirements and roadmap](https://github.com/databridge-labs/docs).

License selection and ownership review are pending. No proprietary data or credentials belong in this repository.
