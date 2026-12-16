"""Command-line entry point."""

from pathlib import Path

import typer

from databridge import Pipeline, __version__
from databridge.config import load_config
from databridge.exceptions import ConfigurationError, DataBridgeError

app = typer.Typer(no_args_is_help=True)


@app.callback()
def root() -> None:
    """DataBridge data integration tools."""


@app.command()
def version() -> None:
    """Print the installed version."""
    typer.echo(__version__)


@app.command()
def validate(path: Path) -> None:
    """Validate a pipeline configuration without connecting to its source."""
    try:
        load_config(path)
    except ConfigurationError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=2) from None
    typer.echo("Configuration valid.")


@app.command()
def run(path: Path) -> None:
    """Execute a pipeline and report successful publication metrics."""
    try:
        result = Pipeline.from_yaml(path).run()
    except ConfigurationError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=2) from None
    except DataBridgeError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"Rows loaded: {result.rows_loaded}")
    typer.echo(f"Duration: {result.duration_seconds:.3f} seconds")


def main() -> None:
    app()
