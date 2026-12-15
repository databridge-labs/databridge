"""Command-line entry point."""

from pathlib import Path

import typer

from databridge import __version__
from databridge.config import load_config
from databridge.exceptions import ConfigurationError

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


def main() -> None:
    app()
