"""Command-line entry point."""

import typer

from databridge import __version__

app = typer.Typer(no_args_is_help=True)


@app.callback()
def root() -> None:
    """DataBridge data integration tools."""


@app.command()
def version() -> None:
    """Print the installed version."""
    typer.echo(__version__)


def main() -> None:
    app()
