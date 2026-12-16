"""Public Python interface for pipeline execution."""

from pathlib import Path
from typing import Self

from databridge.config import PipelineConfig, load_config
from databridge.engine.runner import PipelineResult, run_pipeline


class Pipeline:
    """A validated, reusable pipeline definition."""

    def __init__(self, config: PipelineConfig) -> None:
        self._config = config.model_copy(deep=True)

    @classmethod
    def from_yaml(cls, path: str | Path) -> Self:
        """Load and validate a YAML pipeline definition."""
        return cls(load_config(Path(path)))

    def run(self) -> PipelineResult:
        """Execute the pipeline and return successful publication metrics."""
        return run_pipeline(self._config.model_copy(deep=True))
