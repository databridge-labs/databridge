"""DataBridge package."""

from importlib.metadata import version

from databridge.engine.runner import PipelineResult
from databridge.exceptions import DataBridgeError
from databridge.sdk import Pipeline

__all__ = ["DataBridgeError", "Pipeline", "PipelineResult"]

__version__ = version("databridge")
