"""Common application exceptions."""


class DataBridgeError(Exception):
    """Base exception for application failures."""


class ConfigurationError(DataBridgeError):
    """Invalid pipeline configuration."""


class ExtractionError(DataBridgeError):
    """Source extraction failed."""
