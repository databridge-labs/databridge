"""Common destination interface."""

from abc import ABC, abstractmethod
from collections.abc import Iterable
from contextlib import AbstractContextManager

import pyarrow as pa

from databridge.exceptions import DataBridgeError


class DestinationError(DataBridgeError):
    """Destination staging or publication failed."""

    def __init__(self, message: str, *, code: str = "destination_failed") -> None:
        super().__init__(message)
        self.code = code


class DestinationConnector(ABC):
    @abstractmethod
    def stage(self, batches: Iterable[pa.RecordBatch]) -> AbstractContextManager[int]:
        """Write every batch privately and provide the row count.

        Publish only when the context exits without an error. On failure, leave
        any earlier output unchanged.
        """
