"""Common streaming source interface."""

from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import AbstractContextManager

import pyarrow as pa


class SourceConnector(ABC):
    @abstractmethod
    def open_batches(
        self, batch_size: int
    ) -> AbstractContextManager[Iterator[pa.RecordBatch]]:
        """Open a managed stream; consumers must use a with block."""
