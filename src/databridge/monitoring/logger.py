"""Structured extraction events with no query or record payloads."""

import json
import logging
from typing import Literal

_LOGGER = logging.getLogger("databridge")


def extraction_event(
    event: Literal["started", "completed", "failed", "closed"],
    rows: int,
    batches: int,
) -> None:
    _LOGGER.info(json.dumps({"event": event, "rows": rows, "batches": batches}))
