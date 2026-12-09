"""Structured stdout logs for CDF Functions, including Azure traceback support."""

import json
import sys
import traceback
from typing import Literal


def log(level: Literal["INFO", "WARNING", "ERROR"], message: str, include_traceback: bool = False) -> None:
    record = {"level": level, "message": message}
    exception = sys.exception() if include_traceback else None
    if exception is not None:
        record["exception_type"] = type(exception).__name__
        record["traceback"] = "".join(traceback.format_tb(exception.__traceback__))
    print(json.dumps(record, ensure_ascii=True))
