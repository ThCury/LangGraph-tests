from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def first_row(result: Any) -> Any | None:
    if result is None:
        return None
    if hasattr(result, "one"):
        return result.one()
    return next(iter(result), None)


def was_applied(result: Any) -> bool:
    row = first_row(result)
    if row is None:
        return False
    if isinstance(row, Mapping):
        return bool(row.get("[applied]", row.get("applied", False)))
    return bool(getattr(row, "applied", getattr(row, "[applied]", False)))
