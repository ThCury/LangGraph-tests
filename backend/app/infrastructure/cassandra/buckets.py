from __future__ import annotations

from datetime import datetime


def sequence_bucket(sequence: int, size: int = 250) -> int:
    if sequence < 1:
        raise ValueError("sequence must be positive")
    if size < 1:
        raise ValueError("bucket size must be positive")
    return (sequence - 1) // size


def month_bucket(value: datetime) -> str:
    return value.strftime("%Y-%m")


def day_bucket(value: datetime) -> str:
    return value.strftime("%Y-%m-%d")
