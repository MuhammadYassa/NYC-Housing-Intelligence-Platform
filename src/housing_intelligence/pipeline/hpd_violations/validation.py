"""Shared SQL normalization and whole-batch validation."""

from dataclasses import dataclass
from datetime import datetime
from importlib.resources import files

import psycopg


@dataclass(frozen=True)
class ValidationResult:
    received: int
    valid: int
    rejected: int
    summary: dict


class ValidationError(ValueError):
    def __init__(self, result: ValidationResult):
        self.result = result
        super().__init__(f"HPD validation failed: {result.summary['fatal']}")


def normalized_statement(name: str) -> str:
    resources = files(__package__)
    normalized = resources.joinpath("normalized.sql").read_text(encoding="utf-8")
    return (
        resources.joinpath(name)
        .read_text(encoding="utf-8")
        .replace("{normalized}", normalized)
    )


def validate_staging(
    conn: psycopg.Connection,
    expected_count: int,
    *,
    window: tuple[datetime, datetime] | None = None,
) -> ValidationResult:
    """Caller holds staging stable through validation and merge."""
    row = conn.execute(
        normalized_statement("validate.sql"),
        {
            "window_start": window[0] if window else None,
            "window_end": window[1] if window else None,
        },
    ).fetchone()
    assert row is not None
    received, valid, fatal, warnings = row
    if received != expected_count:
        fatal["row_count_mismatch"] = {"extracted": expected_count, "staged": received}
    if window is None and received == 0:
        fatal["empty_bulk"] = True
    result = ValidationResult(
        received, valid, received - valid, {"fatal": fatal, "warnings": warnings}
    )
    if any(fatal.values()):
        raise ValidationError(result)
    return result
