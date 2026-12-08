"""Set-based HPD merge; no commits or individual RETURNING rows in Python."""

from dataclasses import dataclass

import psycopg

from .validation import normalized_statement


@dataclass(frozen=True)
class MergeCounts:
    inserted: int
    updated: int
    unchanged: int


def merge_violations(
    conn: psycopg.Connection, run_id: int, validated_count: int
) -> MergeCounts:
    conn.execute("LOCK TABLE silver.hpd_violations IN SHARE ROW EXCLUSIVE MODE")
    row = conn.execute(normalized_statement("merge.sql"), {"run_id": run_id}).fetchone()
    assert row is not None
    inserted, updated = row
    unchanged = validated_count - inserted - updated
    if unchanged < 0:
        raise RuntimeError("HPD merge counts exceed validated records")
    # Stale and identical matches both do nothing and count as unchanged.
    return MergeCounts(inserted, updated, unchanged)
