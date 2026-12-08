"""Track source lineage and pipeline progress in etl.import_runs.

The caller owns the connection and decides when to commit or roll back.
"""

from datetime import datetime
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from ..models.status import ImportRunStatus


def create_import_run(
    conn: psycopg.Connection,
    dataset_name: str,
    pipeline_version: str,
    source_version: str,
    raw_file_path: Path | None,
    checksum_sha256: str | None,
    *,
    source_dataset_id: str | None = None,
) -> int:
    """Start an import and return its ID for progress updates and silver rows."""
    # Keep the file path and checksum alongside the source and pipeline versions
    # so loaded records can be traced back to the input used by this run.
    row = conn.execute(
        """
        INSERT INTO etl.import_runs (
        dataset_name,
        source_dataset_id,
        pipeline_version,
        source_version,
        status,
        raw_file_path,
        checksum_sha256
        )
        VALUES (
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            %s
        )
        RETURNING id;
        """,
        (
            dataset_name,
            source_dataset_id,
            pipeline_version,
            source_version,
            ImportRunStatus.STARTED.value,
            str(raw_file_path) if raw_file_path is not None else None,
            checksum_sha256,
        ),
    ).fetchone()

    if row is None:
        raise RuntimeError("Failed to create import run")
    return row[0]


def update_import_status(
    conn: psycopg.Connection,
    run_id: int,
    status: ImportRunStatus,
) -> None:
    """Record an intermediate stage reached by an existing import."""
    # Completion and failure use separate helpers to also record the outcome
    # and finish time. This check does not enforce the order of stages.
    if status not in {
        ImportRunStatus.EXTRACTED,
        ImportRunStatus.STAGED,
        ImportRunStatus.TRANSFORMED,
    }:
        raise ValueError("Incorrect Status Value")
    result = conn.execute(
        """
        UPDATE etl.import_runs
        SET status = %s
        WHERE id = %s AND status NOT IN ('COMPLETED', 'FAILED')
        """,
        (status.value, run_id),
    )

    # A missing run should surface as an error rather than lose progress silently.
    if result.rowcount != 1:
        raise RuntimeError(f"Import run {run_id} was not found.")


def complete_import_run(
    conn: psycopg.Connection,
    run_id: int,
    inserted_count: int,
    updated_count: int,
    rejected_count: int,
    unchanged_count: int = 0,
    *,
    watermark: datetime | None = None,
) -> None:
    """Finish a successful import with row counts supplied by the pipeline."""
    result = conn.execute(
        """
        UPDATE etl.import_runs AS current_run
        SET status = %s,
        completed_at = clock_timestamp(),
        inserted_count = %s,
        updated_count = %s,
        rejected_count = %s,
        unchanged_count = %s,
        error_message = NULL,
        watermark = COALESCE(%s, current_run.watermark)
        WHERE id = %s AND status NOT IN ('COMPLETED', 'FAILED')
          AND NOT EXISTS (
              SELECT 1 FROM etl.import_runs AS previous
              WHERE previous.dataset_name = current_run.dataset_name
                AND previous.source_dataset_id IS NOT DISTINCT FROM current_run.source_dataset_id
                AND previous.status = 'COMPLETED'
                AND previous.watermark > %s
          )
        """,
        (
            ImportRunStatus.COMPLETED.value,
            inserted_count,
            updated_count,
            rejected_count,
            unchanged_count,
            watermark,
            run_id,
            watermark,
        ),
    )
    if result.rowcount != 1:
        raise RuntimeError(f"Import run {run_id} is terminal, missing, or would move its watermark backward")


def latest_successful_watermark(
    conn: psycopg.Connection, dataset_name: str, source_dataset_id: str
) -> datetime | None:
    """Caller holds the dataset lock when coordinating a new extraction window."""
    row = conn.execute(
        """SELECT max(watermark) FROM etl.import_runs
           WHERE dataset_name = %s AND source_dataset_id = %s
             AND status = 'COMPLETED'""",
        (dataset_name, source_dataset_id),
    ).fetchone()
    assert row is not None
    return row[0]


def fail_import_run(
    conn: psycopg.Connection,
    run_id: int,
    error_message: str,
) -> None:
    """Finish a failed import and preserve the error for later inspection.

    If a database error aborted the transaction, the caller must roll it back
    before using this connection to record the failure.
    """
    result = conn.execute(
        """
        UPDATE etl.import_runs
        SET status = %s,
        completed_at = clock_timestamp(),
        error_message = %s,
        inserted_count = 0,
        updated_count = 0,
        unchanged_count = 0
        WHERE id = %s AND status NOT IN ('COMPLETED', 'FAILED')
        """,
        (ImportRunStatus.FAILED.value, error_message, run_id),
    )
    if result.rowcount != 1:
        raise RuntimeError(f"Import run {run_id} was not found.")


def record_import_progress(conn: psycopg.Connection, run_id: int, **values) -> None:
    """Update only measured run metadata; callers still own transactions."""
    allowed = {
        "checksum_sha256",
        "source_metadata",
        "source_row_count",
        "staged_row_count",
        "valid_count",
        "rejected_count",
        "validation_summary",
    }
    if not values or not values.keys() <= allowed:
        raise ValueError("Unsupported import metadata fields")
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = %s").format(sql.Identifier(name)) for name in values
    )
    parameters = [
        Jsonb(value) if name in {"validation_summary", "source_metadata"} else value
        for name, value in values.items()
    ]
    result = conn.execute(
        sql.SQL(
            "UPDATE etl.import_runs SET {} WHERE id = %s AND status NOT IN ('COMPLETED', 'FAILED')"
        ).format(assignments),
        [*parameters, run_id],
    )
    if result.rowcount != 1:
        raise RuntimeError(f"Import run {run_id} does not exist or is already terminal")
