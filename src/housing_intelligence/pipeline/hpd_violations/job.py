"""Initialize or incrementally ingest HPD violations under one dataset lock."""

import argparse
import json
import logging
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from collections.abc import Generator, Iterator
from typing import cast

import psycopg

from ...config import Settings
from ...database import connect
from ...models.status import ImportRunStatus
from ..files import calculate_sha256
from ..import_runs import (
    complete_import_run,
    create_import_run,
    fail_import_run,
    latest_successful_watermark,
    record_import_progress,
    update_import_status,
)
from .bulk import download_csv, iter_csv_rows
from .incremental import iter_api_rows, require_utc
from .source import CSV_EXPORT_URL, DATASET_NAME, JSON_API_URL, SOURCE_DATASET_ID
from .staging import copy_rows
from .transform import merge_violations
from .validation import ValidationError, ValidationResult, validate_staging

LOGGER = logging.getLogger(__name__)
HPD_LOCK = (741203, 2)
PIPELINE_VERSION = "hpd-violations-v1"


@dataclass(frozen=True)
class RunResult:
    run_id: int
    inserted: int
    updated: int
    unchanged: int
    watermark: datetime


class HpdRunError(RuntimeError):
    def __init__(self, run_id: int, message: str):
        self.run_id = run_id
        super().__init__(f"HPD run {run_id} failed: {message}")


@contextmanager
def hpd_lock(conn: psycopg.Connection) -> Generator[None]:
    row = conn.execute("SELECT pg_try_advisory_lock(%s, %s)", HPD_LOCK).fetchone()
    if row is None or not row[0]:
        raise RuntimeError(
            "Another HPD ingestion owns staging; retry after it finishes"
        )
    try:
        yield
    finally:
        if not conn.closed:
            try:
                conn.execute("SELECT pg_advisory_unlock(%s, %s)", HPD_LOCK)
            except psycopg.Error:
                conn.close()
                LOGGER.warning(
                    "HPD lock connection lost; closing releases session ownership"
                )


def recover_interrupted(conn: psycopg.Connection) -> None:
    """Only the lock owner can know no earlier HPD job remains active."""
    conn.execute(
        """UPDATE etl.import_runs SET status='FAILED', completed_at=clock_timestamp(),
           error_message='Interrupted run recovered by the next HPD owner',
           inserted_count=0, updated_count=0, unchanged_count=0
           WHERE dataset_name=%s AND status NOT IN ('COMPLETED','FAILED')""",
        (DATASET_NAME,),
    )


def cleanup_staging(conn: psycopg.Connection) -> None:
    with conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '5s'")
        conn.execute("SET LOCAL statement_timeout = '30s'")
        conn.execute("TRUNCATE staging.hpd_violations")


def _record_validation(conn, run_id: int, result: ValidationResult) -> None:
    record_import_progress(
        conn,
        run_id,
        staged_row_count=result.received,
        valid_count=result.valid,
        rejected_count=result.rejected,
        validation_summary=result.summary,
    )


def _run(
    mode: str,
    *,
    csv_path: Path | None = None,
    watermark: datetime | None = None,
    work_root: Path = Path("data/working/hpd_violations"),
    overlap: timedelta = timedelta(hours=24),
    settings: Settings | None = None,
) -> RunResult:
    settings = settings or Settings()

    if mode not in {"bulk", "download", "incremental"}:
        raise ValueError("Unknown HPD ingestion mode")

    if mode == "bulk":
        if csv_path is None or watermark is None:
            raise ValueError(
                "Local bulk ingestion requires a CSV and conservative UTC watermark"
            )
        csv_path = csv_path.resolve()
        if not csv_path.is_file():
            raise FileNotFoundError(csv_path)
        watermark = require_utc(watermark)

    if overlap < timedelta(0):
        raise ValueError("Overlap must not be negative")

    with connect(settings) as conn, hpd_lock(conn):
        recover_interrupted(conn)
        previous = latest_successful_watermark(conn, DATASET_NAME, SOURCE_DATASET_ID)
        now = datetime.now(UTC)
        window = None
        if mode == "incremental":
            if previous is None:
                raise ValueError(
                    "HPD incremental ingestion requires successful bulk initialization"
                )
            if now <= previous:
                raise ValueError(
                    "Incremental upper boundary must exceed the successful watermark"
                )
            watermark = now
            window = (previous - overlap, watermark)
        else:
            initialized = conn.execute(
                """SELECT EXISTS (SELECT 1 FROM silver.hpd_violations)
                   OR EXISTS (SELECT 1 FROM etl.import_runs
                              WHERE dataset_name=%s AND status='COMPLETED')""",
                (DATASET_NAME,),
            ).fetchone()
            if initialized is None or initialized[0]:
                raise ValueError(
                    "HPD is already initialized; bulk reinitialization is not supported"
                )
            if mode == "bulk" and watermark is not None and watermark > now:
                raise ValueError("Bulk watermark must not be in the future")
        # Download mode captures its boundary below, immediately before download.
        run_id = create_import_run(
            conn,
            DATASET_NAME,
            PIPELINE_VERSION,
            mode,
            csv_path,
            None,
            source_dataset_id=SOURCE_DATASET_ID,
        )
        phase = "acquisition"
        validation = None
        owned_csv = None
        result = None
        try:
            if mode == "download":
                workspace = work_root.resolve() / f"run-{run_id}"
                workspace.mkdir(parents=True, exist_ok=False)
                destination = workspace / "violations.csv"
                watermark = datetime.now(UTC)
                record_import_progress(
                    conn,
                    run_id,
                    source_metadata={
                        "mode": mode,
                        "source_url": CSV_EXPORT_URL,
                        "window_end": watermark.isoformat(),
                        "csv_path": str(destination),
                    },
                )
                # Publication must succeed before we regard this file as ours.
                csv_path = download_csv(destination)
                owned_csv = csv_path
            assert watermark is not None
            metadata = {
                "mode": mode,
                "source_url": JSON_API_URL if window else CSV_EXPORT_URL,
                "window_start": window[0].isoformat() if window else None,
                "window_end": watermark.isoformat(),
                "overlap_seconds": overlap.total_seconds() if window else None,
            }
            if csv_path is not None:
                metadata.update(
                    {"csv_path": str(csv_path), "file_bytes": csv_path.stat().st_size}
                )
                record_import_progress(conn, run_id, source_metadata=metadata)
                checksum = calculate_sha256(csv_path)
                # Download path is not known when its import record is created.
                conn.execute(
                    "UPDATE etl.import_runs SET raw_file_path=%s WHERE id=%s",
                    (str(csv_path), run_id),
                )
                record_import_progress(conn, run_id, checksum_sha256=checksum)
            record_import_progress(conn, run_id, source_metadata=metadata)

            phase = "extraction/COPY"
            if window is not None:
                source = iter_api_rows(*window)
            else:
                assert csv_path is not None
                source = iter_csv_rows(csv_path)
            # Both existing extractor functions return generators, annotated as iterators.
            records = cast(Generator[tuple[str | None, ...], None, None], source)
            with closing(records), conn.transaction():
                conn.execute("TRUNCATE staging.hpd_violations")
                count = copy_rows(conn, records)
            with conn.transaction():
                record_import_progress(
                    conn, run_id, source_row_count=count, staged_row_count=count
                )
                update_import_status(conn, run_id, ImportRunStatus.EXTRACTED)
                update_import_status(conn, run_id, ImportRunStatus.STAGED)

            phase = "validation"
            with conn.transaction():
                # Prevent SQL writers from altering the batch between validation and merge.
                conn.execute("LOCK TABLE staging.hpd_violations IN SHARE MODE")
                conn.execute("ANALYZE staging.hpd_violations")
                validation = validate_staging(conn, count, window=window)
                _record_validation(conn, run_id, validation)
                update_import_status(conn, run_id, ImportRunStatus.TRANSFORMED)
                phase = "merge/completion"
                counts = merge_violations(conn, run_id, validation.valid)
                complete_import_run(
                    conn,
                    run_id,
                    counts.inserted,
                    counts.updated,
                    0,
                    counts.unchanged,
                    watermark=watermark,
                )
            # This point is reached only after an acknowledged successful commit.
            result = RunResult(
                run_id, counts.inserted, counts.updated, counts.unchanged, watermark
            )
        except (Exception, KeyboardInterrupt) as error:
            if isinstance(error, ValidationError):
                validation = error.result
            message = f"{phase}: {type(error).__name__}: {error}"
            try:
                with conn.transaction():
                    if validation is not None:
                        _record_validation(conn, run_id, validation)
                    fail_import_run(conn, run_id, message)
            except Exception:
                LOGGER.exception("Could not persist HPD failure for run %s", run_id)
            raise HpdRunError(run_id, message) from error
        finally:
            try:
                cleanup_staging(conn)
            except Exception:
                LOGGER.warning(
                    "Could not clear HPD staging for run %s", run_id, exc_info=True
                )

        # Post-commit file cleanup cannot enter the ingestion-failure handler.
        if owned_csv is not None:
            try:
                owned_csv.unlink()
                owned_csv.parent.rmdir()
            except OSError:
                LOGGER.warning(
                    "Could not remove successful HPD download %s",
                    owned_csv,
                    exc_info=True,
                )
        assert result is not None
        LOGGER.info("HPD run %s completed: %s", run_id, result)
        return result


def run_bulk(
    csv_path: Path, *, watermark: datetime, settings: Settings | None = None
) -> RunResult:
    return _run("bulk", csv_path=csv_path, watermark=watermark, settings=settings)


def run_download(
    *,
    work_root: Path = Path("data/working/hpd_violations"),
    settings: Settings | None = None,
) -> RunResult:
    return _run("download", work_root=work_root, settings=settings)


def run_incremental(
    *, overlap: timedelta = timedelta(hours=24), settings: Settings | None = None
) -> RunResult:
    return _run("incremental", overlap=overlap, settings=settings)


def _utc_argument(value: str) -> datetime:
    try:
        return require_utc(datetime.fromisoformat(value))
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    bulk = commands.add_parser("bulk", help="Initialize from a manually supplied CSV")
    bulk.add_argument("--csv", type=Path, required=True)
    bulk.add_argument("--watermark", type=_utc_argument, required=True)
    download = commands.add_parser(
        "download", help="Download and initialize official CSV"
    )
    download.add_argument(
        "--work-root", type=Path, default=Path("data/working/hpd_violations")
    )
    commands.add_parser("incremental", help="Ingest changes with a 24-hour overlap")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        if args.command == "bulk":
            result = run_bulk(args.csv, watermark=args.watermark)
        elif args.command == "download":
            result = run_download(work_root=args.work_root)
        else:
            result = run_incremental()
    except Exception as error:
        LOGGER.error("%s", error)
        return 1
    print(json.dumps(asdict(result), default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
