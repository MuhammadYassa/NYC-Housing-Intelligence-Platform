"""Job lifecycle and atomicity; external inputs use small local fixtures."""

import csv
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import psycopg
import pytest

from housing_intelligence.pipeline.hpd_violations import job
from housing_intelligence.pipeline.hpd_violations.source import (
    DATASET_NAME,
    REQUIRED_CSV_HEADERS,
    SOURCE_DATASET_ID,
)
from housing_intelligence.pipeline.import_runs import (
    complete_import_run,
    latest_successful_watermark,
)
from test_hpd_database import BOUNDARY, new_run, record

pytestmark = pytest.mark.integration


@pytest.fixture
def csv_path(tmp_path):
    path = tmp_path / "manual.csv"
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(REQUIRED_CSV_HEADERS)
        writer.writerow(record()[:-1])
    return path


def initialize(csv_path, db_settings):
    return job.run_bulk(csv_path, watermark=BOUNDARY, settings=db_settings)


def watermark(db):
    return latest_successful_watermark(db, DATASET_NAME, SOURCE_DATASET_ID)


def test_bulk_initialization(db, db_settings, csv_path):
    result = initialize(csv_path, db_settings)
    assert (result.inserted, result.updated, result.unchanged) == (1, 0, 0)
    assert watermark(db) == BOUNDARY
    assert csv_path.exists()
    saved = db.execute(
        """SELECT status, source_dataset_id, raw_file_path, checksum_sha256,
                         source_row_count,staged_row_count,valid_count,rejected_count,
                         inserted_count,updated_count,unchanged_count,source_metadata
                         FROM etl.import_runs WHERE id=%s""",
        (result.run_id,),
    ).fetchone()
    assert saved[:3] == ("COMPLETED", SOURCE_DATASET_ID, str(csv_path.resolve()))
    assert len(saved[3]) == 64
    assert saved[4:11] == (1, 1, 1, 0, 1, 0, 0)
    assert saved[11]["window_end"] == BOUNDARY.isoformat()
    assert db.execute(
        "SELECT source_updated_at FROM silver.hpd_violations"
    ).fetchone() == (None,)
    assert db.execute("SELECT count(*) FROM staging.hpd_violations").fetchone() == (0,)
    with pytest.raises(ValueError, match="already initialized"):
        initialize(csv_path, db_settings)


def test_incremental_requires_bulk(db, db_settings):
    with pytest.raises(ValueError, match="initialization"):
        job.run_incremental(settings=db_settings)
    assert db.execute("SELECT count(*) FROM etl.import_runs").fetchone() == (0,)


def test_incremental_and_empty_advancement(db, db_settings, csv_path, monkeypatch):
    initialize(csv_path, db_settings)
    extraction = Mock(
        side_effect=lambda *args: (
            r for r in [record(source_updated_at="2026-01-01T12:00:00Z")]
        )
    )
    monkeypatch.setattr(job, "iter_api_rows", extraction)
    result = job.run_incremental(settings=db_settings)
    start, end = extraction.call_args.args
    assert start == BOUNDARY - timedelta(hours=24)
    assert end == result.watermark == watermark(db)
    assert result.updated == 1
    first_watermark = watermark(db)
    monkeypatch.setattr(job, "iter_api_rows", lambda *args: (r for r in ()))
    empty = job.run_incremental(settings=db_settings)
    assert empty.watermark > first_watermark
    assert watermark(db) == empty.watermark
    assert empty.inserted == empty.updated == empty.unchanged == 0
    assert db.execute(
        "SELECT status,source_row_count,valid_count FROM etl.import_runs WHERE id=%s",
        (empty.run_id,),
    ).fetchone() == ("COMPLETED", 0, 0)


@pytest.mark.parametrize(
    "phase", ["extraction", "validation", "merge", "database", "completion"]
)
def test_failures_leave_watermark_and_silver_unchanged(
    db, db_settings, csv_path, monkeypatch, phase
):
    initialize(csv_path, db_settings)
    before = db.execute("SELECT * FROM silver.hpd_violations").fetchall()
    rows = [record(source_updated_at="2026-01-01T12:00:00Z", order_number="changed")]
    monkeypatch.setattr(job, "iter_api_rows", lambda *args: (r for r in rows))
    if phase == "extraction":

        def broken(*args):
            yield rows[0]
            raise ValueError("broken extraction")

        monkeypatch.setattr(job, "iter_api_rows", broken)
    elif phase == "validation":
        rows[0] = record(violation_id="0", source_updated_at="2026-01-01T12:00:00Z")
    elif phase in {"merge", "database"}:
        original = job.merge_violations

        def broken_merge(*args):
            original(*args)
            if phase == "database":
                args[0].execute("SELECT 1 / 0")
            raise ValueError("failure after MERGE")

        monkeypatch.setattr(job, "merge_violations", broken_merge)
    else:
        original_completion = job.complete_import_run

        def broken_completion(*args, **kwargs):
            original_completion(*args, **kwargs)
            raise ValueError("failure after completion update")

        monkeypatch.setattr(job, "complete_import_run", broken_completion)
    with pytest.raises(job.HpdRunError):
        job.run_incremental(settings=db_settings)
    assert watermark(db) == BOUNDARY
    assert db.execute("SELECT * FROM silver.hpd_violations").fetchall() == before
    failed = db.execute(
        "SELECT status,watermark,error_message FROM etl.import_runs ORDER BY id DESC LIMIT 1"
    ).fetchone()
    assert failed[0:2] == ("FAILED", None)
    assert failed[2]
    assert db.execute("SELECT count(*) FROM staging.hpd_violations").fetchone() == (0,)


def test_failed_run_then_successful_retry(db, db_settings, csv_path, monkeypatch):
    initialize(csv_path, db_settings)
    monkeypatch.setattr(
        job,
        "iter_api_rows",
        lambda *args: (r for r in [record(source_updated_at=None)]),
    )
    with pytest.raises(job.HpdRunError):
        job.run_incremental(settings=db_settings)
    calls = []

    def empty(start, end):
        calls.append((start, end))
        return (r for r in ())

    monkeypatch.setattr(job, "iter_api_rows", empty)
    result = job.run_incremental(settings=db_settings)
    assert calls[0][0] == BOUNDARY - timedelta(hours=24)
    assert watermark(db) == result.watermark > BOUNDARY


def test_atomic_visibility_before_completion(db, db_settings, csv_path, monkeypatch):
    initialize(csv_path, db_settings)
    monkeypatch.setattr(
        job,
        "iter_api_rows",
        lambda *args: (
            r
            for r in [
                record(source_updated_at="2026-01-01T12:00:00Z", order_number="changed")
            ]
        ),
    )
    original = job.complete_import_run

    def observe(conn, run_id, *args, **kwargs):
        # Other sessions see neither silver changes nor successful watermark yet.
        assert db.execute(
            "SELECT order_number FROM silver.hpd_violations"
        ).fetchone() == ("000012",)
        assert watermark(db) == BOUNDARY
        assert db.execute(
            "SELECT status FROM etl.import_runs WHERE id=%s", (run_id,)
        ).fetchone() == ("STAGED",)
        original(conn, run_id, *args, **kwargs)

    monkeypatch.setattr(job, "complete_import_run", observe)
    result = job.run_incremental(settings=db_settings)
    assert db.execute("SELECT order_number FROM silver.hpd_violations").fetchone() == (
        "changed",
    )
    assert watermark(db) == result.watermark


def test_lock_prevents_competing_job_and_recovers_abandoned(db, db_settings, csv_path):
    abandoned = new_run(db)
    with job.hpd_lock(db):
        with pytest.raises(RuntimeError, match="Another HPD"):
            initialize(csv_path, db_settings)
    result = initialize(csv_path, db_settings)
    assert result.inserted == 1
    assert db.execute(
        "SELECT status FROM etl.import_runs WHERE id=%s", (abandoned,)
    ).fetchone() == ("FAILED",)


def test_staging_is_locked_during_validation_and_merge(
    db, db_settings, csv_path, monkeypatch
):
    def probe():
        with db.transaction():
            db.execute("SET LOCAL lock_timeout = '100ms'")
            with pytest.raises(psycopg.errors.LockNotAvailable), db.transaction():
                db.execute(
                    "INSERT INTO staging.hpd_violations (violation_id) VALUES ('99')"
                )

    original_validation = job.validate_staging
    original_merge = job.merge_violations

    def validate(*args, **kwargs):
        probe()
        return original_validation(*args, **kwargs)

    def merge(*args, **kwargs):
        probe()
        return original_merge(*args, **kwargs)

    monkeypatch.setattr(job, "validate_staging", validate)
    monkeypatch.setattr(job, "merge_violations", merge)
    initialize(csv_path, db_settings)


def test_watermark_backward_guard(db):
    first = new_run(db)
    complete_import_run(db, first, 0, 0, 0, watermark=BOUNDARY)
    second = new_run(db)
    with pytest.raises(RuntimeError, match="backward"):
        complete_import_run(
            db, second, 0, 0, 0, watermark=BOUNDARY - timedelta(seconds=1)
        )
    assert watermark(db) == BOUNDARY
    assert db.execute(
        "SELECT status FROM etl.import_runs WHERE id=%s", (second,)
    ).fetchone() == ("STARTED",)


def test_download_ownership_success_failure_and_cleanup(
    db, db_settings, csv_path, tmp_path, monkeypatch
):
    downloaded = []
    observed_boundaries = []

    def download(destination):
        saved = db.execute(
            "SELECT source_metadata FROM etl.import_runs ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
        observed_boundaries.append(datetime.fromisoformat(saved["window_end"]))
        assert observed_boundaries[-1] <= datetime.now(UTC)
        destination.write_bytes(csv_path.read_bytes())
        downloaded.append(destination)
        return destination

    monkeypatch.setattr(job, "download_csv", download)
    original = job.validate_staging
    monkeypatch.setattr(
        job, "validate_staging", Mock(side_effect=ValueError("validation failed"))
    )
    with pytest.raises(job.HpdRunError):
        job.run_download(work_root=tmp_path / "downloads", settings=db_settings)
    assert downloaded[0].exists()
    monkeypatch.setattr(job, "validate_staging", original)
    result = job.run_download(work_root=tmp_path / "downloads", settings=db_settings)
    assert result.watermark == observed_boundaries[-1]
    assert downloaded[0].exists()  # A previous failed run's completed CSV is untouched.
    assert not downloaded[1].exists()
    assert csv_path.exists()


def test_cleanup_failures_do_not_fail_committed_ingestion(
    db, db_settings, csv_path, tmp_path, monkeypatch, caplog
):
    # Alembic's existing fileConfig disables previously created loggers in tests.
    monkeypatch.setattr(job.LOGGER, "disabled", False)
    destination_paths = []

    def download(destination):
        destination.write_bytes(csv_path.read_bytes())
        destination_paths.append(destination)
        return destination

    monkeypatch.setattr(job, "download_csv", download)
    monkeypatch.setattr(
        job, "cleanup_staging", Mock(side_effect=RuntimeError("cleanup unavailable"))
    )
    original_unlink = Path.unlink

    def unlink(path, *args, **kwargs):
        if path in destination_paths:
            raise OSError("file busy")
        return original_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    result = job.run_download(work_root=tmp_path / "downloads", settings=db_settings)
    assert watermark(db) == result.watermark
    assert db.execute(
        "SELECT status,error_message FROM etl.import_runs WHERE id=%s", (result.run_id,)
    ).fetchone() == ("COMPLETED", None)
    assert destination_paths[0].exists()
    assert "Could not clear" in caplog.text and "Could not remove" in caplog.text


def test_connection_loss_leaves_recoverable_run(db, db_settings, csv_path, monkeypatch):
    original = job.merge_violations

    def disconnect(conn, *args):
        original(conn, *args)
        conn.close()
        raise RuntimeError("connection lost before commit")

    monkeypatch.setattr(job, "merge_violations", disconnect)
    with pytest.raises(job.HpdRunError):
        initialize(csv_path, db_settings)
    assert watermark(db) is None
    assert db.execute("SELECT count(*) FROM silver.hpd_violations").fetchone() == (0,)
    monkeypatch.setattr(job, "merge_violations", original)
    result = initialize(csv_path, db_settings)
    assert result.inserted == 1
    assert db.execute("SELECT status FROM etl.import_runs ORDER BY id").fetchall() == [
        ("FAILED",),
        ("COMPLETED",),
    ]


def test_completed_run_cannot_be_marked_failed(db, db_settings, csv_path):
    # A failure recorder cannot overwrite a committed outcome.
    result = initialize(csv_path, db_settings)
    with pytest.raises(RuntimeError):
        job.fail_import_run(db, result.run_id, "uncertain acknowledgement")
    assert watermark(db) == BOUNDARY
    assert db.execute(
        "SELECT status FROM etl.import_runs WHERE id=%s", (result.run_id,)
    ).fetchone() == ("COMPLETED",)


def test_bulk_argument_validation(db, db_settings, csv_path):
    with pytest.raises(ValueError, match="UTC"):
        job.run_bulk(
            csv_path, watermark=BOUNDARY.replace(tzinfo=None), settings=db_settings
        )
    with pytest.raises(ValueError, match="future"):
        job.run_bulk(
            csv_path,
            watermark=datetime.now(UTC) + timedelta(days=1),
            settings=db_settings,
        )
    with pytest.raises(ValueError, match="negative"):
        job.run_incremental(overlap=timedelta(seconds=-1), settings=db_settings)
    assert db.execute("SELECT count(*) FROM etl.import_runs").fetchone() == (0,)


def test_cli_success_and_failure(db, db_settings, csv_path, monkeypatch, capsys):
    monkeypatch.setattr(job, "Settings", lambda: db_settings)
    monkeypatch.setattr(
        "sys.argv",
        [
            "hpd-violations",
            "bulk",
            "--csv",
            str(csv_path),
            "--watermark",
            BOUNDARY.isoformat(),
        ],
    )
    assert job.main() == 0
    assert '"inserted": 1' in capsys.readouterr().out
    assert job.main() == 1  # Already initialized; CLI reports ingestion failure.
    monkeypatch.setattr("sys.argv", ["hpd-violations", "incremental"])
    monkeypatch.setattr(job, "iter_api_rows", lambda *args: (r for r in ()))
    assert job.main() == 0
