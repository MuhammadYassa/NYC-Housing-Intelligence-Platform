"""Shared COPY, normalization, and merge in a disposable PostgreSQL database."""

import csv
from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock

import pytest

from housing_intelligence.pipeline.hpd_violations.bulk import iter_csv_rows
from housing_intelligence.pipeline.hpd_violations.incremental import iter_api_rows
from housing_intelligence.pipeline.hpd_violations.source import (
    DATASET_NAME,
    SOURCE_DATASET_ID,
    STAGING_COLUMNS,
    REQUIRED_CSV_HEADERS,
)
from housing_intelligence.pipeline.hpd_violations.staging import copy_rows
from housing_intelligence.pipeline.hpd_violations.transform import merge_violations
from housing_intelligence.pipeline.hpd_violations.validation import (
    ValidationError,
    validate_staging,
)
from housing_intelligence.pipeline.import_runs import create_import_run

pytestmark = pytest.mark.integration
BOUNDARY = datetime(2026, 1, 1, tzinfo=UTC)
WINDOW = (BOUNDARY, BOUNDARY + timedelta(days=1))


def record(**changes):
    values = dict.fromkeys(STAGING_COLUMNS)
    values.update(
        violation_id="1",
        borough_code="1",
        tax_block="1",
        tax_lot="1",
        bbl="1000010001",
        rent_impairing="N",
        order_number="000012",
        zip_code="01234",
        violation_class="A",
        violation_status="Open",
        current_status="VIOLATION OPEN",
        inspection_date="01/02/2020",
    )
    values.update(changes)
    return tuple(values[c] for c in STAGING_COLUMNS)


def new_run(db):
    return create_import_run(
        db,
        DATASET_NAME,
        "test",
        "test",
        None,
        None,
        source_dataset_id=SOURCE_DATASET_ID,
    )


def stage(db, rows):
    db.execute("TRUNCATE staging.hpd_violations")
    with db.transaction():
        return copy_rows(db, iter(rows))


def merge(db, rows, window=None):
    count = stage(db, rows)
    run_id = new_run(db)
    with db.transaction():
        db.execute("LOCK TABLE staging.hpd_violations IN SHARE MODE")
        validation = validate_staging(db, count, window=window)
        result = merge_violations(db, run_id, validation.valid)
    return run_id, result


def test_copy_csv_and_json_tuples(db, tmp_path):
    source = record(nov_description='quote " and comma,\nnewline\\tab\t')
    path = tmp_path / "source.csv"
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(REQUIRED_CSV_HEADERS)
        writer.writerow(source[:-1])
    with db.transaction():
        assert copy_rows(db, iter_csv_rows(path)) == 1
    actual = db.execute("SELECT * FROM staging.hpd_violations").fetchone()
    assert actual[:-1] == tuple("" if v is None else v for v in source[:-1])
    assert actual[-1] is None
    stage(db, [source])
    assert db.execute("SELECT * FROM staging.hpd_violations").fetchone() == source


def test_copy_failure_rolls_back(db):
    def broken():
        yield record()
        raise ValueError("extraction interrupted")

    with pytest.raises(ValueError), db.transaction():
        copy_rows(db, broken())
    assert db.execute("SELECT count(*) FROM staging.hpd_violations").fetchone() == (0,)
    with pytest.raises(ValueError), db.transaction():
        copy_rows(db, [record(), ("wrong",)])
    assert db.execute("SELECT count(*) FROM staging.hpd_violations").fetchone() == (0,)


def test_copy_api_generator(db, monkeypatch):
    session = MagicMock()
    session.__enter__.return_value = session
    pages = []
    for body in (
        [{"violationid": 1, "buildingid": 44, ":updated_at": "2026-01-01T12:00:00Z"}],
        [{"violationid": "90", ":updated_at": "2026-01-01T13:00:00Z"}],
        [],
    ):
        response = MagicMock()
        response.__enter__.return_value = response
        response.status_code = 200
        response.json.return_value = body
        pages.append(response)
    session.get.side_effect = pages
    monkeypatch.setattr(
        "housing_intelligence.pipeline.hpd_violations.incremental.requests.Session",
        lambda: session,
    )
    with db.transaction():
        assert copy_rows(db, iter_api_rows(*WINDOW)) == 2
    assert validate_staging(db, 2, window=WINDOW).valid == 2
    assert db.execute(
        "SELECT violation_id, building_id FROM staging.hpd_violations ORDER BY violation_id"
    ).fetchall() == [("1", "44"), ("90", None)]


@pytest.mark.parametrize(
    "identifier", [None, "", " ", "abc", "0", "-1", "1.0", "9223372036854775808"]
)
def test_fatal_identifiers(db, identifier):
    stage(db, [record(violation_id=identifier)])
    with pytest.raises(ValidationError) as exc:
        validate_staging(db, 1)
    assert exc.value.result.rejected == 1
    assert exc.value.result.summary["fatal"]["invalid_violation_id"] == 1


def test_normalized_duplicates_and_overlapping_fatal_counts(db):
    stage(
        db,
        [record(violation_id="01"), record(violation_id="1"), record(violation_id="2")],
    )
    with pytest.raises(ValidationError) as exc:
        validate_staging(db, 3, window=WINDOW)
    result = exc.value.result
    assert result.rejected == 3 and result.valid == 0
    assert result.summary["fatal"]["duplicate_violation_id_rows"] == 2
    assert result.summary["fatal"]["invalid_source_updated_at"] == 3


def test_count_mismatch_and_empty_bulk(db):
    with pytest.raises(ValidationError):
        validate_staging(db, 0)
    assert validate_staging(db, 0, window=WINDOW).valid == 0
    stage(db, [record()])
    with pytest.raises(ValidationError) as exc:
        validate_staging(db, 2)
    assert exc.value.result.summary["fatal"]["row_count_mismatch"] == {
        "extracted": 2,
        "staged": 1,
    }


@pytest.mark.parametrize(
    "value",
    [
        None,
        "nonsense",
        "2026-01-01T00:00:00",
        "infinity",
        "2025-12-31T23:59:59Z",
        "2026-01-02T00:00:00Z",
    ],
)
def test_fatal_incremental_timestamp(db, value):
    stage(db, [record(source_updated_at=value)])
    with pytest.raises(ValidationError):
        validate_staging(db, 1, window=WINDOW)


def test_optional_invalid_values_warn_and_preserve_text(db):
    source = record(
        building_id="oops",
        nov_id="0",
        borough_code="6",
        tax_block="100000",
        tax_lot="-3",
        bin="123",
        rent_impairing="unknown",
        inspection_date="02/30/2020",
        violation_class="NEW",
        violation_status="Novel",
        current_status="NEW STATUS",
    )
    stage(db, [source])
    validation = validate_staging(db, 1)
    assert validation.valid == 1 and validation.rejected == 0
    warnings = validation.summary["warnings"]
    assert warnings["invalid_inspection_date"] == warnings["invalid_building_id"] == 1
    assert warnings["unexpected_current_status"] == 1
    merge(db, [source])
    assert (
        db.execute("""SELECT building_id,nov_id,borough_code,tax_block,tax_lot,bin,
                      rent_impairing,inspection_date,violation_class,violation_status,
                      current_status,zip_code,order_number,bbl FROM silver.hpd_violations""").fetchone()
        == (
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            "NEW",
            "Novel",
            "NEW STATUS",
            "01234",
            "000012",
            "1000010001",
        )
    )


def test_numeric_boundaries(db):
    merge(
        db,
        [
            record(
                building_id="9223372036854775807",
                nov_id="9223372036854775807",
                borough_code="5",
                tax_block="99999",
                tax_lot="9999",
                bin="5999999",
                bbl="5999999999",
                rent_impairing="y",
            )
        ],
    )
    assert db.execute(
        "SELECT building_id,nov_id,borough_code,tax_block,tax_lot,bin,bbl,rent_impairing FROM silver.hpd_violations"
    ).fetchone() == (
        9223372036854775807,
        9223372036854775807,
        5,
        99999,
        9999,
        "5999999",
        "5999999999",
        True,
    )
    stage(
        db, [record(building_id="9223372036854775808", nov_id="99999999999999999999")]
    )
    warnings = validate_staging(db, 1).summary["warnings"]
    assert warnings["invalid_building_id"] == warnings["invalid_nov_id"] == 1


@pytest.mark.parametrize("datestyle", ["ISO, MDY", "SQL, DMY", "German, DMY"])
@pytest.mark.parametrize(
    "value,expected",
    [
        ("01/02/2020", date(2020, 1, 2)),
        ("2020-01-02T00:00:00.000", date(2020, 1, 2)),
        ("2020-02-29", date(2020, 2, 29)),
        ("02/29/2019", None),
        ("01/01/0217", None),
        ("9999-01-01T00:00:00.000", None),
        ("1800-01-01", date(1800, 1, 1)),
        ("2199-12-31", date(2199, 12, 31)),
        ("2020-01-02T99:00:00", None),
        ("01/02/20", None),
    ],
)
def test_dates_are_unambiguous(db, datestyle, value, expected):
    # Read dates through ISO text so even non-ISO output settings cannot confuse Psycopg.
    try:
        db.execute("SELECT set_config('DateStyle', %s, false)", (datestyle,))
        merge(db, [record(inspection_date=value)])
        actual = db.execute(
            "SELECT to_char(inspection_date, 'YYYY-MM-DD') FROM silver.hpd_violations"
        ).fetchone()[0]
        assert actual == (expected.isoformat() if expected else None)
    finally:
        db.execute("SET DateStyle = 'ISO, MDY'")


@pytest.mark.parametrize(
    "changes,expected,conflict",
    [
        ({"bbl": None}, "1000010001", 0),
        ({"bbl": "bad"}, "1000010001", 0),
        (
            {
                "bbl": "5001234567",
                "borough_code": None,
                "tax_block": None,
                "tax_lot": None,
            },
            "5001234567",
            0,
        ),
        ({"bbl": "2000010001", "tax_block": None, "tax_lot": None}, None, 1),
        ({"bbl": "1000020001", "borough_code": None, "tax_lot": None}, None, 1),
        ({"bbl": "1000010002", "borough_code": None, "tax_block": None}, None, 1),
        ({"bbl": None, "tax_lot": "bad"}, None, 0),
    ],
)
def test_bbl_policy(db, changes, expected, conflict):
    source = record(**changes)
    stage(db, [source])
    assert validate_staging(db, 1).summary["warnings"]["bbl_conflict"] == conflict
    merge(db, [source])
    assert db.execute("SELECT bbl FROM silver.hpd_violations").fetchone() == (expected,)
    assert db.execute("SELECT count(*) FROM silver.tax_lots").fetchone() == (0,)


def test_merge_counts_timestamps_and_lineage(db):
    first_run, first = merge(db, [record(), record(violation_id="2")])
    assert (first.inserted, first.updated, first.unchanged) == (2, 0, 0)
    original = db.execute(
        "SELECT ingested_at,updated_at,source_import_run_id FROM silver.hpd_violations WHERE violation_id=1"
    ).fetchone()
    _, same = merge(db, [record()])
    assert (same.inserted, same.updated, same.unchanged) == (0, 0, 1)
    assert (
        db.execute(
            "SELECT ingested_at,updated_at,source_import_run_id FROM silver.hpd_violations WHERE violation_id=1"
        ).fetchone()
        == original
    )
    timestamp = "2026-01-01T12:00:00Z"
    second_run, changed = merge(
        db,
        [
            record(source_updated_at=timestamp),
            record(violation_id="3", source_updated_at=timestamp),
        ],
        WINDOW,
    )
    assert (changed.inserted, changed.updated, changed.unchanged) == (1, 1, 0)
    current = db.execute(
        "SELECT ingested_at,updated_at,source_import_run_id FROM silver.hpd_violations WHERE violation_id=1"
    ).fetchone()
    assert current[0] == original[0] and current[1] > original[1]
    assert current[2] == second_run != first_run
    _, stale = merge(
        db,
        [record(source_updated_at="2026-01-01T11:00:00Z", order_number="wrong")],
        WINDOW,
    )
    assert stale.unchanged == 1
    assert db.execute(
        "SELECT order_number,updated_at FROM silver.hpd_violations WHERE violation_id=1"
    ).fetchone() == ("000012", current[1])
    _, equal = merge(
        db, [record(source_updated_at=timestamp, order_number="changed")], WINDOW
    )
    assert equal.updated == 1
    _, timestamp_only = merge(
        db,
        [record(source_updated_at="2026-01-01T13:00:00Z", order_number="changed")],
        WINDOW,
    )
    assert timestamp_only.updated == 1
    assert db.execute("SELECT count(*) FROM silver.hpd_violations").fetchone() == (3,)
