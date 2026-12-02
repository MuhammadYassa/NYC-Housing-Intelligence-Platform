"""Small CSV fixtures and mocked downloads; no network or database access."""

import csv
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest
import requests

from housing_intelligence.pipeline.hpd_violations import bulk
from housing_intelligence.pipeline.hpd_violations.source import (
    CSV_EXPORT_URL,
    REQUIRED_CSV_HEADERS,
)


@pytest.fixture
def response(monkeypatch):
    response = MagicMock()
    response.__enter__.return_value = response
    response.status_code = 200
    response.headers = {}
    response.iter_content.return_value = iter([b"first,", b"", b"second\n"])
    monkeypatch.setattr(bulk.requests, "get", Mock(return_value=response))
    return response


@pytest.fixture
def write_csv(tmp_path):
    def write(headers=REQUIRED_CSV_HEADERS, rows=(), encoding="utf-8"):
        path = tmp_path / "violations.csv"
        with path.open("w", encoding=encoding, newline="") as output:
            writer = csv.writer(output)
            writer.writerow(headers)
            writer.writerows(rows)
        return path

    return write


@pytest.mark.parametrize("with_length", [False, True])
def test_streamed_download(tmp_path, response, with_length):
    body = b"first,second\n"
    if with_length:
        response.headers = {"Content-Length": str(len(body))}
    destination = tmp_path / "violations.csv"

    assert bulk.download_csv(destination) == destination
    assert destination.read_bytes() == body
    assert not list(tmp_path.glob("*.part"))
    bulk.requests.get.assert_called_once_with(
        CSV_EXPORT_URL,
        stream=True,
        timeout=(30, 300),
        headers={"Accept-Encoding": "identity"},
    )
    response.raise_for_status.assert_called_once()
    response.iter_content.assert_called_once_with(chunk_size=1024 * 1024)
    response.__exit__.assert_called_once()


@pytest.mark.parametrize(
    ("headers", "chunks", "status", "message"),
    [
        ({}, [], 200, "empty"),
        ({"Content-Length": "0"}, [], 200, "empty"),
        ({"Content-Length": "10"}, [b"short"], 200, "Incomplete download"),
        ({"Content-Length": "1"}, [b"long"], 200, "exceeds Content-Length"),
        ({"Content-Length": "invalid"}, [b"data"], 200, "Invalid Content-Length"),
        ({"Content-Length": "-1"}, [b"data"], 200, "Invalid Content-Length"),
        ({"Content-Length": ""}, [b"data"], 200, "Invalid Content-Length"),
        ({"Content-Encoding": "gzip"}, [b"data"], 200, "compressed"),
        ({}, [b"data"], 206, "Expected HTTP 200"),
    ],
)
def test_rejected_download_cleanup(tmp_path, response, headers, chunks, status, message):
    response.headers = headers
    response.status_code = status
    response.iter_content.return_value = iter(chunks)
    destination = tmp_path / "violations.csv"

    with pytest.raises(ValueError, match=message):
        bulk.download_csv(destination)

    assert not destination.exists()
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize(
    "error", [requests.HTTPError, requests.ConnectionError, requests.ReadTimeout,
              requests.exceptions.ChunkedEncodingError]
)
def test_http_failure_cleanup(tmp_path, response, error):
    if error is requests.HTTPError:
        response.raise_for_status.side_effect = error("failed response")
    elif error is requests.ConnectionError:
        bulk.requests.get.side_effect = error("connection failed")
    else:
        def interrupted():
            yield b"partial data"
            raise error("interrupted stream")

        response.iter_content.return_value = interrupted()

    destination = tmp_path / "violations.csv"
    with pytest.raises(error):
        bulk.download_csv(destination)
    assert not destination.exists()
    assert not list(tmp_path.glob("*.part"))


def test_existing_completed_file_is_preserved(tmp_path, response):
    destination = tmp_path / "violations.csv"
    destination.write_bytes(b"existing data")
    unrelated = tmp_path / "other-download.part"
    unrelated.write_bytes(b"another downloader")

    with pytest.raises(FileExistsError):
        bulk.download_csv(destination)

    bulk.requests.get.assert_not_called()
    assert destination.read_bytes() == b"existing data"
    assert unrelated.read_bytes() == b"another downloader"


def test_destination_created_during_download_is_preserved(tmp_path, response):
    destination = tmp_path / "violations.csv"

    def competing_download():
        yield b"our data"
        destination.write_bytes(b"competing completed data")

    response.iter_content.return_value = competing_download()
    with pytest.raises(FileExistsError):
        bulk.download_csv(destination)

    assert destination.read_bytes() == b"competing completed data"
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize("operation", ["fsync", "link"])
def test_filesystem_failure_cleanup(tmp_path, response, monkeypatch, operation):
    monkeypatch.setattr(bulk.os, operation, Mock(side_effect=OSError("disk failure")))
    destination = tmp_path / "violations.csv"

    with pytest.raises(OSError, match="disk failure"):
        bulk.download_csv(destination)

    assert not destination.exists()
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize(
    ("headers", "message"),
    [
        (None, "missing or empty"),
        ([], "missing or empty"),
        ([""], "missing or empty"),
        (REQUIRED_CSV_HEADERS[1:], "Missing required CSV headers: ViolationID"),
        ((*REQUIRED_CSV_HEADERS, "ViolationID"), "Duplicate CSV headers: ViolationID"),
        ((*REQUIRED_CSV_HEADERS, "Extra", "Extra"), "Duplicate CSV headers: Extra"),
    ],
)
def test_invalid_headers(headers, message):
    with pytest.raises(ValueError, match=message):
        bulk.validate_column_headers(headers)


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
@pytest.mark.parametrize("reordered", [False, True])
def test_canonical_extraction_preserves_values(write_csv, encoding, reordered):
    values = {header: f"raw-{index}" for index, header in enumerate(REQUIRED_CSV_HEADERS)}
    values.update(
        ViolationID="000123",
        HouseNumber="  12 A  ",
        Postcode="",
        RentImpairing="not-normalized",
        NOVDescription='Repair, including "quoted" text\r\nand a second line',
    )
    headers = list(REQUIRED_CSV_HEADERS)
    if reordered:
        headers = ["Extra", *reversed(headers)]
    row = [values.get(header, "ignored") for header in headers]
    path = write_csv(headers, [row], encoding)

    records = list(bulk.iter_csv_rows(path))

    assert records == [tuple(values[header] for header in REQUIRED_CSV_HEADERS) + (None,)]
    assert len(records[0]) == 27
    assert path.exists()


@pytest.mark.parametrize("problem", ["short", "long", "missing_extra", "bad_quote"])
def test_malformed_records(write_csv, problem):
    headers = list(REQUIRED_CSV_HEADERS)
    row = ["value"] * len(headers)
    if problem == "short":
        row.pop()
    elif problem == "long":
        row.append("unexpected")
    elif problem == "missing_extra":
        headers.append("Extra")
    path = write_csv(headers, [row] if problem != "bad_quote" else [])
    if problem == "bad_quote":
        with path.open("a", encoding="utf-8", newline="") as output:
            output.write('"unterminated description\n')

    with pytest.raises(ValueError, match="Malformed CSV|missing or excess fields"):
        list(bulk.iter_csv_rows(path))


def test_empty_file_rejected(tmp_path):
    path = tmp_path / "empty.csv"
    path.touch()
    with pytest.raises(ValueError, match="missing or empty"):
        next(bulk.iter_csv_rows(path))


def test_headers_validated_before_yield(write_csv):
    path = write_csv(REQUIRED_CSV_HEADERS[1:], [["value"] * 25])
    with pytest.raises(ValueError, match="Missing required CSV headers"):
        next(bulk.iter_csv_rows(path))


def test_header_only_file(write_csv):
    assert list(bulk.iter_csv_rows(write_csv())) == []


@pytest.mark.parametrize("ending", ["exhaustion", "failure", "close"])
def test_streaming_and_file_closure(write_csv, monkeypatch, ending):
    row = ["value"] * len(REQUIRED_CSV_HEADERS)
    path = write_csv(rows=[row, row[:-1] if ending == "failure" else row])
    opened = []
    original_open = Path.open

    def track_open(self, *args, **kwargs):
        file = original_open(self, *args, **kwargs)
        if self == path:
            opened.append(file)
        return file

    monkeypatch.setattr(Path, "open", track_open)
    records = bulk.iter_csv_rows(path)
    assert not opened
    assert next(records) == tuple(row) + (None,)
    assert not opened[0].closed

    if ending == "failure":
        with pytest.raises(ValueError, match="missing or excess fields"):
            next(records)
    elif ending == "close":
        records.close()
    else:
        assert list(records) == [tuple(row) + (None,)]

    assert opened[0].closed
    assert path.exists()
