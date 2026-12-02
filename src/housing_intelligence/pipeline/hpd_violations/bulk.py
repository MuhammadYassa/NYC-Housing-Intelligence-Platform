"""Stream HPD violations CSV downloads and local records."""

import csv
import os
import tempfile
from collections import Counter
from collections.abc import Iterator, Sequence
from pathlib import Path

import requests

from .source import COLUMN_MAPPINGS, CSV_EXPORT_URL, REQUIRED_CSV_HEADERS


def download_csv(destination: Path) -> Path:
    """Download into an existing directory without replacing a completed file."""
    if destination.exists():
        raise FileExistsError(f"Destination already exists: {destination}")

    descriptor, name = tempfile.mkstemp(
        prefix=f"{destination.name}.",
        suffix=".part",
        dir=destination.parent,
    )
    temporary = Path(name)

    try:
        with os.fdopen(descriptor, "wb") as output:
            with requests.get(
                CSV_EXPORT_URL,
                stream=True,
                timeout=(30, 300),
                headers={"Accept-Encoding": "identity"},
            ) as response:
                response.raise_for_status()
                if response.status_code != 200:
                    raise ValueError(
                        f"Expected HTTP 200, received {response.status_code}"
                    )
                if (
                    response.headers.get("Content-Encoding", "identity").lower()
                    != "identity"
                ):
                    raise ValueError("Unexpected compressed CSV response")

                length = response.headers.get("Content-Length")
                expected = None
                if length is not None:
                    if not length.isascii() or not length.isdecimal():
                        raise ValueError("Invalid Content-Length header")
                    expected = int(length)

                received = 0
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    received += len(chunk)
                    if expected is not None and received > expected:
                        raise ValueError("Download exceeds Content-Length")
                    output.write(chunk)

                if received == 0:
                    raise ValueError("Downloaded CSV is empty")
                if expected is not None and received != expected:
                    raise ValueError(
                        "Incomplete download: size differs from Content-Length"
                    )

            output.flush()
            os.fsync(output.fileno())

        # Exclusive publication also protects against a competing downloader.
        os.link(temporary, destination)
        return destination
    finally:
        temporary.unlink(missing_ok=True)


def validate_column_headers(fieldnames: Sequence[str] | None) -> None:
    """Require selected headers while allowing extras and different ordering."""
    if not fieldnames or not any(fieldnames):
        raise ValueError("CSV header row is missing or empty")

    duplicates = sorted(
        name for name, count in Counter(fieldnames).items() if count > 1
    )
    if duplicates:
        raise ValueError(f"Duplicate CSV headers: {', '.join(duplicates)}")

    missing = sorted(set(REQUIRED_CSV_HEADERS) - set(fieldnames))
    if missing:
        raise ValueError(f"Missing required CSV headers: {', '.join(missing)}")


def iter_csv_rows(path: Path) -> Iterator[tuple[str | None, ...]]:
    """Yield staging tuples; close the generator if consumption stops early."""
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        try:
            validate_column_headers(reader.fieldnames)

            for row in reader:
                if None in row or any(value is None for value in row.values()):
                    raise ValueError(
                        f"CSV record ending at line {reader.line_num} "
                        "has missing or excess fields"
                    )

                yield tuple(
                    row[header] if header is not None else None
                    for header, _, _ in COLUMN_MAPPINGS
                )
        except csv.Error as error:
            raise ValueError(
                f"Malformed CSV near line {reader.line_num}: {error}"
            ) from error
