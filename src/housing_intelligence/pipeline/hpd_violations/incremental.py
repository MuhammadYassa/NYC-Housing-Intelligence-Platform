"""Page through a fixed Socrata update window;"""

import math
import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import requests

from .source import API_SELECT, JSON_API_FIELDS, JSON_API_URL

RETRY_STATUSES = {429, 500, 502, 503, 504}


def require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError("Extraction boundaries must be timezone-aware UTC timestamps")
    return value.astimezone(UTC)


def _retry_delay(header: str | None, attempt: int) -> float:
    if header:
        try:
            delay = (
                float(header)
                if header.isdecimal()
                else (parsedate_to_datetime(header) - datetime.now(UTC)).total_seconds()
            )
            return min(60.0, max(0.0, delay))
        except (ValueError, TypeError, OverflowError):
            pass
    return float(2**attempt)


def _fetch_page(session: requests.Session, params: dict[str, str | int]) -> list:
    """Retry the complete response read before exposing any records to COPY."""
    for attempt in range(3):
        delay = float(2**attempt)
        try:
            with session.get(
                JSON_API_URL, params=params, timeout=(10, 120)
            ) as response:
                if response.status_code in RETRY_STATUSES and attempt < 2:
                    delay = _retry_delay(response.headers.get("Retry-After"), attempt)
                else:
                    response.raise_for_status()
                    if response.status_code != 200:
                        raise ValueError(
                            f"Expected HTTP 200, received {response.status_code}"
                        )
                    # Requests' default non-streaming read also happens within this try.
                    body = response.json()
                    if not isinstance(body, list):
                        raise ValueError("Expected a JSON array of HPD records")
                    return body
        except (
            requests.ConnectionError,
            requests.Timeout,
            requests.exceptions.ChunkedEncodingError,
        ):
            if attempt == 2:
                raise
        time.sleep(delay)
    raise RuntimeError("Page request attempts exhausted")


def iter_api_rows(
    start_time: datetime, end_time: datetime, *, page_size: int = 10_000
) -> Iterator[tuple[str | None, ...]]:
    start_time, end_time = require_utc(start_time), require_utc(end_time)
    if start_time >= end_time:
        raise ValueError("Extraction start must precede end")
    if type(page_size) is not int or page_size <= 0:
        raise ValueError("Page size must be a positive integer")
    window = (
        f":updated_at >= '{start_time.isoformat()}' "
        f"AND :updated_at < '{end_time.isoformat()}'"
    )
    last_id = 0
    with requests.Session() as session:
        while True:
            params: dict[str, str | int] = {
                "$select": API_SELECT,
                "$limit": page_size,
                "$order": "violationid ASC",
                "$where": f"{window} AND violationid > {last_id}",
            }
            page = _fetch_page(session, params)
            if not page:
                return
            if len(page) > page_size:
                raise ValueError("API response exceeds the requested page size")
            records = []
            for record in page:
                if not isinstance(record, dict):
                    raise ValueError("Expected a JSON object for each HPD record")
                values: list[str | None] = []
                for field in JSON_API_FIELDS:
                    value = record.get(field)
                    if value is None or isinstance(value, str):
                        values.append(value)
                    elif type(value) is int or (
                        type(value) is float and math.isfinite(value)
                    ):
                        values.append(str(value))
                    else:
                        raise ValueError(f"Invalid JSON value for {field}")
                identifier = values[0]
                if identifier is None or re.fullmatch(r"[0-9]+", identifier) is None:
                    raise ValueError("Missing or malformed pagination violationid")
                current_id = int(identifier)
                if not last_id < current_id <= 9_223_372_036_854_775_807:
                    raise ValueError(
                        "Non-increasing or out-of-range pagination violationid"
                    )
                last_id = current_id
                records.append(tuple(values))
            # Validate the entire page before yielding any of its records.
            yield from records
