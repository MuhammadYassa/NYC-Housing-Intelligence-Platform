"""Small mocked response pages, never the live dataset."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, Mock

import pytest
import requests

from housing_intelligence.pipeline.hpd_violations import incremental
from housing_intelligence.pipeline.hpd_violations.source import API_SELECT, JSON_API_URL

START = datetime(2026, 1, 1, tzinfo=UTC)
END = START + timedelta(days=1)


def response(body, status=200, headers=None):
    result = MagicMock()
    result.__enter__.return_value = result
    result.status_code = status
    result.headers = headers or {}
    result.json.return_value = body
    if status >= 400:
        result.raise_for_status.side_effect = requests.HTTPError(str(status))
    return result


@pytest.fixture
def http(monkeypatch):
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setattr(incremental.requests, "Session", Mock(return_value=session))
    monkeypatch.setattr(incremental.time, "sleep", Mock())
    return session


def test_nonconsecutive_pages_continue_past_short_page(http):
    http.get.side_effect = [
        response([{"violationid": "1"}, {"violationid": "103"}]),
        response([{"violationid": "7000", "ordernumber": "0001"}]),
        response([]),
    ]
    rows = list(incremental.iter_api_rows(START, END, page_size=2))
    assert [r[0] for r in rows] == ["1", "103", "7000"]
    assert rows[2][16] == "0001" and rows[0][1:] == (None,) * 26
    calls = http.get.call_args_list
    assert len(calls) == 3
    for call, last in zip(calls, [0, 103, 7000]):
        assert call.args == (JSON_API_URL,)
        assert call.kwargs["timeout"] == (10, 120)
        assert call.kwargs["params"] == {
            "$select": API_SELECT,
            "$limit": 2,
            "$order": "violationid ASC",
            "$where": f":updated_at >= '{START.isoformat()}' AND :updated_at < '{END.isoformat()}' AND violationid > {last}",
        }


def test_empty_array_is_success(http):
    http.get.return_value = response([])
    assert list(incremental.iter_api_rows(START, END)) == []
    http.get.assert_called_once()
    assert http.get.call_args.kwargs["params"]["$limit"] == 10000


@pytest.mark.parametrize(
    "failure",
    [
        requests.ConnectionError,
        requests.ReadTimeout,
        requests.exceptions.ChunkedEncodingError,
    ],
)
def test_transport_failure_retries_only_current_page(http, failure):
    http.get.side_effect = [
        response([{"violationid": "9"}]),
        failure("transient"),
        response([]),
    ]
    assert len(list(incremental.iter_api_rows(START, END))) == 1
    assert http.get.call_args_list[1] == http.get.call_args_list[2]
    incremental.time.sleep.assert_called_once_with(1.0)


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_http_retry_after(http, status):
    http.get.side_effect = [
        response(None, status, {"Retry-After": "120"}),
        response([]),
    ]
    assert list(incremental.iter_api_rows(START, END)) == []
    incremental.time.sleep.assert_called_once_with(60.0)


@pytest.mark.parametrize("failure", [requests.Timeout("timeout"), response(None, 503)])
def test_attempt_budget(http, failure):
    http.get.side_effect = [failure] * 3
    with pytest.raises(requests.RequestException):
        list(incremental.iter_api_rows(START, END))
    assert http.get.call_count == 3
    assert [c.args[0] for c in incremental.time.sleep.call_args_list] == [1, 2]


def test_body_read_failure_is_retried(http):
    bad = response([])
    bad.json.side_effect = requests.ConnectionError("body interrupted")
    http.get.side_effect = [bad, response([])]
    assert list(incremental.iter_api_rows(START, END)) == []
    assert http.get.call_count == 2


@pytest.mark.parametrize(
    "body",
    [
        None,
        {},
        "",
        [None],
        ["record"],
        [{}],
        [{"violationid": "0"}],
        [{"violationid": "1.5"}],
        [{"violationid": True}],
        [{"violationid": "9223372036854775808"}],
        [{"violationid": "3", "bin": {}}],
        [{"violationid": "2"}, {"violationid": "2"}],
        [{"violationid": "9"}, {"violationid": "1"}],
    ],
)
def test_malformed_pages_fail_without_retry(http, body):
    http.get.return_value = response(body)
    with pytest.raises(ValueError):
        list(incremental.iter_api_rows(START, END))
    http.get.assert_called_once()
    incremental.time.sleep.assert_not_called()


def test_json_decode_error_is_not_retried(http):
    bad = response(None)
    bad.json.side_effect = requests.exceptions.JSONDecodeError("empty", "", 0)
    http.get.return_value = bad
    with pytest.raises(ValueError):
        list(incremental.iter_api_rows(START, END))
    http.get.assert_called_once()


def test_regression_across_pages(http):
    http.get.side_effect = [
        response([{"violationid": "100"}]),
        response([{"violationid": "99"}]),
    ]
    with pytest.raises(ValueError, match="Non-increasing"):
        list(incremental.iter_api_rows(START, END))


def test_invalid_later_row_is_checked_before_page_is_yielded(http):
    http.get.return_value = response([{"violationid": "1"}, {}])
    with pytest.raises(ValueError):
        next(incremental.iter_api_rows(START, END))


def test_permanent_http_failure(http):
    http.get.return_value = response(None, 403)
    with pytest.raises(requests.HTTPError):
        list(incremental.iter_api_rows(START, END))
    http.get.assert_called_once()


@pytest.mark.parametrize(
    "start,end,size",
    [
        (START.replace(tzinfo=None), END, 10),
        (START, START, 10),
        (END, START, 10),
        (START, END, 0),
        (START, END, 1.5),
    ],
)
def test_invalid_arguments(http, start, end, size):
    with pytest.raises(ValueError):
        list(incremental.iter_api_rows(start, end, page_size=size))
    http.get.assert_not_called()


def test_oversized_page(http):
    http.get.return_value = response([{"violationid": "1"}, {"violationid": "2"}])
    with pytest.raises(ValueError, match="page size"):
        list(incremental.iter_api_rows(START, END, page_size=1))
