import ssl
import urllib.error

import pandas as pd
import pytest
import requests
import time_machine
import urllib3

from gridstatus.decorators import (
    FiveMinOffset,
    is_access_failure,
    support_date_range,
)

# todo test other offsets


def test_five_min_offset():
    before_dst = pd.Timestamp("2024-03-10 01:55:00", tz="US/Central")
    after = before_dst + FiveMinOffset()
    assert after == pd.Timestamp("2024-03-10 03:00:00", tz="US/Central")

    # also test other direction

    before_std = pd.Timestamp("2024-11-03 00:55:00", tz="US/Central") + pd.Timedelta(
        hours=1,
    )
    after = before_std + FiveMinOffset()
    assert after == pd.Timestamp("2024-11-03 00:55:00", tz="US/Central") + pd.Timedelta(
        hours=1,
        minutes=5,
    )


class HourlySource:
    default_timezone = "US/Central"

    @support_date_range("HOUR_START")
    def get_hours(self, date, end=None, verbose=False):
        return pd.DataFrame({"Interval Start": [date], "Interval End": [end]})


def test_today_spans_the_fall_back_day():
    # 8:00 CST on November 1, 2026, a 25 hour day
    with time_machine.travel("2026-11-01T14:00:00Z", tick=False):
        df = HourlySource().get_hours("today")

    assert len(df) == 25
    assert df["Interval Start"].iloc[0] == pd.Timestamp(
        "2026-11-01 00:00:00-05:00",
    ).tz_convert("US/Central")
    assert df["Interval End"].iloc[-1] == pd.Timestamp(
        "2026-11-02 00:00:00-06:00",
    ).tz_convert("US/Central")


def _requests_http_error(status_code):
    response = requests.Response()
    response.status_code = status_code
    return requests.HTTPError(f"{status_code} Error", response=response)


def _urllib_http_error(status_code):
    return urllib.error.HTTPError(
        "https://example.com",
        status_code,
        "Error",
        hdrs=None,
        fp=None,
    )


class FailingDailySource:
    """Fails on 2026-01-02 with ``failure`` and returns one row for other days."""

    default_timezone = "US/Central"

    def __init__(self, failure):
        self.failure = failure
        self.calls = []

    @support_date_range("DAY_START")
    def get_days(self, date, end=None, verbose=False):
        self.calls.append(date)
        if date.day == 2:
            raise self.failure
        return pd.DataFrame({"Interval Start": [date]})


def _wrapped_in_value_error(exc):
    try:
        raise exc
    except Exception as e:
        try:
            raise ValueError("scraper-specific wrapper") from e
        except ValueError as wrapped:
            return wrapped


ACCESS_FAILURES = {
    "requests_401": _requests_http_error(401),
    "requests_403": _requests_http_error(403),
    "urllib_401": _urllib_http_error(401),
    "urllib_403": _urllib_http_error(403),
    "requests_ssl": requests.exceptions.SSLError("certificate has expired"),
    "ssl_cert_verify": ssl.SSLCertVerificationError("certificate verify failed"),
    "urllib_url_ssl": urllib.error.URLError(ssl.SSLError("tlsv1 alert")),
    "urllib3_ssl": urllib3.exceptions.SSLError("bad handshake"),
    "wrapped_403": _wrapped_in_value_error(_requests_http_error(403)),
    "wrapped_ssl": _wrapped_in_value_error(
        requests.exceptions.SSLError("certificate has expired"),
    ),
}

OTHER_FAILURES = {
    "requests_404": _requests_http_error(404),
    "requests_500": _requests_http_error(500),
    "urllib_404": _urllib_http_error(404),
    "connection_error": requests.exceptions.ConnectionError("reset"),
    "value_error": ValueError("parse failed"),
    "key_error": KeyError("missing column"),
}


@pytest.mark.parametrize("failure", ACCESS_FAILURES.values(), ids=ACCESS_FAILURES)
def test_access_failures_raise_under_error_ignore(failure):
    source = FailingDailySource(failure)

    with pytest.raises(type(failure)) as exc_info:
        source.get_days(start="2026-01-01", end="2026-01-04", error="ignore")

    assert exc_info.value is failure
    # The range stops at the failing day instead of moving on
    assert len(source.calls) == 2


@pytest.mark.parametrize("failure", ACCESS_FAILURES.values(), ids=ACCESS_FAILURES)
def test_access_failures_raise_under_default_error(failure):
    with pytest.raises(type(failure)):
        FailingDailySource(failure).get_days(start="2026-01-01", end="2026-01-04")


@pytest.mark.parametrize("failure", OTHER_FAILURES.values(), ids=OTHER_FAILURES)
def test_other_failures_are_still_skipped_under_error_ignore(failure):
    source = FailingDailySource(failure)

    df = source.get_days(start="2026-01-01", end="2026-01-04", error="ignore")

    assert len(source.calls) == 3
    assert [ts.day for ts in df["Interval Start"]] == [1, 3]


@pytest.mark.parametrize("failure", OTHER_FAILURES.values(), ids=OTHER_FAILURES)
def test_other_failures_raise_under_error_raise(failure):
    with pytest.raises(type(failure)):
        FailingDailySource(failure).get_days(
            start="2026-01-01",
            end="2026-01-04",
            error="raise",
        )


@pytest.mark.parametrize("failure", ACCESS_FAILURES.values(), ids=ACCESS_FAILURES)
def test_is_access_failure_detects_access_failures(failure):
    assert is_access_failure(failure)


@pytest.mark.parametrize("failure", OTHER_FAILURES.values(), ids=OTHER_FAILURES)
def test_is_access_failure_ignores_other_failures(failure):
    assert not is_access_failure(failure)


def test_is_access_failure_handles_cyclic_chains():
    a = ValueError("a")
    b = ValueError("b")
    a.__context__ = b
    b.__context__ = a
    assert not is_access_failure(a)


def test_is_access_failure_ignores_http_error_without_response():
    assert not is_access_failure(requests.HTTPError("no response attached"))
