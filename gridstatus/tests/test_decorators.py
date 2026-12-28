import threading

import pandas as pd
import pytest
import time_machine

from gridstatus import decorators
from gridstatus.decorators import FiveMinOffset, support_date_range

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


class DailySource:
    default_timezone = "US/Central"

    def __init__(self, days_in_flight=1, failing_day=None):
        # Each call waits until this many calls are running at the same time
        self.all_in_flight = threading.Barrier(days_in_flight)
        self.failing_day = failing_day
        self.kept_connections = []

    @support_date_range("DAY_START")
    def get_days(self, date, end=None, verbose=False):
        self.all_in_flight.wait(timeout=10)
        self.kept_connections.append(
            hasattr(decorators._date_range_worker, "session"),
        )
        if date == self.failing_day:
            raise ValueError(f"No file for {date}")
        return pd.DataFrame({"Interval Start": [date]})


def test_max_workers_requests_chunks_at_the_same_time_in_date_order():
    one_at_a_time = DailySource().get_days("2026-03-01", end="2026-03-09")

    # Eight days by four workers: every call finds three others in flight
    source = DailySource(days_in_flight=4)
    df = source.get_days("2026-03-01", end="2026-03-09", max_workers=4)

    pd.testing.assert_frame_equal(df, one_at_a_time)
    assert df["Interval Start"].is_monotonic_increasing
    assert len(df) == 8
    assert all(source.kept_connections)


def test_one_worker_keeps_no_connection_open():
    source = DailySource()
    source.get_days("2026-03-01", end="2026-03-04")

    assert source.kept_connections == [False, False, False]


def test_max_workers_skips_or_raises_a_failing_chunk():
    failing_day = pd.Timestamp("2026-03-02", tz="US/Central")

    df = DailySource(failing_day=failing_day).get_days(
        "2026-03-01",
        end="2026-03-05",
        max_workers=2,
    )
    assert df["Interval Start"].dt.day.tolist() == [1, 3, 4]

    with pytest.raises(ValueError, match="No file for 2026-03-02"):
        DailySource(failing_day=failing_day).get_days(
            "2026-03-01",
            end="2026-03-05",
            max_workers=2,
            error="raise",
        )
