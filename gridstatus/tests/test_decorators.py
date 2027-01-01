import pandas as pd
import pytest
import time_machine

from gridstatus import decorators
from gridstatus.base import Markets, NoDataFoundException
from gridstatus.decorators import (
    FiveMinOffset,
    pjm_update_dates,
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


def test_today_with_an_end_stops_at_the_end():
    with time_machine.travel("2026-06-10T18:00:00Z", tick=False):
        df = HourlySource().get_hours("today", end="2026-06-10 03:00")

    assert df["Interval Start"].iloc[0] == pd.Timestamp("2026-06-10", tz="US/Central")
    assert df["Interval End"].iloc[-1] == pd.Timestamp(
        "2026-06-10 03:00",
        tz="US/Central",
    )
    assert len(df) == 3


@pytest.mark.parametrize(
    "arguments",
    [{"date": "latest", "error": "raise"}, {"start": "latest"}],
)
def test_latest_accepts_the_date_range_arguments(arguments):
    df = LatestSource().get_data(**arguments)

    assert df["Date"].tolist() == ["latest"]


class LatestSource:
    default_timezone = "US/Central"

    @support_date_range("DAY_START")
    def get_data(self, date, end=None, verbose=False):
        return pd.DataFrame({"Date": [date]})


class SourceWithMissingDays:
    default_timezone = "US/Central"

    def __init__(self, errors_by_day):
        self.errors_by_day = errors_by_day

    @support_date_range("DAY_START")
    def get_days(self, date, end=None, verbose=False):
        error = self.errors_by_day.get(date.day)
        if error is not None:
            raise error
        return pd.DataFrame({"Interval Start": [date]})


def test_range_without_any_data_raises_no_data_found():
    no_data = NoDataFoundException("No file")

    with pytest.raises(NoDataFoundException, match="No data found between 2026-01-01"):
        SourceWithMissingDays({1: no_data, 2: no_data}).get_days(
            "2026-01-01",
            end="2026-01-03",
        )

    df = SourceWithMissingDays({1: no_data}).get_days("2026-01-01", end="2026-01-03")
    assert df["Interval Start"].tolist() == [
        pd.Timestamp("2026-01-02", tz="US/Central"),
    ]


def test_range_that_fails_raises_the_failure():
    source = SourceWithMissingDays(
        {1: ConnectionError("Connection reset"), 2: NoDataFoundException("No file")},
    )

    with pytest.raises(ConnectionError, match="Connection reset"):
        source.get_days("2026-01-01", end="2026-01-03")


def test_range_with_some_data_returns_it_despite_a_failure():
    source = SourceWithMissingDays({1: ConnectionError("Connection reset")})

    df = source.get_days("2026-01-01", end="2026-01-03")

    assert df["Interval Start"].tolist() == [
        pd.Timestamp("2026-01-02", tz="US/Central"),
    ]


def test_pjm_archive_split_keeps_the_day_the_clocks_change():
    # The archive starts 186 days back, on March 9, 2026, the day after a 23 hour day
    with time_machine.travel("2026-09-11T18:00:00Z", tick=False):
        dates = pjm_update_dates(
            [
                pd.Timestamp("2026-03-05", tz="US/Eastern"),
                pd.Timestamp("2026-03-12", tz="US/Eastern"),
            ],
            {"market": Markets.REAL_TIME_5_MIN, "self": PJMDates()},
        )

    assert dates == [
        pd.Timestamp("2026-03-05", tz="US/Eastern"),
        pd.Timestamp("2026-03-08 23:59", tz="US/Eastern"),
        None,
        pd.Timestamp("2026-03-09", tz="US/Eastern"),
        pd.Timestamp("2026-03-12", tz="US/Eastern"),
    ]


def test_pjm_range_that_ends_at_the_archive_date_stays_in_the_archive():
    # The archive starts 186 days back, on March 9, 2026
    start = pd.Timestamp("2026-03-05", tz="US/Eastern")
    archive_date = pd.Timestamp("2026-03-09", tz="US/Eastern")
    last_archived_minute = pd.Timestamp("2026-03-08 23:59", tz="US/Eastern")
    later = pd.Timestamp("2026-03-12", tz="US/Eastern")
    arguments = {"market": Markets.REAL_TIME_5_MIN, "self": PJMDates()}

    with time_machine.travel("2026-09-11T18:00:00Z", tick=False):
        assert pjm_update_dates([start, archive_date], arguments) == [
            start,
            last_archived_minute,
        ]
        assert pjm_update_dates([start, archive_date, later], arguments) == [
            start,
            last_archived_minute,
            None,
            archive_date,
            later,
        ]


class PJMDates:
    default_timezone = "US/Eastern"


class ThirtyOneDaySource:
    default_timezone = "US/Pacific"

    @support_date_range("31D")
    def get_chunks(self, date, end=None, verbose=False):
        return pd.DataFrame({"Interval Start": [date], "Interval End": [end]})


@pytest.mark.parametrize(
    "start, end",
    [
        # Crosses the start of daylight saving time on March 10, 2024
        ("2024-01-01", "2024-07-01"),
        # Crosses the end of daylight saving time on November 3, 2024
        ("2024-09-01", "2025-01-01"),
    ],
)
def test_whole_day_chunks_stay_at_local_midnight_across_a_clock_change(start, end):
    df = ThirtyOneDaySource().get_chunks(start=start, end=end)

    starts = df["Interval Start"]
    assert (starts == starts.dt.normalize()).all()
    assert (starts.diff().dropna().dt.round("D") == pd.Timedelta(days=31)).all()
    # The chunks cover the range with no gap and no overlap
    assert starts.iloc[0] == pd.Timestamp(start, tz="US/Pacific")
    assert df["Interval End"].iloc[-1] == pd.Timestamp(end, tz="US/Pacific")
    assert (df["Interval End"].iloc[:-1].values == starts.iloc[1:].values).all()


def test_whole_day_chunks_move_a_skipped_local_time_forward():
    # 02:30 does not exist on March 10, 2024 in US/Pacific
    dates = decorators.date_range_maker(
        pd.Timestamp("2024-03-09 02:30", tz="US/Pacific"),
        pd.Timestamp("2024-03-12 02:30", tz="US/Pacific"),
        freq="1D",
    )

    assert dates == [
        pd.Timestamp("2024-03-10 03:00", tz="US/Pacific"),
        pd.Timestamp("2024-03-11 02:30", tz="US/Pacific"),
    ]
