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
