from unittest.mock import patch
from urllib.error import HTTPError

import pandas as pd
import pytest
import time_machine

from gridstatus import ISONE
from gridstatus.base import Markets, NoDataFoundException, NotSupported
from gridstatus.isone import _localize_times, _make_request
from gridstatus.isone_constants import (
    ISONE_ENERGY_OFFERS_COLUMNS,
    ISONE_OFFER_SEGMENT_COLUMNS,
)
from gridstatus.isone_utils import build_offer_curve
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.decorators import with_markets
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

api_vcr = setup_vcr(
    source="isone",
    record_mode=RECORD_MODE,
)

# toggle for debugging
VERBOSE = False

# NOTE(kladar): Enumming the DST boundaries for all past and future DST transitions
# would be a good idea.
DST_BOUNDARIES = [
    "Mar 13, 2022",
    "Nov 6, 2022",
]


class TestISONE(BaseTestISO):
    iso = ISONE()

    @pytest.mark.parametrize(
        "method,arguments",
        [
            ("get_btm_solar", {}),
            ("get_fuel_mix", {}),
            ("get_lmp", {"market": Markets.REAL_TIME_5_MIN}),
            ("get_lmp", {"market": Markets.REAL_TIME_HOURLY}),
            ("get_lmp_real_time_5_min", {}),
            ("get_lmp_real_time_hourly", {}),
            ("get_load", {}),
            ("get_load_forecast", {}),
            ("get_reserve_zone_prices_designations_real_time_5_min_final", {}),
            ("get_solar_forecast", {}),
            ("get_wind_forecast", {}),
        ],
    )
    def test_latest_not_supported(self, method, arguments):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest", **arguments)

    def _unpublished_day(self) -> pd.Timestamp:
        return self.local_start_of_today() + pd.DateOffset(days=2)

    """get_fuel_mix"""

    def test_get_fuel_mix_unpublished_raises_no_data_found(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_fuel_mix(self._unpublished_day())

    def test_get_fuel_mix_nov_7_2022(self):
        data = self.iso.get_fuel_mix(date="Nov 7, 2022")
        # make sure no nan values are returned
        # nov 7 is a known data where nan values are returned
        assert not data.isna().any().any()

    def test_fuel_mix_across_dst_transition(self):
        # these dates are across the DST transition
        # and caused a bug in the past
        date = (
            pd.Timestamp("2023-11-05 06:50:00+0000", tz="UTC"),
            pd.Timestamp("2023-11-05 21:34:46.206808+0000", tz="UTC"),
        )
        df = self.iso.get_fuel_mix(date=date)
        self._check_fuel_mix(df)

    @pytest.mark.parametrize("date", DST_BOUNDARIES)
    def test_get_fuel_mix(self, date):
        self.iso.get_fuel_mix(date=date, verbose=VERBOSE)

    """get_btm_solar"""

    def test_get_btm_solar(self):
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_btm_solar(date="today", verbose=VERBOSE)
            today = self.local_today()

        assert (df["Time"].dt.date == today).all()
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "BTM Solar",
        ]
        self._check_time_columns(df, "interval")

    def test_get_btm_solar_unpublished_raises_no_data_found(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_btm_solar(self._unpublished_day())

    def test_get_btm_solar_range(self):
        # ISO-NE drops old system load data, so use recent days
        end = self.local_start_of_today() - pd.DateOffset(days=2)
        start = end - pd.DateOffset(days=2)
        df = self.iso.get_btm_solar(date=(start, end), verbose=VERBOSE)

        assert df["Interval Start"].min() == start

        assert df.shape[0] == df.drop_duplicates().shape[0]

        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "BTM Solar",
        ]
        self._check_time_columns(df, "interval")

    """get_lmp"""

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
    )
    def test_lmp_date_range(self, market):
        super().test_lmp_date_range(market=market)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
    )
    def test_get_lmp_historical(self, market):
        super().test_get_lmp_historical(market=market)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
    )
    def test_get_lmp_today(self, market):
        super().test_get_lmp_today(market=market)

    def test_get_lmp_real_time_5_min_today(self):
        # The rolling file still has yesterday's intervals after midnight, so go back
        # a day further than that
        midnight = self.local_start_of_today() - pd.DateOffset(days=2)
        with time_machine.travel(midnight.replace(hour=14)):
            df = self.iso.get_lmp_real_time_5_min("today")

        # Files cover four hours each, so at 14:00 three are out
        assert df["Interval Start"].min() == midnight
        assert df["Interval End"].max() == midnight.replace(hour=12)

    def test_get_lmp_real_time_5_min_unpublished_raises_no_data_found(self):
        with time_machine.travel(self._unpublished_day() + pd.Timedelta(minutes=5)):
            with pytest.raises(NoDataFoundException):
                self.iso.get_lmp_real_time_5_min("today")

    @pytest.mark.parametrize("date", DST_BOUNDARIES)
    @pytest.mark.parametrize(
        "market",
        [
            Markets.REAL_TIME_5_MIN,
            Markets.REAL_TIME_HOURLY,
            Markets.DAY_AHEAD_HOURLY,
        ],
    )
    def test_get_lmp_dst_boundaries(self, date, market):
        self.iso.get_lmp(
            date=date,
            market=market,
            verbose=VERBOSE,
        )

    def test_get_lmp_real_time_no_intervals_gets_current_data(self):
        # Take the day from the rolling data, since a new day starts with none
        rolling = _make_request(
            "https://www.iso-ne.com/transform/csv/fiveminlmp/currentrollinginterval",
            skiprows=[0, 1, 2, 4],
            verbose=VERBOSE,
        )
        newest = _localize_times(
            pd.to_datetime(rolling["Local Time"].drop_duplicates()),
        ).max()
        assert newest > self.local_now() - pd.Timedelta(minutes=20)

        # Mock the method _select_intervals_for_data_request in the class to return []
        with (
            time_machine.travel(newest + pd.Timedelta(minutes=1)),
            patch.object(
                self.iso,
                "_select_intervals_for_data_request",
                return_value=[],
            ),
        ):
            df = self.iso.get_lmp(
                date="today",
                market=Markets.REAL_TIME_5_MIN,
                verbose=VERBOSE,
            )

        # Rolling data goes back 4 hours, and only the current day's is returned
        midnight = newest.normalize()
        assert midnight <= df["Interval Start"].min()
        assert df["Interval Start"].min() <= max(
            midnight,
            newest - pd.Timedelta(hours=3),
        )
        assert df["Interval Start"].max() >= newest

    def test_get_lmp_real_time_historical_failed_download_raises(self):
        # Skipping the file would return the day with four hours missing
        with (
            patch(
                "gridstatus.isone.pd.read_csv",
                side_effect=HTTPError("url", 503, "Service Unavailable", None, None),
            ),
            pytest.raises(HTTPError, match="503"),
        ):
            self.iso.get_lmp_real_time_5_min(date="2024-01-01", verbose=VERBOSE)

    def test_get_lmp_real_time_historical_no_data(self):
        with patch(
            "gridstatus.isone.pd.read_csv",
            side_effect=HTTPError("url", 404, "Not Found", None, None),
        ):
            with pytest.raises(
                NoDataFoundException,
                match="No REAL_TIME_5_MIN LMP data found for 2024-01-01",
            ):
                self.iso.get_lmp_real_time_5_min(
                    date="2024-01-01",
                    verbose=VERBOSE,
                )

    """get_load"""

    def test_get_load_unpublished_raises_no_data_found(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_load(self._unpublished_day())

    @pytest.mark.parametrize(
        "month,sunday,hours",
        [(3, 2, 23), (11, 1, 25)],
        ids=["clocks_go_forward", "clocks_go_back"],
    )
    def test_get_load_dst_boundaries(self, month, sunday, hours):
        # ISO-NE drops load after about two years, so use the latest change
        yesterday = self.local_start_of_today() - pd.DateOffset(days=1)
        changes = [
            self.local_start_of_day(
                pd.date_range(f"{year}-{month:02}-01", periods=sunday, freq="W-SUN")[
                    -1
                ],
            )
            for year in (yesterday.year - 1, yesterday.year)
        ]
        date = max(change for change in changes if change <= yesterday)
        with api_vcr.use_cassette(f"test_get_load_dst_{date.date()}.yaml"):
            df = self.iso.get_load(date=date, verbose=VERBOSE)

        expected = pd.date_range(date, periods=hours * 12, freq="5min")
        assert df["Interval Start"].tolist() == expected.tolist()

    """get_load_forecast"""

    @pytest.mark.parametrize("date", DST_BOUNDARIES)
    def test_get_load_forecast(self, date):
        self.iso.get_load_forecast(date=date, verbose=VERBOSE)

    @staticmethod
    def _serve_load_forecast(first_day, end, series, verbose):
        """The source returns the first and last day of a request."""
        days = {pd.Timestamp(day).normalize() for day in (first_day, end)}
        return pd.concat(
            [
                pd.DataFrame(
                    {
                        "Time": pd.date_range(
                            day,
                            day + pd.DateOffset(days=1),
                            freq="h",
                            inclusive="left",
                        ),
                        "Forecast Time": day,
                        "Load Forecast": 1.0,
                    },
                )
                for day in sorted(days)
            ],
        )

    @pytest.mark.parametrize(
        "date,hours",
        [("2026-07-15", 48), ("2025-11-02", 49), ("2026-03-08", 47)],
    )
    def test_get_load_forecast_single_date_has_two_days(self, date, hours):
        with patch.object(
            self.iso,
            "_get_system_load",
            side_effect=self._serve_load_forecast,
        ):
            df = self.iso.get_load_forecast(date)

        expected = pd.date_range(self.local_start_of_day(date), periods=hours, freq="h")
        assert df["Interval Start"].tolist() == expected.tolist()

    def test_get_load_forecast_range_has_each_hour_once(self):
        with patch.object(
            self.iso,
            "_get_system_load",
            side_effect=self._serve_load_forecast,
        ):
            df = self.iso.get_load_forecast("2026-07-14", end="2026-07-17")

        expected = pd.date_range(
            self.local_start_of_day("2026-07-14"),
            self.local_start_of_day("2026-07-17"),
            freq="h",
            inclusive="left",
        )
        assert df["Interval Start"].tolist() == expected.tolist()

    """get_wind_forecast"""

    def test_get_wind_forecast_today(self):
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_wind_forecast(date="today", verbose=VERBOSE)
            today = self.local_start_of_today()

        self._check_solar_or_wind_forecast(df, "Wind", report_dates=[today])

    def test_get_wind_forecast_unpublished_raises_no_data_found(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_wind_forecast(self._unpublished_day())

    def test_get_wind_forecast_historical_date_range(self):
        end = self.local_start_of_today() - pd.DateOffset(days=2)
        report_dates = [end - pd.DateOffset(days=days) for days in (3, 2, 1)]

        df = self.iso.get_wind_forecast(date=(report_dates[0], end), verbose=VERBOSE)

        self._check_solar_or_wind_forecast(df, "Wind", report_dates=report_dates)

    # The clocks change during the first two reports. ISO-NE left the last day out of
    # the third.
    @pytest.mark.parametrize(
        "date",
        ["2026-03-07", "2026-10-31", "2026-12-23"],
    )
    def test_get_wind_forecast_historical_single_date(self, date):
        df = self.iso.get_wind_forecast(date=date, verbose=VERBOSE)

        self._check_solar_or_wind_forecast(
            df,
            "Wind",
            report_dates=[self.local_start_of_day(date)],
        )

    """get_solar_forecast"""

    def test_get_solar_forecast_today(self):
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_solar_forecast(date="today", verbose=VERBOSE)
            today = self.local_start_of_today()

        self._check_solar_or_wind_forecast(df, "Solar", report_dates=[today])

    def test_get_solar_forecast_unpublished_raises_no_data_found(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_solar_forecast(self._unpublished_day())

    def test_get_solar_forecast_historical_date_range(self):
        end = self.local_start_of_today() - pd.DateOffset(days=2)
        report_dates = [end - pd.DateOffset(days=days) for days in (3, 2, 1)]

        df = self.iso.get_solar_forecast(date=(report_dates[0], end), verbose=VERBOSE)

        self._check_solar_or_wind_forecast(df, "Solar", report_dates=report_dates)

    # The clocks change during the first two reports. ISO-NE left the last day out of
    # the third.
    @pytest.mark.parametrize(
        "date",
        ["2026-03-07", "2026-10-31", "2026-10-25"],
    )
    def test_get_solar_forecast_historical_single_date(self, date):
        df = self.iso.get_solar_forecast(date=date, verbose=VERBOSE)

        self._check_solar_or_wind_forecast(
            df,
            "Solar",
            report_dates=[self.local_start_of_day(date)],
        )

    """get_storage"""

    def test_get_storage_historical(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_historical()

    def test_get_storage_today(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_today()

    def _check_solar_or_wind_forecast(self, df, resource_type, report_dates):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            f"{resource_type} Forecast",
        ]
        self._check_time_columns(df, "interval", skip_column_named_time=True)

        # Due to a little thing called "night" solar forecast should go to zero
        # at some point in the day
        if resource_type == "Solar":
            assert df[f"{resource_type} Forecast"].min() == 0
        else:
            assert df[f"{resource_type} Forecast"].min() >= 0

        # Reports run hourly from 10:00 on their date to 10:00 seven days later. ISO-NE
        # leaves the last day out of some: 6 of 150 wind and 1 of 150 solar reports.
        reports = dict(list(df.groupby("Publish Time")["Interval Start"]))
        assert list(reports) == [date.replace(hour=10) for date in report_dates]
        for publish_time, interval_starts in reports.items():
            assert interval_starts.tolist() in [
                pd.date_range(
                    publish_time,
                    publish_time + pd.DateOffset(days=days),
                    freq="h",
                    inclusive="left",
                ).tolist()
                for days in (6, 7)
            ]

    @pytest.mark.skip("File is no longer accessible")
    def test_get_interconnection_queue(self):
        pass

    """utils"""

    def test_select_intervals_for_data_request(self):
        mock_now = pd.Timestamp("2024-01-01 21:00:00").tz_localize(
            self.iso.default_timezone,
        )

        with patch.object(ISONE, "local_now", return_value=mock_now):
            start = pd.Timestamp("2024-01-01 03:00:00").tz_localize(
                self.iso.default_timezone,
            )
            end = None

            assert self.iso._select_intervals_for_data_request(
                start,
                end,
                self.iso.lmp_real_time_intervals,
            ) == ["00-04", "04-08", "08-12", "12-16", "16-20"]

            start = pd.Timestamp("2024-01-01 07:00:00").tz_localize(
                self.iso.default_timezone,
            )
            end = pd.Timestamp("2024-01-01 20:00:00").tz_localize(
                self.iso.default_timezone,
            )

            assert self.iso._select_intervals_for_data_request(
                start,
                end,
                self.iso.lmp_real_time_intervals,
            ) == ["04-08", "08-12", "12-16", "16-20"]

            end = pd.Timestamp("2024-01-01 14:00:00").tz_localize(
                self.iso.default_timezone,
            )

            assert self.iso._select_intervals_for_data_request(
                start,
                end,
                self.iso.lmp_real_time_intervals,
            ) == ["04-08", "08-12"]

            start = pd.Timestamp("2024-01-01 22:00:00").tz_localize(
                self.iso.default_timezone,
            )
            end = pd.Timestamp("2024-01-01 23:00:00").tz_localize(
                self.iso.default_timezone,
            )

            assert (
                self.iso._select_intervals_for_data_request(
                    start,
                    end,
                    self.iso.lmp_real_time_intervals,
                )
                == []
            )

    """get_reserve_zone_prices_designations_real_time_5_min_final"""

    def _check_get_reserve_zone_prices_designations_real_time_5_min_final(self, df):
        """Helper method with common checks for reserve zone data"""
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Reserve Zone ID",
            "Reserve Zone Name",
            "Ten Min Spin Requirement",
            "Ten Min Requirement",
            "Total Requirement",
            "TMSR Designated MW",
            "TMNSR Designated MW",
            "TMOR Designated MW",
            "TMSR Clearing Price",
            "TMR Clearing Price",
            "Total Reserve Clearing Price",
        ]

        # Check that we have 5-minute intervals
        self._check_time_columns(df, "interval", skip_column_named_time=True)

        # Should have multiple reserve zones
        assert len(df["Reserve Zone ID"].unique()) > 1

        # Check data types
        # Reserve Zone ID can be int64 or object after concatenation
        assert df["Reserve Zone ID"].dtype in ["int64", "object"]
        assert df["Reserve Zone Name"].dtype == "object"
        for col in [
            "Ten Min Spin Requirement",
            "Ten Min Requirement",
            "Total Requirement",
            "TMSR Designated MW",
            "TMNSR Designated MW",
            "TMOR Designated MW",
            "TMSR Clearing Price",
            "TMR Clearing Price",
            "Total Reserve Clearing Price",
        ]:
            assert df[col].dtype == "float64"

        # Check intervals are 5 minutes
        intervals = (df["Interval End"] - df["Interval Start"]).unique()
        assert len(intervals) == 1
        assert intervals[0] == pd.Timedelta(minutes=5)

    def test_get_reserve_zone_prices_designations_real_time_5_min_final_date_range(
        self,
    ):
        # Test date range - decorator calls function once per day and concatenates results
        # So we should get data for all days in the range (inclusive of end date)
        # ISO-NE publishes final prices on business days, so a holiday weekend delays
        # them by most of a week
        start = self.local_start_of_today() - pd.DateOffset(days=10)
        end = start + pd.DateOffset(days=1)

        cassette_name = f"test_get_reserve_zone_prices_designations_real_time_5_min_final_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_reserve_zone_prices_designations_real_time_5_min_final(
                date=(start, end),
                verbose=VERBOSE,
            )

            self._check_get_reserve_zone_prices_designations_real_time_5_min_final(df)

        # Check exact start and end times for the date range
        # Decorator processes each day separately, then concatenates
        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end + pd.DateOffset(days=1)

    @pytest.mark.parametrize("date", DST_BOUNDARIES)
    def test_get_reserve_zone_prices_designations_real_time_5_min_final_dst_boundary(
        self,
        date,
    ):
        cassette_name = f"test_get_reserve_zone_prices_designations_real_time_5_min_final_dst_boundary_{date}"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_reserve_zone_prices_designations_real_time_5_min_final(
                date=date,
                verbose=VERBOSE,
            )

            self._check_get_reserve_zone_prices_designations_real_time_5_min_final(df)

        assert df["Interval Start"].min() == pd.Timestamp(date).tz_localize(
            self.iso.default_timezone,
        )
        assert df["Interval Start"].max() == pd.Timestamp(date).tz_localize(
            self.iso.default_timezone,
            # Use DateOffset to account for DST switch
        ) + pd.DateOffset(days=1, minutes=-5)


@pytest.mark.parametrize(
    "now,times,expected_utc_hours",
    [
        # During the first 1 AM hour, just after the clocks go back, during the second
        # 1 AM hour, with both hours, and with only the second hour left in the data
        ("2026-11-01 05:30Z", ["00:55", "01:25"], ["04:55", "05:25"]),
        ("2026-11-01 06:02Z", ["01:50", "01:55"], ["05:50", "05:55"]),
        ("2026-11-01 06:08Z", ["01:05"], ["06:05"]),
        ("2026-11-01 06:08Z", ["01:00", "01:55", "01:00"], ["05:00", "05:55", "06:00"]),
        ("2026-11-01 10:30Z", ["01:30", "05:25"], ["06:30", "10:25"]),
    ],
)
def test_localize_times_when_clocks_go_back(now, times, expected_utc_hours):
    with time_machine.travel(pd.Timestamp(now)):
        localized = _localize_times(
            pd.Series(pd.to_datetime([f"2026-11-01 {time}" for time in times])),
        )
    assert (
        localized.dt.tz_convert("UTC").dt.strftime("%H:%M").tolist()
        == expected_utc_hours
    )


class TestISONEEnergyOffers:
    iso = ISONE()

    @pytest.mark.parametrize(
        "start,end,hours",
        [
            ("2026-06-01", "2026-06-03", 48),
            ("2024-01-01", "2024-01-02", 24),
            ("2025-11-02", "2025-11-03", 25),
            ("2026-03-08", "2026-03-09", 23),
        ],
    )
    def test_energy_offers_day_ahead(self, start, end, hours):
        with api_vcr.use_cassette(f"energy_offers_day_ahead_{start}_{end}.yaml"):
            df = self.iso.get_energy_offers_day_ahead(date=(start, end), error="raise")
        assert list(df) == ISONE_ENERGY_OFFERS_COLUMNS
        assert df["Interval Start"].nunique() == hours
        assert df["Interval Start"].min() == pd.Timestamp(
            start,
            tz=self.iso.default_timezone,
        )
        assert df["Interval End"].max() == pd.Timestamp(
            end,
            tz=self.iso.default_timezone,
        )
        assert not df.duplicated(
            ["Interval Start", "Masked Lead Participant ID", "Masked Asset ID"],
        ).any()
        assert (
            (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta(hours=1)).all()
        )
        assert df["Masked Asset ID"].dtype == "int64"
        assert df["Energy Offer Curve"].map(type).eq(list).all()
        if start == "2026-06-01":
            first = df[
                df["Interval Start"]
                < pd.Timestamp("2026-06-02", tz=self.iso.default_timezone)
            ]
            assert len(first) == 8784
            assert first["Max Daily Award Limit"].gt(0).sum() == 1992
            row = first[
                (first["Masked Asset ID"] == 88115)
                & (first["Interval Start"].dt.hour == 0)
            ].iloc[0]
            assert row["Energy Offer Curve"] == [[0.1, 0.0], [3.9, 0.01]]
        if hours == 25:
            assert (
                df.loc[df["Interval Start"].dt.hour == 1, "Interval Start"].nunique()
                == 2
            )

    def test_energy_offers_day_ahead_unpublished_raises_no_data_found(self):
        with patch("gridstatus.isone.requests.Session") as session:
            response = session.return_value.__enter__.return_value.get.return_value
            response.status_code = 200
            response.headers = {"Content-Type": "text/csv"}
            response.content = b""
            with pytest.raises(NoDataFoundException):
                self.iso.get_energy_offers_day_ahead("2026-11-01")

    def test_reserve_zone_prices_real_time_5_min_final_unpublished(self):
        with patch("gridstatus.isone._make_request", return_value=pd.DataFrame()):
            with pytest.raises(NoDataFoundException):
                self.iso.get_reserve_zone_prices_designations_real_time_5_min_final(
                    "2026-11-01",
                )

    def test_energy_offers_day_ahead_reject_latest(self):
        with pytest.raises(ValueError, match="specific operating date"):
            self.iso.get_energy_offers_day_ahead("latest")


@pytest.mark.parametrize(
    "segments,expected",
    [
        ({}, []),
        ({"Segment 1 MW": 0.123, "Segment 1 Price": -2.345}, [[0.123, -2.345]]),
        (
            {
                "Segment 1 MW": 0,
                "Segment 1 Price": 0,
                "Segment 3 MW": 1.234,
                "Segment 3 Price": -4.567,
            },
            [[0.0, 0.0], [1.234, -4.567]],
        ),
    ],
)
def test_isone_offer_curve_preserves_precision_and_segment_order(segments, expected):
    df = pd.DataFrame([segments]).reindex(columns=ISONE_OFFER_SEGMENT_COLUMNS)
    assert build_offer_curve(df).iloc[0] == expected


def test_isone_offer_curve_rejects_incomplete_pair():
    df = pd.DataFrame([{"Segment 1 MW": 1.0}]).reindex(
        columns=ISONE_OFFER_SEGMENT_COLUMNS,
    )
    with pytest.raises(ValueError, match="both MW and Price"):
        build_offer_curve(df)
