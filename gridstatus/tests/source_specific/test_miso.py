import time
from io import BytesIO
from unittest.mock import call, patch
from urllib.error import HTTPError

import numpy as np
import openpyxl
import pandas as pd
import pytest
import requests
import time_machine

from gridstatus import MISO, NotSupported
from gridstatus.base import Markets, NoDataFoundException
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.decorators import with_markets
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

miso_vcr = setup_vcr(
    source="miso",
    record_mode=RECORD_MODE,
)


class TestMISO(BaseTestISO):
    iso = MISO()

    test_dates = [
        ("2024-02-15", "2024-02-17"),
    ]

    # NOTE(kladar): Some constraint datasets are sparse, so make sure we have data for these tests
    constraint_dates = [
        ("2024-11-08", "2024-11-10"),
    ]

    public_api_url = "https://public-api.misoenergy.org/api"

    @pytest.mark.parametrize(
        "method",
        [
            "get_fuel_mix",
            "get_generation_outages_estimated",
            "get_generation_outages_forecast",
            "get_lmp_day_ahead_hourly_ex_ante",
            "get_lmp_day_ahead_hourly_ex_post",
            "get_lmp_real_time_5_min_final",
            "get_load",
            "get_load_forecast",
            "get_look_ahead_hourly",
            "get_solar_forecast",
            "get_wind_forecast",
            "get_zonal_load_hourly",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    def _wait_for_rows(self, read_feed, get_rows):
        """MISO empties its feeds when it moves them to the new day, until the first
        interval arrives a few minutes later. Wait for it, so that the tests always
        check real rows."""
        for _ in range(32):
            response = read_feed()
            if get_rows(response):
                break
            time.sleep(15)
        return response

    def _fuel_mix_feed_day(self, feed: str) -> pd.Timestamp:
        """The first day in a fuel mix feed. MISO moves the feeds to the new day some
        minutes after midnight, so tests set the clock by the feed they read."""
        feed_json = self.iso._get_json(f"{self.public_api_url}/FuelMix/{feed}")
        return self.iso._parse_fuel_mix(feed_json)["Interval Start"].min().normalize()

    def _lmp_feed_day(self, feed: str) -> pd.Timestamp:
        """The day in a 5-minute LMP feed, which labels intervals by their end."""
        url = f"{self.public_api_url}/MarketPricing/GetRealTimeFiveMinExPost/{feed}"
        feed_json = self._wait_for_rows(
            lambda: self.iso._get_json(url),
            lambda response: response["data"],
        )
        interval = feed_json["data"][0][feed_json["headers"].index("INTERVAL")]
        return self.local_start_of_day(interval)

    def _check_five_minute_intervals(self, intervals: pd.Series, day: pd.Timestamp):
        """Every interval is on the day. MISO leaves some out: 2026-12-16 had 273 of
        288 in the fuel mix."""
        assert set(intervals) <= set(pd.date_range(day, periods=288, freq="5min"))

    """get_fuel_mix"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_fuel_mix_date_or_start(self):
        pass

    def test_get_fuel_mix_historical(self):
        with pytest.raises(NotSupported):
            super().test_get_fuel_mix_historical()

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_fuel_mix_historical_with_date_range(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_fuel_mix_range_two_days_with_day_start_endpoint(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_fuel_mix_start_end_same_day(self):
        pass

    def _check_fuel_mix(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Battery Storage",
            "Coal",
            "Imports",
            "Natural Gas",
            "Nuclear",
            "Other",
            "Solar",
            "Wind",
        ]

        for col in [
            "Coal",
            "Imports",
            "Natural Gas",
            "Nuclear",
            "Other",
            "Solar",
            "Wind",
        ]:
            assert df.dtypes[col] == "Int64"

    def test_get_fuel_mix_today(self):
        with miso_vcr.use_cassette("test_get_fuel_mix_today.yaml"):
            day = self._fuel_mix_feed_day("Today")
            with time_machine.travel(day + pd.Timedelta(hours=12)):
                df = self.iso.get_fuel_mix("today")

        self._check_fuel_mix(df)
        self._check_five_minute_intervals(df["Interval Start"], day)

    def test_get_fuel_mix_yesterdays_date(self):
        with miso_vcr.use_cassette("test_get_fuel_mix_yesterday.yaml"):
            day = self._fuel_mix_feed_day("Yesterday")
            with time_machine.travel(day + pd.Timedelta(days=1, hours=12)):
                df = self.iso.get_fuel_mix(day)

        self._check_fuel_mix(df)
        self._check_five_minute_intervals(df["Interval Start"], day)
        assert df["Interval Start"].is_unique
        assert len(df) >= 240

    def test_get_fuel_mix_before_feeds_move_to_new_day(self):
        with miso_vcr.use_cassette("test_get_fuel_mix_before_feeds_move.yaml"):
            day = self._fuel_mix_feed_day("Today")
            with time_machine.travel(day + pd.Timedelta(days=1, minutes=1)):
                # Yesterday still holds the day before, and Today holds this day
                frames = [self.iso.get_fuel_mix(date) for date in ("today", day)]

        for df in frames:
            self._check_fuel_mix(df)
            assert not df.empty
            self._check_five_minute_intervals(df["Interval Start"], day)

    def test_get_fuel_mix_neither_feed_has_yesterday(self):
        with miso_vcr.use_cassette("test_get_fuel_mix_neither_feed.yaml"):
            day = self._fuel_mix_feed_day("Today") + pd.Timedelta(days=1)
            with time_machine.travel(day + pd.Timedelta(days=1, minutes=1)):
                with pytest.raises(NoDataFoundException):
                    self.iso.get_fuel_mix(day)

    def test_get_interconnection_queue(self):
        with miso_vcr.use_cassette("test_get_interconnection_queue.yaml"):
            df = self.iso.get_interconnection_queue()
            assert df.columns.tolist() == [
                "Queue ID",
                "Project Name",
                "Interconnecting Entity",
                "County",
                "State",
                "Interconnection Location",
                "Transmission Owner",
                "Generation Type",
                "Capacity (MW)",
                "Summer Capacity (MW)",
                "Winter Capacity (MW)",
                "Queue Date",
                "Status",
                "Proposed Completion Date",
                "Withdrawn Date",
                "Withdrawal Comment",
                "Actual Completion Date",
                "facilityType",
                "Post Generator Interconnection Agreement Status",
                "Interconnection Approval Date",
                "inService",
                "giaToExec",
                "studyCycle",
                "studyGroup",
                "studyPhase",
                "svcType",
                "dp1ErisMw",
                "dp1NrisMw",
                "dp2ErisMw",
                "dp2NrisMw",
                "sisPhase1",
            ]
            assert not df.empty

    """get_lmp_real_time_5_min_final"""

    def _check_lmp_real_time_5_min_final(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Market",
            "Location",
            "Location Type",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "5min",
        )

        assert df["Market"].unique().tolist() == [Markets.REAL_TIME_5_MIN_FINAL.value]

    def test_get_lmp_real_time_5_min_final_today_raises(self):
        with pytest.raises(NotSupported):
            self.iso.get_lmp_real_time_5_min_final("today")

    def test_get_lmp_real_time_5_min_final_historical_date_range(self):
        start = self.local_today() - pd.Timedelta(days=100)
        # Set start to a Wednesday to check logic
        start = start - pd.DateOffset(days=start.weekday() - 2)
        assert start.weekday() == 2

        # Make sure to span a week
        end = start + pd.Timedelta(days=7)

        cassette_name = f"test_get_lmp_real_time_5_min_final_historical_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_lmp_real_time_5_min_final(start, end)

            most_recent_monday = self.local_start_of_day(start) - pd.DateOffset(
                days=self.local_start_of_day(start).weekday(),
            )

            assert df["Interval Start"].min() == most_recent_monday
            assert df["Interval End"].max() == most_recent_monday + pd.Timedelta(
                days=14,
            )

            self._check_lmp_real_time_5_min_final(df)

    def test_get_lmp_real_time_5_min_final_raises_error_if_no_data(self):
        date = self.local_today() - pd.DateOffset(days=5)
        cassette_name = f"test_get_lmp_real_time_5_min_final_raises_error_if_no_data_{date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NoDataFoundException):
                self.iso.get_lmp_real_time_5_min_final(date)

    """get_lmp_day_ahead_hourly_ex_ante and get_lmp_day_ahead_hourly_ex_post"""

    day_ahead_hourly_market_report_methods = pytest.mark.parametrize(
        "method_name, market",
        [
            ("get_lmp_day_ahead_hourly_ex_ante", Markets.DAY_AHEAD_HOURLY_EX_ANTE),
            ("get_lmp_day_ahead_hourly_ex_post", Markets.DAY_AHEAD_HOURLY_EX_POST),
        ],
    )

    def _check_lmp_day_ahead_hourly_market_report(self, data, market):
        assert data.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Market",
            "Location",
            "Location Type",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]
        assert data.columns.name is None
        assert isinstance(data.index, pd.RangeIndex)

        for column in ["Interval Start", "Interval End"]:
            assert str(data[column].dt.tz) == self.iso.default_timezone
        for column in ["LMP", "Energy", "Congestion", "Loss"]:
            assert data[column].dtype == "float64"

        assert (data["Interval End"] - data["Interval Start"]).unique() == pd.Timedelta(
            hours=1,
        )
        assert data["Market"].unique().tolist() == [market.value]
        assert sorted(data["Location Type"].unique()) == [
            "Gennode",
            "Hub",
            "Interface",
            "Loadzone",
        ]

        assert not data.duplicated(["Interval Start", "Location"]).any()
        pd.testing.assert_frame_equal(
            data,
            data.sort_values(["Interval Start", "Location"]).reset_index(drop=True),
        )
        pd.testing.assert_series_equal(
            data["Energy"],
            (data["LMP"] - data["Congestion"] - data["Loss"]).round(2),
            check_names=False,
        )

    @day_ahead_hourly_market_report_methods
    def test_get_lmp_day_ahead_hourly_market_report_date(self, method_name, market):
        date = self.local_today() - pd.Timedelta(days=2)
        cassette_name = f"test_{method_name}_date_{date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            data = getattr(self.iso, method_name)(date)

        self._check_lmp_day_ahead_hourly_market_report(data, market)
        assert data["Interval Start"].min() == self.local_start_of_day(date)
        assert data["Interval End"].max() == self.local_start_of_day(
            date,
        ) + pd.Timedelta(days=1)
        assert data["Interval Start"].nunique() == 24
        assert (data.groupby("Interval Start")["Location"].nunique() > 2000).all()

    @day_ahead_hourly_market_report_methods
    def test_get_lmp_day_ahead_hourly_market_report_date_range(
        self,
        method_name,
        market,
    ):
        # Starts partway through an hour and ends inside the next market day to
        # check only the requested hours are returned
        start = self.local_start_of_day(
            self.local_today() - pd.Timedelta(days=3),
        ) + pd.Timedelta(hours=22, minutes=30)
        end = start + pd.Timedelta(hours=3, minutes=30)
        cassette_name = (
            f"test_{method_name}_date_range_{start.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            data = getattr(self.iso, method_name)(start, end)
            data_from_tuple = getattr(self.iso, method_name)(date=(start, end))

        self._check_lmp_day_ahead_hourly_market_report(data, market)
        assert data["Interval Start"].min() == start.floor("h")
        assert data["Interval Start"].max() == end - pd.Timedelta(hours=1)
        assert data["Interval Start"].nunique() == 4
        pd.testing.assert_frame_equal(data, data_from_tuple)

    @day_ahead_hourly_market_report_methods
    def test_get_lmp_day_ahead_hourly_market_report_raises_error_if_no_data(
        self,
        method_name,
        market,
    ):
        # MISO no longer serves the files for this market day
        date = "2022-11-15"
        cassette_name = f"test_{method_name}_raises_error_if_no_data_{date}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NoDataFoundException):
                getattr(self.iso, method_name)(date)

            with pytest.raises(NoDataFoundException):
                getattr(self.iso, method_name)(
                    date=(
                        pd.Timestamp(date),
                        pd.Timestamp(date) + pd.Timedelta(days=1),
                    ),
                    error="raise",
                )

    """get_lmp"""

    @with_markets(Markets.REAL_TIME_HOURLY_FINAL, Markets.REAL_TIME_HOURLY_PRELIM)
    def test_lmp_date_range(self, market):
        with miso_vcr.use_cassette(f"test_lmp_date_range_{market.value}.yaml"):
            # MISO posts final prices up to 8 days after the day they cover. The two
            # days before today always include one with preliminary prices.
            offset_from_today = 8 if market == Markets.REAL_TIME_HOURLY_FINAL else 0
            super().test_lmp_date_range(market, offset_from_today)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_HOURLY_FINAL,
        Markets.REAL_TIME_HOURLY_PRELIM,
    )
    def test_get_lmp_historical(self, market):
        # MISO posts a day's preliminary prices at 06:19 the next day and removes them
        # when it posts the final prices, as early as two days later
        if market == Markets.REAL_TIME_HOURLY_PRELIM:
            date = (self.local_now() - pd.Timedelta(days=1, hours=6, minutes=20)).date()
        else:
            date = self.local_today() - pd.Timedelta(days=100)

        date_str = date.strftime("%Y-%m-%d")
        cassette_name = f"test_get_lmp_historical_{market.value}_{date_str}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            super().test_get_lmp_historical(market, date_str=date_str)

    def test_get_lmp_real_time_5_min_latest(self):
        with miso_vcr.use_cassette("test_get_lmp_real_time_5_min_latest.yaml"):
            df = self.iso.get_lmp_real_time_5_min("latest")

        assert isinstance(df, pd.DataFrame)
        self._check_lmp_columns(df, Markets.REAL_TIME_5_MIN)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
    )
    def test_get_lmp_today(self, market):
        cassette_name = f"test_get_lmp_today_{market.value}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            if market == Markets.REAL_TIME_5_MIN:
                day = self._lmp_feed_day("Rolling")
                with time_machine.travel(day + pd.Timedelta(hours=12)):
                    df = self.iso.get_lmp("today", market=market)
                self._check_lmp_columns(df, market)
                self._check_five_minute_intervals(df["Interval End"], day)
            else:
                super().test_get_lmp_today(market=market)

    def test_get_lmp_real_time_5_min_yesterday(self):
        with miso_vcr.use_cassette("test_get_lmp_real_time_5_min_yesterday.yaml"):
            day = self._lmp_feed_day("Previous")
            with time_machine.travel(day + pd.Timedelta(days=1, hours=12)):
                df = self.iso.get_lmp(date=day, market=Markets.REAL_TIME_5_MIN)

        self._check_five_minute_intervals(df["Interval End"], day)
        assert df["Interval End"].nunique() >= 240
        assert sorted(df["Location Type"].unique()) == [
            "Gennode",
            "Hub",
            "Interface",
            "Loadzone",
        ]

    def test_get_lmp_real_time_5_min_before_feeds_move_to_new_day(self):
        cassette_name = "test_get_lmp_real_time_5_min_before_feeds_move.yaml"
        with miso_vcr.use_cassette(cassette_name):
            day = self._lmp_feed_day("Rolling")
            node_types = self.iso._get_node_to_type_mapping()
            with (
                time_machine.travel(day + pd.Timedelta(days=1, minutes=1)),
                patch.object(
                    MISO,
                    "_get_node_to_type_mapping",
                    return_value=node_types,
                ),
            ):
                # Previous still holds the day before, and Rolling holds this day
                frames = [
                    self.iso.get_lmp_real_time_5_min(date) for date in ("today", day)
                ]

        for df in frames:
            self._check_lmp_columns(df, Markets.REAL_TIME_5_MIN)
            assert not df.empty
            self._check_five_minute_intervals(df["Interval End"], day)

    def test_get_lmp_real_time_5_min_neither_feed_has_yesterday(self):
        cassette_name = "test_get_lmp_real_time_5_min_neither_feed.yaml"
        with miso_vcr.use_cassette(cassette_name):
            day = self._lmp_feed_day("Rolling") + pd.Timedelta(days=1)
            node_types = self.iso._get_node_to_type_mapping()
            with (
                time_machine.travel(day + pd.Timedelta(days=1, minutes=1)),
                patch.object(
                    MISO,
                    "_get_node_to_type_mapping",
                    return_value=node_types,
                ),
            ):
                assert self.iso.get_lmp_real_time_5_min(day).empty

    def test_get_lmp_real_time_5_min_before_first_interval_of_day(self):
        cassette_name = "test_get_lmp_real_time_5_min_before_first_interval.yaml"
        with miso_vcr.use_cassette(cassette_name):
            feed_json = self.iso._get_json(
                f"{self.public_api_url}/MarketPricing/GetRealTimeFiveMinExPost/Rolling",
            )
            feed_json["data"] = []
            node_types = self.iso._get_node_to_type_mapping()

        yesterday = self.local_start_of_today() - pd.Timedelta(days=1)
        with (
            patch.object(self.iso, "_get_json", return_value=feed_json),
            patch.object(MISO, "_get_node_to_type_mapping", return_value=node_types),
        ):
            for date in ("latest", "today", yesterday):
                df = self.iso.get_lmp_real_time_5_min(date)
                assert df.empty
                assert df.columns.tolist() == self.lmp_cols

    def test_get_lmp_locations(self):
        cassette_name = "test_get_lmp_locations.yaml"
        with miso_vcr.use_cassette(cassette_name):
            data = self.iso.get_lmp(
                date="latest",
                market=Markets.REAL_TIME_5_MIN,
                locations=self.iso.hubs,
            )
            assert set(data["Location"].unique()) == set(self.iso.hubs)

    """get_load"""

    def test_get_load_historical(self):
        cassette_name = "test_get_load_historical.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotSupported):
                super().test_get_load_historical()

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_historical_with_date_range(self):
        pass

    def _check_load_source_day(self, date: str):
        """MISO holds yesterday until some minutes after midnight. Its rows keep their
        own day, and stay available until MISO moves to the new day."""
        response = self._wait_for_rows(
            self.iso._get_load_data,
            lambda response: response["LoadInfo"]["FiveMinTotalLoad"],
        )
        reference_day = response["LoadInfo"]["RefId"].split(" ")[0]
        day = self.local_start_of_day(pd.to_datetime(reference_day))

        with patch.object(self.iso, "_get_load_data", return_value=response):
            df = self.iso.get_load(date)
            with time_machine.travel(day + pd.Timedelta(days=1, minutes=1)):
                pd.testing.assert_frame_equal(self.iso.get_load(date), df)

        self._check_load(df)
        assert len(df) == len(response["LoadInfo"]["FiveMinTotalLoad"])
        self._check_five_minute_intervals(df["Interval Start"], day)
        assert df["Interval End"].max() >= self.local_now() - pd.Timedelta(minutes=30)

    def test_get_load_today(self):
        with miso_vcr.use_cassette("test_get_load_today.yaml"):
            self._check_load_source_day("today")

    def test_get_load_before_first_interval_of_day(self):
        with miso_vcr.use_cassette("test_get_load_before_first_interval.yaml"):
            response = self.iso._get_load_data()
        response["LoadInfo"]["FiveMinTotalLoad"] = []

        with patch.object(self.iso, "_get_load_data", return_value=response):
            with pytest.raises(NoDataFoundException):
                self.iso.get_load("today")

    """get_load_forecast"""

    load_forecast_cols = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "LRZ1 MTLF",
        "LRZ2_7 MTLF",
        "LRZ3_5 MTLF",
        "LRZ4 MTLF",
        "LRZ6 MTLF",
        "LRZ8_9_10 MTLF",
        "MISO MTLF",
    ]

    def test_get_load_forecast_today(self):
        cassette_name = "test_get_load_forecast_today.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with self.travel_to_yesterday(hours=12):
                df = self.iso.get_load_forecast("today")
                today = self.local_start_of_today()

        assert df.columns.tolist() == self.load_forecast_cols

        assert (df["Publish Time"] == today).all()
        assert df["Interval Start"].min() == today
        assert df["Interval End"].max() == today + pd.Timedelta(days=6)

    def test_get_load_forecast_unpublished_raises_no_data_found(self):
        cassette_name = "test_get_load_forecast_unpublished.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NoDataFoundException):
                self.iso.get_load_forecast(
                    self.local_start_of_today() + pd.DateOffset(days=2),
                )

    def test_get_load_forecast_historical(self):
        past_date = self.local_today() - pd.Timedelta(days=30)
        cassette_name = (
            f"test_get_load_forecast_historical_{past_date.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_load_forecast(past_date)
            assert df.columns.tolist() == self.load_forecast_cols

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(days=6)

            assert (
                df["Publish Time"].dt.date.unique() == pd.to_datetime(past_date).date()
            )

    def test_get_load_forecast_historical_with_date_range(self):
        # Fixed dates: MISO's file for 2026-04-21 holds one day fewer than the others,
        # so a range relative to today fails on the day its last file is that one
        past_date = pd.Timestamp("2026-04-22").date()
        end_date = past_date + pd.Timedelta(days=2)
        cassette_name = f"test_get_load_forecast_historical_with_date_range_{past_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_load_forecast(
                start=past_date,
                end=end_date,
            )

            assert df.columns.tolist() == self.load_forecast_cols
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                end_date,
            ) + pd.Timedelta(days=5)

    # MISO changed the _df_al.xls layout starting with the file published on
    # 2026-04-27 (extra blank rows/columns introduced by merged-cell formatting).
    # 2026-04-25 covers the legacy layout, 2026-04-27 covers the new layout.
    @pytest.mark.parametrize("past_date", ["2026-04-25", "2026-04-27"])
    def test_get_load_forecast_2026_04_27_layout_change(self, past_date):
        past_date = pd.Timestamp(past_date)
        cassette_name = f"test_get_load_forecast_2026_04_27_layout_change_{past_date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_load_forecast(past_date)

            assert df.columns.tolist() == self.load_forecast_cols
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(days=6)
            assert (
                df["Publish Time"].dt.date.unique() == pd.to_datetime(past_date).date()
            )

    # 2026-04-25 → 2026-04-27 spans the layout change: op day 2026-04-25 reads
    # the legacy-format file and op day 2026-04-26 reads the new-format file in
    # a single call.
    def test_get_zonal_load_hourly_2026_04_27_layout_change(self):
        cassette_name = "test_get_zonal_load_hourly_2026_04_27_layout_change.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_zonal_load_hourly(
                start="2026-04-25",
                end="2026-04-27",
            )

            self._check_zonal_load_hourly(df)
            assert df["Interval Start"].min() == self.local_start_of_day("2026-04-25")
            assert df["Interval End"].max() == self.local_start_of_day("2026-04-27")

    def test_get_load_forecast_dst_spring_forward(self):
        dst_start = pd.Timestamp("2025-03-09")
        cassette_name = f"test_get_load_forecast_dst_spring_forward_{dst_start.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_load_forecast(dst_start)

            assert df.columns.tolist() == self.load_forecast_cols
            assert df["Interval Start"].min() == self.local_start_of_day(dst_start)

    def test_get_load_forecast_dst_fall_back(self):
        dst_end = pd.Timestamp("2025-11-02")
        cassette_name = (
            f"test_get_load_forecast_dst_fall_back_{dst_end.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_load_forecast(dst_end)

            assert df.columns.tolist() == self.load_forecast_cols
            assert df["Interval Start"].min() == self.local_start_of_day(dst_end)

    solar_and_wind_forecast_cols = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "North",
        "Central",
        "South",
        "MISO",
    ]

    """get_solar_forecast"""

    def _check_publish_times(self, df, report_dates):
        # One file per report date, each starting at its report date. A file MISO
        # republished has a later publish date than its report date.
        first_intervals = df.groupby("Publish Time")["Interval Start"].min()
        assert first_intervals.tolist() == [
            self.local_start_of_day(date) for date in report_dates
        ]
        for publish_time, report_date in zip(first_intervals.index, report_dates):
            assert publish_time.date() >= report_date

    def _check_solar_and_wind_forecast(self, df):
        assert df.columns.tolist() == self.solar_and_wind_forecast_cols
        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "1h",
        )

    def test_get_solar_forecast_historical(self):
        past_date = self.local_today() - pd.Timedelta(days=30)
        cassette_name = (
            f"test_get_solar_forecast_historical_{past_date.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_solar_forecast(past_date)

            self._check_solar_and_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(days=7)

            self._check_publish_times(df, [past_date])

    def test_get_solar_forecast_historical_date_range(self):
        past_date = self.local_today() - pd.Timedelta(days=100)
        end_date = past_date + pd.Timedelta(days=2)
        cassette_name = f"test_get_solar_forecast_historical_date_range_{past_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_solar_forecast(
                start=past_date,
                end=end_date,
            )

            self._check_solar_and_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                end_date,
            ) + pd.Timedelta(days=6)

            self._check_publish_times(
                df,
                [past_date, past_date + pd.Timedelta(days=1)],
            )

    """get_wind_forecast"""

    def test_get_wind_forecast_historical(self):
        past_date = self.local_today() - pd.Timedelta(days=30)
        cassette_name = (
            f"test_get_wind_forecast_historical_{past_date.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_wind_forecast(past_date)

            self._check_solar_and_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(days=7)
            self._check_publish_times(df, [past_date])

    @pytest.mark.parametrize("fuel", ["solar", "wind"])
    def test_get_solar_and_wind_forecast_old_layout(self, fuel):
        """MISO no longer serves the files from before June 13, 2022, which had one
        fewer row above the header and named its first column "Day HE"."""
        published = self.local_start_of_today() - pd.DateOffset(days=30)
        report = self.iso._get_mom_forecast_report(published)
        get_forecast = getattr(self.iso, f"get_{fuel}_forecast")

        with patch.object(self.iso, "_get_mom_forecast_report", return_value=report):
            expected = get_forecast(published)

        workbook = openpyxl.load_workbook(report.io)
        sheet = workbook[f"{fuel.upper()} HOURLY"]
        sheet.delete_rows(1)
        header = next(cell for cell in sheet[4] if cell.value == "DAY HE")
        header.value = "Day HE"
        old_file = BytesIO()
        workbook.save(old_file)

        with patch.object(
            self.iso,
            "_get_mom_forecast_report",
            return_value=pd.ExcelFile(old_file, engine="openpyxl"),
        ):
            old_layout = get_forecast(pd.Timestamp("2022-05-12"))

        self._check_solar_and_wind_forecast(old_layout)
        # Saving the workbook changes the time it was modified, the Publish Time
        pd.testing.assert_frame_equal(
            old_layout.drop(columns="Publish Time"),
            expected.drop(columns="Publish Time"),
        )

    def test_get_wind_forecast_historical_date_range(self):
        past_date = self.local_today() - pd.Timedelta(days=100)
        end_date = past_date + pd.Timedelta(days=2)
        cassette_name = f"test_get_wind_forecast_historical_date_range_{past_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_wind_forecast(
                start=past_date,
                end=end_date,
            )

            self._check_solar_and_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                end_date,
            ) + pd.Timedelta(days=6)

            self._check_publish_times(
                df,
                [past_date, past_date + pd.Timedelta(days=1)],
            )

    @staticmethod
    def _mock_mom_response(status_code):
        response = requests.Response()
        response.status_code = status_code
        response.url = "https://docs.misoenergy.org/marketreports/20240327_mom.xlsx"
        return response

    def test_get_mom_forecast_report_404_raises_no_data_found(self):
        date = pd.Timestamp("2024-03-27", tz=self.iso.default_timezone)
        with patch(
            "gridstatus.miso.requests.get",
            return_value=self._mock_mom_response(404),
        ) as get:
            with pytest.raises(
                NoDataFoundException,
                match="No solar or wind forecast found",
            ):
                self.iso._get_mom_forecast_report(date)

        get.assert_called_once_with(
            "https://docs.misoenergy.org/marketreports/20240327_mom.xlsx",
            timeout=60,
        )

    @pytest.mark.parametrize("status_code", [403, 500, 503])
    def test_get_mom_forecast_report_other_http_errors_raise(self, status_code):
        date = pd.Timestamp("2024-03-27", tz=self.iso.default_timezone)
        with patch(
            "gridstatus.miso.requests.get",
            return_value=self._mock_mom_response(status_code),
        ):
            with pytest.raises(requests.HTTPError, match=str(status_code)):
                self.iso._get_mom_forecast_report(date)

    """get_status"""

    def test_get_status_latest(self):
        cassette_name = "test_get_status_latest.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotImplementedError):
                super().test_get_status_latest()

    """get_storage"""

    def test_get_storage_historical(self):
        cassette_name = "test_get_storage_historical.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotImplementedError):
                super().test_get_storage_historical()

    def test_get_storage_today(self):
        cassette_name = "test_get_storage_today.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotImplementedError):
                super().test_get_storage_today()

    """get_generation_outages_forecast"""

    def _check_generation_outages(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Region",
            "Derated Outages MW",
            "Forced Outages MW",
            "Planned Outages MW",
            "Unplanned Outages MW",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "1d",
        )

        assert (df["Region"].unique() == ["Central", "MISO", "North", "South"]).all()

    def test_get_generation_outages_forecast_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=100)
        end = start + pd.DateOffset(days=2)
        cassette_name = f"test_get_generation_outages_forecast_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_forecast(start, end)
            self._check_generation_outages(df)

            assert df["Interval Start"].min() == start + pd.DateOffset(days=1)
            assert df["Interval End"].max() == end + pd.DateOffset(days=7)
            assert df["Publish Time"].min() == start
            assert df["Publish Time"].nunique() == 2

    """get_generation_outages_estimated"""

    def test_get_generation_outages_estimated_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=100)
        end = start + pd.DateOffset(days=2)
        cassette_name = f"test_get_generation_outages_estimated_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_estimated(start, end)
            self._check_generation_outages(df)
            assert df["Interval Start"].min() == start - pd.DateOffset(days=29)
            assert df["Interval End"].max() == end
            assert df["Publish Time"].min() == start
            assert df["Publish Time"].nunique() == 2

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_binding_constraints_supplemental(self, date, end):
        cassette_name = f"test_get_binding_constraints_supplemental_{date}_{end}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_supplemental(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Date",
                "Constraint ID",
                "Constraint Name",
                "Contingency Name",
                "Constraint Type",
                "Flowgate Name",
                "Device Type",
                "Key1",
                "Key2",
                "Key3",
                "Direction",
                "From Area",
                "To Area",
                "From Station",
                "To Station",
                "From KV",
                "To KV",
            ]

            assert min(df["Date"]).date() == pd.to_datetime(date).date()
            assert max(df["Date"]).date() <= pd.Timestamp(end).date()
            assert df["Constraint ID"].dtype == np.int64
            assert df["Constraint Name"].dtype == object
            assert df["Contingency Name"].dtype == object
            assert df["Constraint Type"].dtype == object
            assert df["Flowgate Name"].dtype == object
            assert df["Device Type"].dtype == object
            assert df["Key1"].dtype == object
            assert df["Key2"].dtype == object
            assert df["Key3"].dtype == object
            assert df["Direction"].dtype == np.int64
            assert df["From Area"].dtype == object
            assert df["To Area"].dtype == object
            assert df["From Station"].dtype == object
            assert df["To Station"].dtype == object
            assert df["From KV"].dtype in [np.int64, np.float64]
            assert df["To KV"].dtype in [np.int64, np.float64]

    def test_get_binding_constraints_supplemental_continuation_sheets(self):
        with miso_vcr.use_cassette("test_miso_supplemental_all_sheets_20261014.yaml"):
            df = self.iso.get_binding_constraints_supplemental(
                "2026-10-14",
                end="2026-10-15",
                error="raise",
            )
        assert df.groupby("Date").size().tolist() == [91802]
        assert df["Constraint ID"].dtype == np.int64
        assert df["Direction"].dtype == np.int64
        for _, day in df.groupby("Date"):
            assert day.iloc[65532]["Constraint ID"] < day.iloc[65531]["Constraint ID"]
            assert day.iloc[-1]["Constraint ID"] == 1
        # Constraint IDs can refer to multiple equipment/flowgate rows.
        assert len(df.loc[df["Constraint ID"] == 429810]) == 2

    def test_get_binding_constraints_supplemental_xlsx_fallback(self):
        data = pd.DataFrame(
            [
                {
                    "Constraint ID": 123,
                    "Constraint Name": "Constraint",
                    "Contingency Name": "Contingency",
                    "Constraint Type": "Type",
                    "Flowgate Name": "Flowgate",
                    "Device Type": "Line",
                    "Key1": "A",
                    "Key2": "B",
                    "Key3": "C",
                    "Direction": 1,
                    "From Area": "Area A",
                    "To Area": "Area B",
                    "From Station": "Station A",
                    "To Station": "Station B",
                    "From KV": 138,
                    "To KV": 138,
                },
            ],
        )
        content = BytesIO()
        with pd.ExcelWriter(content, engine="openpyxl") as writer:
            pd.DataFrame(
                [
                    "Binding Constraints Supplemental",
                    "Market Date: 10/16/2026",
                    "Publish Date: 10/15/2026",
                ],
            ).to_excel(writer, header=False, index=False)
            data.to_excel(writer, startrow=3, index=False)
        url = "https://docs.misoenergy.org/marketreports/20261015_da_bcsf.xls"
        with (
            pd.ExcelFile(content) as workbook,
            patch(
                "gridstatus.miso.pd.ExcelFile",
                side_effect=[HTTPError(url, 404, "Not Found", None, None), workbook],
            ) as read,
        ):
            result = self.iso.get_binding_constraints_supplemental(
                "2026-10-16",
                error="raise",
            )
        assert read.call_args_list == [call(url), call(url + "x")]
        data.insert(0, "Date", pd.Timestamp("2026-10-16", tz="EST").as_unit("ns"))
        pd.testing.assert_frame_equal(result, data)

    def test_get_binding_constraints_supplemental_blank_report(self):
        columns = [
            "Constraint ID",
            "Constraint Name",
            "Contingency Name",
            "Constraint Type",
            "Flowgate Name",
            "Device Type",
            "Key1",
            "Key2",
            "Key3",
            "Direction",
            "From Area",
            "To Area",
            "From Station",
            "To Station",
            "From KV",
            "To KV",
        ]
        disclaimer = ["MISO MAKES NO REPRESENTATIONS OR WARRANTIES"]

        def workbook(market_date, publish_date, rows):
            content = BytesIO()
            pd.DataFrame(
                [
                    ["Binding Constraints Supplemental"],
                    [f"Market Date: {market_date}"],
                    [f"Publish Date: {publish_date}"],
                    columns,
                    *rows,
                    disclaimer,
                ],
            ).to_excel(content, header=False, index=False, engine="openpyxl")
            return pd.ExcelFile(content)

        # MISO posted January 1, 2027 with blank dates, a blank row and the disclaimer
        blank = workbook("", "", [[None] * len(columns)])
        row = [123, *["Name"] * 8, 1, *["Name"] * 4, 138, 138]
        full = workbook("01/02/2027", "01/01/2027", [row])

        with patch("gridstatus.miso.pd.ExcelFile", side_effect=[blank, full]):
            result = self.iso.get_binding_constraints_supplemental(
                "2027-01-01",
                end="2027-01-03",
                error="raise",
            )
        assert result.columns.tolist() == ["Date", *columns]
        assert isinstance(result["Date"].dtype, pd.DatetimeTZDtype)
        assert result["Date"].tolist() == [pd.Timestamp("2027-01-02", tz="EST")]
        assert result["Constraint ID"].tolist() == [123]

    @pytest.mark.parametrize("codes", [(404, 404), (403,), (500,)])
    def test_get_binding_constraints_supplemental_http_errors(self, codes):
        url = "https://docs.misoenergy.org/marketreports/20261015_da_bcsf.xls"
        errors = [HTTPError(url, code, "HTTP error", None, None) for code in codes]
        with (
            patch("gridstatus.miso.pd.ExcelFile", side_effect=errors) as read,
            pytest.raises(HTTPError) as caught,
        ):
            self.iso.get_binding_constraints_supplemental("2026-10-16", error="raise")
        assert caught.value is errors[-1]
        assert read.call_count == len(codes)

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_binding_constraints_day_ahead_hourly(self, date, end):
        cassette_name = (
            f"test_get_binding_constraints_day_ahead_hourly_{date}_{end}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_day_ahead_hourly(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "Reason",
            ]

            assert min(df["Interval Start"]).date() == pd.Timestamp(date).date()
            assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            assert df["Constraint ID"].dtype == np.int64
            assert df["Constraint Name"].dtype == object
            assert df["Branch Name"].dtype == object
            assert df["Contingency Description"].dtype == object
            assert df["Shadow Price"].dtype in [np.float64, np.int64]
            assert df["Constraint Description"].dtype == object
            assert df["Override"].dtype == np.int64
            assert df["Curve Type"].dtype == object
            assert df["BP1"].dtype in [np.float64, np.int64]
            assert df["PC1"].dtype in [np.float64, np.int64]
            assert df["BP2"].dtype in [np.float64, np.int64]
            assert df["PC2"].dtype in [np.float64, np.int64]
            assert df["Reason"].dtype == object

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_subregional_power_balance_constraints_day_ahead_hourly(
        self,
        date,
        end,
    ):
        cassette_name = f"test_get_subregional_power_balance_constraints_day_ahead_hourly_{date}_{end}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_subregional_power_balance_constraints_day_ahead_hourly(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "CONSTRAINT_NAME",
                "PRELIMINARY_SHADOW_PRICE",
                "CURVETYPE",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "BP3",
                "PC3",
                "BP4",
                "PC4",
                "OVERRIDE",
                "REASON",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() <= pd.Timestamp(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_reserve_product_binding_constraints_day_ahead_hourly(
        self,
        date,
        end,
    ):
        cassette_name = f"test_get_reserve_product_binding_constraints_day_ahead_hourly_{date}_{end}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_reserve_product_binding_constraints_day_ahead_hourly(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Constraint Name",
                "Shadow Price",
                "Constraint Description",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() == pd.to_datetime(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_binding_constraints_real_time_5_min(self, date, end):
        cassette_name = (
            f"test_get_binding_constraints_real_time_5_min_{date}_{end}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_real_time_5_min(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() <= pd.Timestamp(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    def test_get_binding_constraints_real_time_yearly_historical(self):
        year = 2023
        cassette_name = (
            f"test_get_binding_constraints_real_time_yearly_historical_{year}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_real_time_yearly_historical(
                year=year,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
            ]

            if not df.empty:
                assert min(df["Interval End"]).year == year
                assert max(df["Interval End"]).year == year
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_binding_constraint_overrides_real_time_5_min(self, date, end):
        cassette_name = (
            f"test_get_binding_constraint_overrides_real_time_5_min_{date}_{end}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraint_overrides_real_time_5_min(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "Reason",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() == pd.to_datetime(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_subregional_power_balance_constraints_real_time_5_min(
        self,
        date,
        end,
    ):
        cassette_name = f"test_get_subregional_power_balance_constraints_real_time_5_min_{date}_{end}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_subregional_power_balance_constraints_real_time_5_min(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "CONSTRAINT_NAME",
                "PRELIMINARY_SHADOW_PRICE",
                "CURVETYPE",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "BP3",
                "PC3",
                "BP4",
                "PC4",
                "OVERRIDE",
                "REASON",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() == pd.to_datetime(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    @pytest.mark.parametrize(
        "date,end",
        constraint_dates,
    )
    def test_get_reserve_product_binding_constraints_real_time_5_min(
        self,
        date,
        end,
    ):
        cassette_name = f"test_get_reserve_product_binding_constraints_real_time_5_min_{date}_{end}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_reserve_product_binding_constraints_real_time_5_min(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Constraint Name",
                "Shadow Price",
                "Constraint Description",
            ]

            if not df.empty:
                assert min(df["Interval Start"]).date() == pd.to_datetime(date).date()
                assert max(df["Interval End"]).date() <= pd.Timestamp(end).date()
            else:
                pytest.skip(
                    "No data available for this date range, so skipping data-comparison assertions",
                )

    """get_look_ahead_hourly"""

    @pytest.mark.parametrize(
        "date,end",
        test_dates,
    )
    def test_get_look_ahead_hourly(self, date, end):
        with miso_vcr.use_cassette(f"test_get_look_ahead_hourly_{date}_{end}.yaml"):
            df = self.iso.get_look_ahead_hourly(
                date=date,
                end=end,
            )

            assert isinstance(df, pd.DataFrame)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Region",
                "MTLF",
                "Outage",
            ]

            # Each day has 24 hours, 7 days of forecast, and 4 regions
            days = (pd.Timestamp(end) - pd.Timestamp(date)).days
            expected_rows = 24 * 7 * 4 * days
            assert len(df) == expected_rows
            expected_regions = ["Central", "MISO", "North", "South"]
            assert sorted(df["Region"].unique()) == sorted(expected_regions)

            assert df["Interval Start"].dt.tz.zone == self.iso.default_timezone
            assert df["Interval End"].dt.tz.zone == self.iso.default_timezone
            assert df["Publish Time"].dt.tz.zone == self.iso.default_timezone
            assert (df["Interval End"] - df["Interval Start"]).unique() == [
                pd.Timedelta(hours=1),
            ]
            assert min(df["Interval Start"]).date() == pd.Timestamp(date).date()

    """get_zonal_load_hourly"""

    def _check_zonal_load_hourly(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "LRZ1",
            "LRZ2 7",
            "LRZ3 5",
            "LRZ4",
            "LRZ6",
            "LRZ8 9 10",
            "MISO",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "1h",
        )
        assert df["LRZ1"].dtype == float
        assert df["LRZ2 7"].dtype == float
        assert df["LRZ3 5"].dtype == float
        assert df["LRZ4"].dtype == float
        assert df["LRZ6"].dtype == float
        assert df["LRZ8 9 10"].dtype == float
        assert df["MISO"].dtype == float

    @pytest.mark.parametrize(
        "date,end",
        [
            ("2022-01-01", "2022-01-03"),
            *test_dates,
        ],
    )
    def test_get_zonal_load_hourly_historical_date_range(self, date, end):
        cassette_name = f"test_get_zonal_load_hourly_historical_date_range_{pd.Timestamp(date).strftime('%Y-%m-%d')}_{pd.Timestamp(end).strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_zonal_load_hourly(
                start=date,
                end=end,
            )

            self._check_zonal_load_hourly(df)

            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval End"].max() == self.local_start_of_day(end)

    """get_interchange_5_min"""

    def _check_get_interchange_5_min(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Net Scheduled Interchange",
            "Net Actual Interchange",
            "AECI",
            "LGEE",
            "MHEB",
            "ONT",
            "PJM",
            "SOCO",
            "SPA",
            "SWPP",
            "TVA",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "5min",
        )

        for col in df:
            if col not in ["Interval Start", "Interval End"]:
                assert df[col].dtype == pd.Int64Dtype()

        # The first values in Net Actual Interchange should be null because the actual
        # data does not go back as far as the scheduled data
        assert df["Net Actual Interchange"].isna()[0]

        # The scheduled data is usually one or two intervals behind the actual data,
        # so only the last few values may be null, with no gaps before them
        scheduled = df["Net Scheduled Interchange"]
        newest_scheduled = scheduled.last_valid_index()
        assert scheduled.loc[:newest_scheduled].notna().all()
        assert len(df) - 1 - newest_scheduled <= 3

    def test_get_interchange_5_min_latest(self):
        with miso_vcr.use_cassette("test_get_interchange_5_min_latest.yaml"):
            df = self.iso.get_interchange_5_min("latest")
            self._check_get_interchange_5_min(df)

            assert df["Interval Start"].min() <= self.local_now() - pd.DateOffset(
                days=1,
            )

            # Data should be near-real-time. MISO publishes an interval a little
            # after it ends, so the newest one can be more than 5 minutes old
            assert df["Interval End"].max() >= self.local_now() - pd.DateOffset(
                minutes=10,
            )

    @pytest.mark.parametrize("date", ["2025-01-01", "today"])
    def test_get_interchange_5_min_raises_error_if_not_latest(self, date):
        cassette_name = (
            f"test_get_interchange_5_min_raises_error_if_not_latest_{date}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotSupported):
                self.iso.get_interchange_5_min(date)

    """get_area_control_error"""

    def _check_get_area_control_error(self, df):
        assert df.columns.tolist() == [
            "Time",
            "Area Control Error",
        ]

        assert not df.empty

        assert isinstance(df["Time"].dtype, pd.DatetimeTZDtype)
        assert str(df["Time"].dt.tz) == str(self.iso.default_timezone)

        assert df["Area Control Error"].dtype in [np.float64, np.int64]

        # The source publishes instantaneous observations, so no duplicate timestamps
        assert not df["Time"].duplicated().any()

    def test_get_area_control_error_latest(self):
        with miso_vcr.use_cassette("test_get_area_control_error_latest.yaml"):
            df = self.iso.get_area_control_error("latest")
            self._check_get_area_control_error(df)

            # Data should be near-real-time
            assert df["Time"].max() >= self.local_now() - pd.DateOffset(hours=3)

    @pytest.mark.parametrize("date", ["2025-01-01", "today"])
    def test_get_area_control_error_raises_error_if_not_latest(self, date):
        cassette_name = (
            f"test_get_area_control_error_raises_error_if_not_latest_{date}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotSupported):
                self.iso.get_area_control_error(date)

    """get_binding_constraints_real_time_intraday"""

    def _check_binding_constraints_real_time_intraday(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Constraint Name",
            "Shadow Price",
            "Override",
            "Curve Type",
            "BP1",
            "PC1",
            "BP2",
            "PC2",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            "5min",
        )

        assert df.dtypes["Constraint Name"] == "object"
        assert df.dtypes["Shadow Price"] == "float64"
        assert df.dtypes["Override"] == "Int64"
        assert df.dtypes["BP1"] == "Int64"
        assert df.dtypes["PC1"] == "Int64"
        assert df.dtypes["BP2"] == "Int64"
        assert df.dtypes["PC2"] == "Int64"

        assert (df["Constraint Name"] != "None").all()

    def test_get_binding_constraints_real_time_intraday_latest(self):
        with miso_vcr.use_cassette(
            "test_get_binding_constraints_real_time_intraday_latest.yaml",
        ):
            df = self.iso.get_binding_constraints_real_time_intraday("latest")

        self._check_binding_constraints_real_time_intraday(df)

    @pytest.mark.parametrize("date", ["2025-01-01", "today"])
    def test_get_binding_constraints_real_time_intraday_raises_error_if_not_latest(
        self,
        date,
    ):
        cassette_name = f"test_get_binding_constraints_real_time_intraday_raises_error_if_not_latest_{date}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            with pytest.raises(NotSupported):
                self.iso.get_binding_constraints_real_time_intraday(date)

    """get_multiday_operating_margin"""

    @pytest.mark.parametrize(
        "days_ago",
        [730, 2],  # ~2 years ago and ~2 days ago
    )
    def test_get_multiday_operating_margin(self, days_ago):
        date = pd.Timestamp.now(tz="EST").normalize() - pd.Timedelta(days=days_ago)
        cassette_name = f"test_get_multiday_operating_margin_{days_ago}d.yaml"

        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_multiday_operating_margin(date=date)

        assert len(df) > 0

        # Check data types
        assert df["Publish Date"].dtype == object
        assert df["Peak Hour"].dtype == "datetime64[ns, EST]"
        assert df["Region"].dtype == object
        assert df["Resource Committed"].dtype == np.float64
        assert df["Committed Additional Emergency Headroom"].dtype == np.float64
        assert df["Resource Uncommitted"].dtype == np.float64
        assert df["Uncommitted Greater than 16 Hours"].dtype == np.float64
        assert df["Uncommitted 12 to 16 Hours"].dtype == np.float64
        assert df["Uncommitted 8 to 12 Hours"].dtype == np.float64
        assert df["Uncommitted 4 to 8 Hours"].dtype == np.float64
        assert df["Uncommitted Less than 4 Hours"].dtype == np.float64
        assert df["Uncommitted Additional Emergency Headroom"].dtype == np.float64
        assert df["Emergency Resources Additional Headroom"].dtype == np.float64
        assert df["Renewable Forecast"].dtype == np.float64
        assert df["Wind Forecast"].dtype == np.float64
        assert df["Solar Forecast"].dtype == np.float64
        assert df["MISO Resources Available"].dtype == np.float64
        assert df["NSI"].dtype == np.float64
        assert df["Total Resources Available"].dtype == np.float64
        assert df["Projected Load"].dtype == np.float64
        assert df["Operating Reserve Requirement"].dtype == np.float64
        assert df["Obligation"].dtype == np.float64
        assert df["Resource Operating Margin"].dtype == np.float64

        # Check region values
        assert (df["Region"] == "MISO").all()  # MISO stays uppercase

        # Check Publish Date matches input date
        assert (df["Publish Date"] == date.date()).all()

        # Check Peak Hour is on or after the publish date
        assert (df["Peak Hour"] >= date).all()

        # Check data is sorted
        assert df["Peak Hour"].is_monotonic_increasing

        # Check reasonable value ranges
        assert (df["Projected Load"] > 0).all()
        assert (df["MISO Resources Available"] > 0).all()

    """get_multiday_operating_margin_regional"""

    @pytest.mark.parametrize(
        "days_ago",
        [730, 2],  # ~2 years ago and ~2 days ago
    )
    def test_get_multiday_operating_margin_regional(self, days_ago):
        date = pd.Timestamp.now(tz="EST").normalize() - pd.Timedelta(days=days_ago)
        cassette_name = f"test_get_multiday_operating_margin_regional_{days_ago}d.yaml"

        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_multiday_operating_margin_regional(date=date)

        assert len(df) > 0

        # Check data types
        assert df["Publish Date"].dtype == object
        assert df["Peak Hour"].dtype == "datetime64[ns, EST]"
        assert df["Region"].dtype == object
        assert df["Resource Committed"].dtype == np.float64
        assert df["Committed Additional Emergency Headroom"].dtype == np.float64
        assert df["Resource Uncommitted"].dtype == np.float64
        assert df["Uncommitted Greater than 16 Hours"].dtype == np.float64
        assert df["Uncommitted 12 to 16 Hours"].dtype == np.float64
        assert df["Uncommitted 8 to 12 Hours"].dtype == np.float64
        assert df["Uncommitted 4 to 8 Hours"].dtype == np.float64
        assert df["Uncommitted Less than 4 Hours"].dtype == np.float64
        assert df["Uncommitted Additional Emergency Headroom"].dtype == np.float64
        assert df["Emergency Resources Additional Headroom"].dtype == np.float64
        assert df["Renewable Forecast"].dtype == np.float64
        assert df["Wind Forecast"].dtype == np.float64
        assert df["Solar Forecast"].dtype == np.float64
        assert df["MISO Resources Available"].dtype == np.float64
        assert df["NSI"].dtype == np.float64
        assert df["Total Resources Available"].dtype == np.float64
        assert df["Projected Load"].dtype == np.float64
        assert df["Region Resources Above Load"].dtype == np.float64
        assert df["Max Possible RDT"].dtype == np.float64

        # Check all 4 regions are present
        expected_regions = {"North", "Central", "North and Central", "South"}
        assert set(df["Region"].unique()) == expected_regions

        # Check Publish Date matches input date
        assert (df["Publish Date"] == date.date()).all()

        # Check Peak Hour is on or after the publish date
        assert (df["Peak Hour"] >= date).all()

        # Check each region has data
        for region in expected_regions:
            region_df = df[df["Region"] == region]
            assert len(region_df) > 0

        # Check reasonable value ranges
        assert (df["Projected Load"] > 0).all()
        assert (df["MISO Resources Available"] > 0).all()
