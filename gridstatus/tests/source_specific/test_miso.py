from io import BytesIO
from unittest.mock import call, patch
from urllib.error import HTTPError

import numpy as np
import pandas as pd
import pytest
import requests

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
        ("2023-11-05", "2023-11-07"),
        ("2024-02-15", "2024-02-17"),
        ("2024-03-01", "2024-03-04"),
    ]

    # NOTE(kladar): Some constraint datasets are sparse, so make sure we have data for these tests
    constraint_dates = [
        ("2024-11-08", "2024-11-10"),
    ]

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
            df = self.iso.get_fuel_mix("today")

        self._check_fuel_mix(df)

    def test_get_fuel_mix_latest(self):
        with miso_vcr.use_cassette("test_get_fuel_mix_latest.yaml"):
            df = self.iso.get_fuel_mix("latest")

        self._check_fuel_mix(df)
        assert len(df) == 1

    def test_get_fuel_mix_yesterdays_date(self):
        date = self.local_start_of_today() - pd.DateOffset(days=1)
        with miso_vcr.use_cassette(
            f"test_get_fuel_mix_{date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_fuel_mix(date)

        self._check_fuel_mix(df)
        assert len(df) == 288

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

    def test_get_lmp_real_time_5_min_final_today_or_latest_raises(self):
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

    @day_ahead_hourly_market_report_methods
    def test_get_lmp_day_ahead_hourly_market_report_latest_raises(
        self,
        method_name,
        market,
    ):
        with pytest.raises(NotSupported):
            getattr(self.iso, method_name)("latest")

    """get_lmp"""

    @with_markets(Markets.REAL_TIME_HOURLY_FINAL, Markets.REAL_TIME_HOURLY_PRELIM)
    def test_lmp_date_range(self, market):
        with miso_vcr.use_cassette(f"test_lmp_date_range_{market.value}.yaml"):
            offset_from_today = 5 if market == Markets.REAL_TIME_HOURLY_FINAL else 1
            super().test_lmp_date_range(market, offset_from_today)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_HOURLY_FINAL,
        Markets.REAL_TIME_HOURLY_PRELIM,
    )
    def test_get_lmp_historical(self, market):
        # Prelim data only goes back 4 days
        if market == Markets.REAL_TIME_HOURLY_PRELIM:
            date = self.local_today() - pd.Timedelta(days=2)
        else:
            date = self.local_today() - pd.Timedelta(days=100)

        date_str = date.strftime("%Y-%m-%d")
        cassette_name = f"test_get_lmp_historical_{market.value}_{date_str}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            super().test_get_lmp_historical(market, date_str=date_str)

    @with_markets(
        Markets.REAL_TIME_5_MIN,
    )
    def test_get_lmp_latest(self, market):
        cassette_name = f"test_get_lmp_latest_{market.value}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            super().test_get_lmp_latest(market)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
    )
    def test_get_lmp_today(self, market):
        cassette_name = f"test_get_lmp_today_{market.value}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            super().test_get_lmp_today(market=market)

    def test_get_lmp_real_time_5_min_yesterday(self):
        date = self.local_today() - pd.DateOffset(days=1)
        cassette_name = (
            f"test_get_lmp_real_time_5_min_yesterday_{date.strftime('%Y-%m-%d')}.yaml"
        )
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_lmp(
                date=date,
                market=Markets.REAL_TIME_5_MIN,
            )
            assert df["Interval Start"].min() == (
                self.local_start_of_day(date) - pd.Timedelta(minutes=5)
            )
            assert df["Interval End"].max() == (
                self.local_start_of_day(date)
                + pd.DateOffset(days=1)
                - pd.Timedelta(minutes=5)
            )
            assert sorted(df["Location Type"].unique()) == [
                "Gennode",
                "Hub",
                "Interface",
                "Loadzone",
            ]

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
            df = self.iso.get_load_forecast("today")

        assert df.columns.tolist() == self.load_forecast_cols

        assert (df["Publish Time"] == self.local_start_of_today()).all()
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self.local_start_of_today() + pd.Timedelta(
            days=6,
        )

    def test_get_load_forecast_latest(self):
        cassette_name = "test_get_load_forecast_latest.yaml"
        with miso_vcr.use_cassette(cassette_name):
            assert self.iso.get_load_forecast("latest").equals(
                self.iso.get_load_forecast("today"),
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
        past_date = self.local_today() - pd.Timedelta(days=250)
        end_date = past_date + pd.Timedelta(days=3)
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

            assert (
                df["Publish Time"].dt.date.unique() == pd.to_datetime(past_date).date()
            )

    def test_get_solar_forecast_historical_date_range(self):
        past_date = self.local_today() - pd.Timedelta(days=100)
        end_date = past_date + pd.Timedelta(days=3)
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

            assert df["Publish Time"].dt.date.unique().tolist() == [
                past_date,
                past_date + pd.Timedelta(days=1),
                past_date + pd.Timedelta(days=2),
            ]

    def test_get_solar_forecast_historical_before_schema_change(self):
        # Data schema changed on 2022-06-13
        date = pd.Timestamp("2022-05-12").date()
        cassette_name = f"test_get_solar_forecast_historical_before_schema_change_{date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_solar_forecast(date)
            self._check_solar_and_wind_forecast(df)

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
            assert (
                df["Publish Time"].dt.date.unique() == pd.to_datetime(past_date).date()
            )

    def test_get_wind_forecast_historical_date_range(self):
        past_date = self.local_today() - pd.Timedelta(days=100)
        end_date = past_date + pd.Timedelta(days=3)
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

            assert df["Publish Time"].dt.date.unique().tolist() == [
                past_date,
                past_date + pd.Timedelta(days=1),
                past_date + pd.Timedelta(days=2),
            ]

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

    def test_get_wind_forecast_historical_before_schema_change(self):
        # Data schema changed on 2022-06-13
        # No south data for 2022-05-12 for wind
        date = pd.Timestamp("2022-05-12").date()
        cassette_name = f"test_get_wind_forecast_historical_before_schema_change_{date.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_wind_forecast(date)
            self._check_solar_and_wind_forecast(df)
            assert df["South"].isnull().all()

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

    def test_get_generation_outages_forecast_latest(self):
        cassette_name = "test_get_generation_outages_forecast_latest.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_forecast("latest")

            self._check_generation_outages(df)

            # Latest fetches the file published yesterday with the first forecast day today
            expected_start_date = self.local_start_of_today()

            assert df["Publish Time"].unique() == expected_start_date - pd.DateOffset(
                days=1,
            )
            assert df["Interval Start"].min() == expected_start_date
            assert df["Interval End"].max() == expected_start_date + pd.DateOffset(
                days=7,
            )

    def test_get_generation_outages_forecast_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=100)
        end = start + pd.DateOffset(days=3)
        cassette_name = f"test_get_generation_outages_forecast_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_forecast(start, end)
            self._check_generation_outages(df)

            assert df["Interval Start"].min() == start + pd.DateOffset(days=1)
            assert df["Interval End"].max() == end + pd.DateOffset(days=7)
            assert df["Publish Time"].min() == start
            assert df["Publish Time"].nunique() == 3

    """get_generation_outages_estimated"""

    def test_get_generation_outages_estimated_latest(self):
        cassette_name = "test_get_generation_outages_estimated_latest.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_estimated("latest")
            self._check_generation_outages(df)

            # Latest fetches the file published yesterday
            expected_start_date = self.local_start_of_today() - pd.DateOffset(days=30)

            assert df[
                "Publish Time"
            ].unique() == self.local_start_of_today() - pd.DateOffset(days=1)

            assert df["Interval Start"].min() == expected_start_date
            assert df["Interval End"].max() == self.local_start_of_today()

    def test_get_generation_outages_estimated_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=100)
        end = start + pd.DateOffset(days=3)
        cassette_name = f"test_get_generation_outages_estimated_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_generation_outages_estimated(start, end)
            self._check_generation_outages(df)
            assert df["Interval Start"].min() == start - pd.DateOffset(days=29)
            assert df["Interval End"].max() == end
            assert df["Publish Time"].min() == start
            assert df["Publish Time"].nunique() == 3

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
                end="2026-10-16",
                error="raise",
            )
        assert df.groupby("Date").size().tolist() == [91802, 91836]
        assert df["Constraint ID"].dtype == np.int64
        assert df["Direction"].dtype == np.int64
        for _, day in df.groupby("Date"):
            assert day.iloc[65532]["Constraint ID"] < day.iloc[65531]["Constraint ID"]
            assert day.iloc[-1]["Constraint ID"] == 1
        # Constraint IDs can refer to multiple equipment/flowgate rows.
        assert len(df.loc[df["Constraint ID"] == 429810]) == 4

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

    def test_get_zonal_load_hourly_latest(self):
        cassette_name = "test_get_zonal_load_hourly_latest.yaml"
        with miso_vcr.use_cassette(cassette_name):
            df = self.iso.get_zonal_load_hourly("latest")
            self._check_zonal_load_hourly(df)

            expected_start_date = self.local_start_of_today() - pd.DateOffset(days=1)
            assert df["Interval Start"].min() == expected_start_date
            assert df["Interval End"].max() == expected_start_date + pd.DateOffset(
                days=1,
            )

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

        # The last value in Net Scheduled Interchange should be null because the
        # scheduled data is one interval behind the actual data
        assert df["Net Scheduled Interchange"].isna().iloc[-1]

    def test_get_interchange_5_min_latest(self):
        with miso_vcr.use_cassette("test_get_interchange_5_min_latest.yaml"):
            df = self.iso.get_interchange_5_min("latest")
            self._check_get_interchange_5_min(df)

            assert df["Interval Start"].min() <= self.local_now() - pd.DateOffset(
                days=1,
            )

            # Data should be near-real-time
            assert df["Interval End"].max() >= self.local_now() - pd.DateOffset(
                minutes=5,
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
