import datetime
import functools
import http.server
import logging
import shutil
import socket
import threading
import time
from http.client import RemoteDisconnected
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from urllib.error import URLError
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import pytest
import requests
from pandas.core.dtypes.common import is_numeric_dtype

from gridstatus import IESO, ieso, utils
from gridstatus.base import NoDataFoundException, NotSupported
from gridstatus.ieso import _safe_find_float, _safe_find_int, _safe_find_text
from gridstatus.ieso_constants import (
    INTERTIE_ACTUAL_SCHEDULE_FLOW_HOURLY_COLUMNS,
    INTERTIE_FLOW_5_MIN_COLUMNS,
    INTERTIE_LIMITS_COLUMNS,
    MAXIMUM_DAYS_IN_PAST_FOR_COMPLETE_GENERATOR_REPORT,
    ONTARIO_LOCATION,
    RESOURCE_ADEQUACY_REPORT_BASE_URL,
    RESOURCE_ADEQUACY_REPORT_DATA_STRUCTURE_MAP,
    ZONAL_LOAD_COLUMNS,
)
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

TIME_COLUMN = "Interval Start"
IESO_FIXTURES = Path(__file__).parent.parent / "fixtures" / "ieso"

file_vcr = setup_vcr(
    source="ieso",
    record_mode=RECORD_MODE,
)


class TestIESO(BaseTestISO):
    iso = IESO()
    default_timezone = iso.default_timezone

    @pytest.mark.parametrize(
        "method",
        [
            "get_forecast_surplus_baseload_generation",
            "get_fuel_mix",
            "get_generator_report_hourly",
            "get_hoep_historical_hourly",
            "get_hoep_real_time_hourly",
            "get_in_service_transmission_limits",
            "get_intertie_actual_schedule_flow_hourly",
            "get_intertie_flow_5_min",
            "get_intertie_limits_day_ahead_hourly",
            "get_intertie_limits_real_time_5_min",
            "get_lmp_day_ahead_hourly",
            "get_lmp_day_ahead_hourly_intertie",
            "get_lmp_day_ahead_hourly_ontario_zonal",
            "get_lmp_day_ahead_hourly_virtual_zonal",
            "get_lmp_day_ahead_operating_reserves",
            "get_lmp_predispatch_hourly",
            "get_lmp_predispatch_hourly_intertie",
            "get_lmp_predispatch_hourly_ontario_zonal",
            "get_lmp_predispatch_hourly_virtual_zonal",
            "get_lmp_real_time_5_min",
            "get_lmp_real_time_5_min_intertie",
            "get_lmp_real_time_5_min_ontario_zonal",
            "get_lmp_real_time_5_min_virtual_zonal",
            "get_lmp_real_time_operating_reserves",
            "get_load_zonal_5_min",
            "get_load_zonal_hourly",
            "get_mcp_historical_5_min",
            "get_real_time_totals",
            "get_resource_adequacy_report",
            "get_shadow_prices_day_ahead_hourly",
            "get_shadow_prices_real_time_5_min",
            "get_solar_embedded_forecast",
            "get_solar_market_participant_forecast",
            "get_transmission_outages_planned",
            "get_wind_embedded_forecast",
            "get_wind_market_participant_forecast",
            "get_yearly_intertie_actual_schedule_flow_hourly",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    def test_init(self):
        assert self.iso is not None

    """get_fuel_mix"""

    # start is not a valid keyword argument for get_fuel_mix for IESO
    @pytest.mark.skip(reason="Not Applicable")
    def test_get_fuel_mix_date_or_start(self):
        pass

    @pytest.mark.integration
    def test_get_fuel_mix_historical(self):
        date = pd.Timestamp("2019-11-19")
        df = self.iso.get_fuel_mix(date)

        assert df.loc[0][TIME_COLUMN].date() == date.date()
        assert df.loc[0][TIME_COLUMN].tz is not None
        self._check_fuel_mix(df)

    def _serve_historical_fuel_mix(self, monkeypatch) -> None:
        """Hours from IESO's own yearly files, in place of the whole files."""

        def request(url, verbose=False):
            return Mock(content=(IESO_FIXTURES / url.split("/")[-1]).read_bytes())

        monkeypatch.setattr(self.iso, "_request", request)

    def test_get_fuel_mix_historical_single_date_returns_one_day(self, monkeypatch):
        self._serve_historical_fuel_mix(monkeypatch)

        df = self.iso.get_fuel_mix("2025-04-02")

        self._check_fuel_mix(df)
        day = self.local_start_of_day("2025-04-02")
        assert df[TIME_COLUMN].tolist() == [
            day + pd.Timedelta(hours=12),
            day + pd.Timedelta(hours=13),
        ]

    def test_get_fuel_mix_historical_end_is_exclusive(self, monkeypatch):
        self._serve_historical_fuel_mix(monkeypatch)
        day = self.local_start_of_day("2025-04-02")

        df = self.iso.get_fuel_mix("2025-04-02", end=day + pd.Timedelta(hours=13))

        assert df[TIME_COLUMN].tolist() == [day + pd.Timedelta(hours=12)]

    def test_get_fuel_mix_historical_other_and_missing_output(self, monkeypatch):
        self._serve_historical_fuel_mix(monkeypatch)

        # IESO lists the other fuel type without an output for the first hour
        df = self.iso.get_fuel_mix("2025-04-02")
        assert df["Other"].isna().tolist() == [True, False]
        assert df["Other"].iloc[1] == 0
        assert is_numeric_dtype(df["Other"])

        # The 2015 file has no other fuel type, and no solar output for one hour
        df = self.iso.get_fuel_mix("2015-03-25")
        self._check_fuel_mix(df)
        assert df["Other"].isna().all()
        assert df["Solar"].isna().tolist() == [True, False]
        assert df["Solar"].iloc[1] == 0

    @pytest.mark.parametrize("method", ["get_fuel_mix", "get_generator_report_hourly"])
    def test_end_today_includes_today(self, method, monkeypatch):
        today = self.local_start_of_today()
        starts = pd.date_range(today - pd.Timedelta(days=1), periods=48, freq="h")
        report = pd.DataFrame(
            {
                "Interval Start": starts,
                "Interval End": starts + pd.Timedelta(hours=1),
                "Generator Name": "GENERATOR",
                "Fuel Type": "GAS",
                "Output MW": 1.0,
                "Capability MW": 1.0,
                "Available Capacity MW": np.nan,
                "Forecast MW": np.nan,
            },
        )
        for fuel in ["Biofuel", "Hydro", "Nuclear", "Solar", "Wind"]:
            report = pd.concat(
                [
                    report,
                    report[report["Fuel Type"] == "GAS"].assign(
                        **{"Fuel Type": fuel.upper()},
                    ),
                ],
            )
        monkeypatch.setattr(self.iso, "_retrieve_fuel_mix", Mock(return_value=report))

        df = getattr(self.iso, method)(today - pd.Timedelta(days=1), end="today")

        assert df[TIME_COLUMN].drop_duplicates().tolist() == list(starts)

    @pytest.mark.integration
    def test_get_fuel_mix_historical_with_date_range(self):
        super().test_get_fuel_mix_historical_with_date_range(
            time_column=TIME_COLUMN,
        )

    @pytest.mark.integration
    def test_get_fuel_mix_range_two_days_with_day_start_endpoint(self):
        yesterday = utils._handle_date(
            "today",
            self.iso.default_timezone,
        ) - pd.Timedelta(days=1)
        yesterday = yesterday.replace(hour=1, minute=0, second=0, microsecond=0)
        start = yesterday - pd.Timedelta(hours=3)

        df = self.iso.get_fuel_mix(date=start, end=yesterday + pd.Timedelta(minutes=1))

        assert df[TIME_COLUMN].max() >= yesterday.replace(
            hour=0,
            minute=0,
            second=0,
        )
        assert df[TIME_COLUMN].min() <= start

    @pytest.mark.integration
    def test_get_fuel_mix_start_end_same_day(self):
        yesterday = utils._handle_date(
            "today",
            self.iso.default_timezone,
        ) - pd.Timedelta(days=1)
        start = yesterday.replace(hour=0, minute=5, second=0, microsecond=0)
        end = yesterday.replace(hour=6, minute=5, second=0, microsecond=0)
        df = self.iso.get_fuel_mix(date=start, end=end)
        # ignore last row, since it is sometime midnight of next day
        assert df[TIME_COLUMN].iloc[:-1].dt.date.unique().tolist() == [
            yesterday.date(),
        ]
        self._check_fuel_mix(df)

    @pytest.mark.integration
    def test_get_fuel_mix_in_future_raises_error(self):
        with pytest.raises(NotSupported):
            self.iso.get_fuel_mix(
                pd.Timestamp.now(tz=self.default_timezone).date()
                + pd.Timedelta(days=1),
            )

    """get_generator_report_hourly"""

    def test_get_generator_report_hourly_historical(self):
        date = pd.Timestamp.now(tz=self.default_timezone) - pd.DateOffset(days=30)
        date_str = date.strftime("%m/%d/%Y")

        with file_vcr.use_cassette(
            f"test_get_generator_report_hourly_historical_{date.date()}.yaml",
        ):
            df = self.iso.get_generator_report_hourly(date_str)
            assert isinstance(df, pd.DataFrame)
            assert df.loc[0][TIME_COLUMN].strftime("%m/%d/%Y") == date_str
            assert df.loc[0][TIME_COLUMN].tz is not None
            self._check_get_generator_report_hourly(df)

            timestamp_obj = date.date()
            df = self.iso.get_generator_report_hourly(timestamp_obj)
            assert isinstance(df, pd.DataFrame)
            assert df.loc[0][TIME_COLUMN].strftime(
                "%Y%m%d",
            ) == timestamp_obj.strftime("%Y%m%d")
            assert df.loc[0][TIME_COLUMN].tz is not None
            self._check_get_generator_report_hourly(df)

    def test_get_generator_report_hourly_historical_with_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone) - pd.DateOffset(days=30)
        end = start + pd.Timedelta(days=2)

        with file_vcr.use_cassette(
            f"test_get_generator_report_hourly_historical_with_date_range_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_generator_report_hourly(
                date=start.date(),
                end=end.date(),
            )
            self._check_get_generator_report_hourly(df)
            assert df[TIME_COLUMN].dt.day.nunique() == 2

    def test_get_generator_report_hourly_range_two_days_with_end(self):
        # Starts before midnight and ends after it
        start = (
            pd.Timestamp.now(tz=self.default_timezone) - pd.DateOffset(days=30)
        ).normalize() - pd.Timedelta(hours=2)
        end = start + pd.Timedelta(hours=3)

        with file_vcr.use_cassette(
            f"test_get_generator_report_hourly_range_two_days_with_end_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_generator_report_hourly(
                date=start,
                end=end,
            )
            assert df[TIME_COLUMN].min() == start
            assert df[TIME_COLUMN].max() == end
            assert df[TIME_COLUMN].dt.date.nunique() == 2
            self._check_get_generator_report_hourly(df)

    def test_get_generator_report_hourly_start_end_same_day(self):
        start = (
            pd.Timestamp.now(tz=self.default_timezone) - pd.DateOffset(days=30)
        ).normalize() + pd.Timedelta(hours=8)
        end = start + pd.Timedelta(hours=6)

        with file_vcr.use_cassette(
            f"test_get_generator_report_hourly_start_end_same_day_{start.date()}.yaml",
        ):
            df = self.iso.get_generator_report_hourly(date=start, end=end)
            assert df[TIME_COLUMN].iloc[:-1].dt.date.unique().tolist() == [start.date()]
            self._check_get_generator_report_hourly(df)

    def test_get_generator_report_hourly_today(self):
        with file_vcr.use_cassette("test_get_generator_report_hourly_today.yaml"):
            with self.travel_to_yesterday(hours=12):
                df = self.iso.get_generator_report_hourly("today")
                today = self.local_start_of_today()
            self._check_get_generator_report_hourly(df)
            assert (df[TIME_COLUMN].dt.date == today.date()).all()

    def test_get_generator_report_hourly_too_far_in_past_raises_error(self):
        with file_vcr.use_cassette(
            "test_get_generator_report_hourly_too_far_in_past.yaml",
        ):
            with pytest.raises(NotSupported):
                self.iso.get_generator_report_hourly(
                    pd.Timestamp.now(tz=self.default_timezone).date()
                    - pd.Timedelta(
                        days=MAXIMUM_DAYS_IN_PAST_FOR_COMPLETE_GENERATOR_REPORT + 1,
                    ),
                )

    def test_get_generator_report_hourly_in_future_raises_error(self):
        with file_vcr.use_cassette("test_get_generator_report_hourly_in_future.yaml"):
            with pytest.raises(NotSupported):
                self.iso.get_generator_report_hourly(
                    pd.Timestamp.now(tz=self.default_timezone).date()
                    + pd.Timedelta(days=1),
                )

    """get_interconnection_queue"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_interconnection_queue(self):
        pass

    """get_lmp"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_lmp_date_range(self, market=None):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_lmp_historical(self, market=None):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_lmp_today(self, market=None):
        pass

    @pytest.mark.skip(reason="Method no longer supported after IESO Market Renewal")
    def test_get_load_today(self):
        with pytest.raises(NotSupported):
            self.iso.get_load("today")

    @pytest.mark.skip(reason="Method no longer supported after IESO Market Renewal")
    def test_get_load_historical(self):
        with pytest.raises(NotSupported):
            self.iso.get_load("today")

    @pytest.mark.skip(reason="Method no longer supported after IESO Market Renewal")
    def test_get_load_historical_with_date_range(self):
        with pytest.raises(NotSupported):
            self.iso.get_load("today")

    def test_get_load_not_supported(self):
        with pytest.raises(NotSupported):
            self.iso.get_load("today")

    """get_load_forecast"""

    @pytest.mark.skip(reason="Method no longer supported after IESO Market Renewal")
    def test_get_load_forecast_today(self):
        with pytest.raises(NotSupported):
            self.iso.get_load_forecast("today")

    @pytest.mark.skip(reason="Method no longer supported after IESO Market Renewal")
    def test_get_load_forecast_historical(self):
        with pytest.raises(NotSupported):
            self.iso.get_load_forecast("today")

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_forecast_historical_with_date_range(self):
        pass

    """get_status"""

    @pytest.mark.integration
    def test_get_status_latest(self):
        # ensure there is a homepage if gridstatus can retrieve a status
        assert isinstance(self.iso.status_homepage, str)

    """get_storage"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_storage_historical(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_storage_today(self):
        pass

    # TODO: this is overridden in the base class
    def _check_time_columns(self, df, instant_or_interval="interval"):
        assert isinstance(df, pd.DataFrame)

        time_cols = [TIME_COLUMN, "Interval End"]
        ordered_by_col = TIME_COLUMN

        assert time_cols == df.columns[: len(time_cols)].tolist()
        # check all time cols are localized timestamps
        for col in time_cols:
            assert isinstance(df.loc[0][col], pd.Timestamp)
            assert df.loc[0][col].tz is not None

        self._check_ordered_by_time(df, ordered_by_col)

    def _check_fuel_mix(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.name is None

        time_type = "interval"
        self._check_time_columns(df, instant_or_interval=time_type)

        assert list(df.columns) == [
            "Interval Start",
            "Interval End",
            "Biofuel",
            "Gas",
            "Hydro",
            "Nuclear",
            "Solar",
            "Wind",
            "Other",
        ]

    def _check_get_generator_report_hourly(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.shape[0] >= 0

        time_type = "interval"
        self._check_time_columns(df, instant_or_interval=time_type)

        for col in [
            "Output MW",
            "Capability MW",
            "Available Capacity MW",
            "Forecast MW",
        ]:
            assert col in df.columns
            assert is_numeric_dtype(df[col])

        for col in ["Generator Name", "Fuel Type"]:
            assert col in df.columns
            assert df[col].dtype == "object"

        assert list(df["Fuel Type"].unique()) == [
            "BIOFUEL",
            "GAS",
            "HYDRO",
            "NUCLEAR",
            "OTHER",
            "SOLAR",
            "WIND",
        ]

    """get_mcp_real_time_5_min"""

    def _check_mcp(self, df: pd.DataFrame) -> None:
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "Non-sync 10 Min",
            "Sync 10 Min",
            "Reserves 30 Min",
            "Energy",
        ]

        assert sorted(df["Location"].unique()) == [
            "Manitoba",
            "Manitoba SK",
            "Michigan",
            "Minnesota",
            "New-York",
            "Ontario",
            "Quebec AT",
            "Quebec B5D.B31L",
            "Quebec D4Z",
            "Quebec D5A",
            "Quebec H4Z",
            "Quebec H9A",
            "Quebec P33C",
            "Quebec Q4C",
            "Quebec X2Y",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

    def test_get_mcp_real_time_5_min_date_range(self):
        with pytest.raises(NotSupported):
            self.iso.get_mcp_real_time_5_min()

    """get_mcp_historical_5_min"""

    def test_get_mcp_historical_5_min_date_range(self):
        start = pd.Timestamp("2025-02-01")

        with file_vcr.use_cassette(
            f"test_get_mcp_historical_5_min_date_range_{start.date()}.yaml",
        ):
            df = self.iso.get_mcp_historical_5_min(start)

        self._check_mcp(df)

        # Historical data starts at the beginning of the year and runs through
        # the end of the previous day
        assert df["Interval Start"].min() == self.local_start_of_day("2025-01-01")
        assert df["Interval End"].max() == pd.Timestamp(
            "2025-04-30 23:10:00",
            tz=self.default_timezone,
        )

    def test_get_mcp_historical_5_min_range_returns_only_the_range(self, monkeypatch):
        rows = [
            f"2025-02-0{day},1,{interval},1,2,3,4"
            for day in (1, 2, 3)
            for interval in (1, 2)
        ]
        file = "\n".join(
            [
                "Title",
                "Created",
                "For 2025",
                ",,,Ontario,Ontario,Ontario,Ontario",
                "DELIVERY_DATE,DELIVERY_HOUR,INTERVAL,10N,10S,30R,ENGY",
                *rows,
            ],
        )
        monkeypatch.setattr(
            "gridstatus.ieso.urlopen",
            lambda url, timeout: BytesIO(file.encode()),
        )

        df = self.iso.get_mcp_historical_5_min("2025-02-01", end="2025-02-03")

        assert df["Interval Start"].tolist() == [
            self.local_start_of_day(day) + pd.Timedelta(minutes=minutes)
            for day in ("2025-02-01", "2025-02-02")
            for minutes in (0, 5)
        ]

    def test_get_mcp_historical_5_min_thousands_separator_and_trailing_comma(
        self,
        monkeypatch,
    ):
        # Part of IESO's own 2015 file, whose rows end with a comma
        rows = [
            "\\\\Yearly Real Time Market Price Report,,,,,,,,,",
            "\\\\Created at 2018-08-29 08:00:47,,,,,,,,,",
            "\\\\For 2015,,,,,,,,,",
            ",,,New-York,New-York,New-York,Ontario,Ontario,Ontario,Ontario",
            "DELIVERY_DATE,DELIVERY_HOUR,INTERVAL,10N,30R,ENGY,10N,10S,30R,ENGY",
            "2015-01-27,8,8,147.53,129.02,241.08,147.53,147.53,129.02,237.01,",
            (
                '2015-01-27,8,9,"1,000.00","1,000.00","1,004.07",'
                '"1,000.00","1,000.00","1,000.00","1,000.00",'
            ),
        ]
        file = "\n".join(rows)
        monkeypatch.setattr(
            "gridstatus.ieso.urlopen",
            lambda url, timeout: BytesIO(file.encode()),
        )

        df = self.iso.get_mcp_historical_5_min("2015-01-27", end="2015-01-28")

        start = pd.Timestamp("2015-01-27 07:35", tz=self.default_timezone)
        assert df["Interval Start"].unique().tolist() == [
            start,
            start + pd.Timedelta(minutes=5),
        ]
        energy = df.set_index(["Location", "Interval Start"])["Energy"]
        assert energy["New-York"].tolist() == [241.08, 1004.07]
        assert energy["Ontario"].tolist() == [237.01, 1000.0]

    """get_hoep_real_time_hourly"""

    @pytest.mark.parametrize("end", [None, "2026-12-28"])
    def test_get_hoep_real_time_hourly_no_file_raises_no_data(self, end, monkeypatch):
        monkeypatch.setattr(
            self.iso,
            "_read_csv",
            Mock(side_effect=NoDataFoundException),
        )

        with pytest.raises(NoDataFoundException):
            self.iso.get_hoep_real_time_hourly("2026-12-26", end=end)

    """get_hoep_historical_hourly"""

    def test_get_hoep_historical_hourly_range_returns_only_the_range(self, monkeypatch):
        header = (
            "Date,Hour,HOEP,Hour 1 Predispatch,Hour 2 Predispatch,Hour 3 Predispatch,"
            "OR 10 Min Sync,OR 10 Min non-sync,OR 30 Min"
        )
        rows = [f"2024-02-0{day},1,1,2,3,4,5,6,7" for day in (1, 2, 3)]
        file = "\n".join(["Title", "Created", "For 2024", header, *rows])
        monkeypatch.setattr(
            "gridstatus.ieso.urlopen",
            lambda url, timeout: BytesIO(file.encode()),
        )

        df = self.iso.get_hoep_historical_hourly("2024-02-01", end="2024-02-03")

        assert df["Interval Start"].tolist() == [
            self.local_start_of_day("2024-02-01"),
            self.local_start_of_day("2024-02-02"),
        ]

    def test_get_hoep_historical_hourly_thousands_separator(self, monkeypatch):
        # Part of IESO's own 2015 file
        rows = [
            "\\\\Yearly HOEP OR Predispatch Report,,,,,,,,",
            "\\\\Created at 2018-08-30 08:02:56,,,,,,,,",
            "\\\\For 2015,,,,,,,,",
            (
                "Date,Hour,HOEP,Hour 1 Predispatch,Hour 2 Predispatch,"
                "Hour 3 Predispatch,OR 10 Min Sync,OR 10 Min non-sync,OR 30 Min"
            ),
            "2015-02-20,7,96.01,100.26,87.46,85.7,,,",
            '2015-02-20,8,"1,402.44",135.46,150,125.52,,,',
        ]
        file = "\n".join(rows)
        monkeypatch.setattr(
            "gridstatus.ieso.urlopen",
            lambda url, timeout: BytesIO(file.encode()),
        )

        df = self.iso.get_hoep_historical_hourly("2015-02-20", end="2015-02-21")

        assert df["HOEP"].tolist() == [96.01, 1402.44]

    def test_get_hoep_historical_hourly_date_range(self):
        start = pd.Timestamp("2024-02-01")

        with file_vcr.use_cassette(
            f"test_get_hoep_historical_hourly_date_range_{start.date()}.yaml",
        ):
            df = self.iso.get_hoep_historical_hourly(start)

        # NOTE: different columns from real-time
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "HOEP",
            "Hour 1 Predispatch",
            "Hour 2 Predispatch",
            "Hour 3 Predispatch",
            "OR 10 Min Sync",
            "OR 10 Min non-sync",
            "OR 30 Min",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()
        assert df["Interval Start"].min() == self.local_start_of_day("2024-01-01")
        assert df["Interval End"].max() == self.local_start_of_day("2025-01-01")

    """get_resource_adequacy_report"""

    # NOTE(kladar): we will see how future data rolls in and historical rolls off
    # NOTE(kladar, 2024-12-11): Tests rolled off, earliest is currently 2024-09-10, 92 days ago
    # Spans a past and a current report
    RESOURCE_ADEQUACY_TEST_DATES = [
        (
            (pd.Timestamp.now(tz=default_timezone) - pd.Timedelta(days=1)).strftime(
                "%Y-%m-%d",
            ),
            (pd.Timestamp.now(tz=default_timezone) + pd.Timedelta(days=1)).strftime(
                "%Y-%m-%d",
            ),
        ),
    ]

    REQUIRED_RESOURCE_ADEQUACY_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Forecast Supply Capacity",
        "Forecast Supply Energy MWh",
        "Forecast Supply Bottled Capacity",
        "Forecast Supply Regulation",
        "Total Forecast Supply",
        "Total Requirement",
        "Capacity Excess Shortfall",
        "Energy Excess Shortfall MWh",
        "Offered Capacity Excess Shortfall",
        "Resources Not Scheduled",
        "Imports Not Scheduled",
        "Nuclear Capacity",
        "Nuclear Outages",
        "Nuclear Offered",
        "Nuclear Scheduled",
        "Gas Capacity",
        "Gas Outages",
        "Gas Offered",
        "Gas Scheduled",
        "Hydro Capacity",
        "Hydro Outages",
        "Hydro Forecasted MWh",
        "Hydro Offered",
        "Hydro Scheduled",
        "Wind Capacity",
        "Wind Outages",
        "Wind Forecasted",
        "Wind Scheduled",
        "Solar Capacity",
        "Solar Outages",
        "Solar Forecasted",
        "Solar Scheduled",
        "Biofuel Capacity",
        "Biofuel Outages",
        "Biofuel Offered",
        "Biofuel Scheduled",
        "Other Capacity",
        "Other Outages",
        "Other Offered Forecasted",
        "Other Scheduled",
        "Manitoba Imports Offered",
        "Manitoba Imports Scheduled",
        "Minnesota Imports Offered",
        "Minnesota Imports Scheduled",
        "Michigan Imports Offered",
        "Michigan Imports Scheduled",
        "New York Imports Offered",
        "New York Imports Scheduled",
        "Quebec Imports Offered",
        "Quebec Imports Scheduled",
        "Total Internal Resources Outages",
        "Total Internal Resources Offered Forecasted",
        "Total Internal Resources Scheduled",
        "Total Imports Offers",
        "Total Imports Scheduled",
        "Total Imports Estimated",
        "Total Imports Capacity",
        "Manitoba Exports Offered",
        "Manitoba Exports Scheduled",
        "Minnesota Exports Offered",
        "Minnesota Exports Scheduled",
        "Michigan Exports Offered",
        "Michigan Exports Scheduled",
        "New York Exports Offered",
        "New York Exports Scheduled",
        "Quebec Exports Offered",
        "Quebec Exports Scheduled",
        "Total Exports Bids",
        "Total Exports Scheduled",
        "Total Exports Capacity",
        "Total Operating Reserve",
        "Minimum 10 Minute Operating Reserve",
        "Minimum 10 Minute Spin OR",
        "Load Forecast Uncertainties",
        "Additional Contingency Allowances",
        "Ontario Demand Forecast",
        "Ontario Peak Demand",
        "Ontario Northeast Peak Demand",
        "Ontario Southwest Peak Demand",
        "Ontario Northwest Peak Demand",
        "Ontario Southeast Peak Demand",
        "Ontario Average Demand",
        "Ontario Northeast Average Demand",
        "Ontario Southwest Average Demand",
        "Ontario Northwest Average Demand",
        "Ontario Southeast Average Demand",
        "Ontario Wind Embedded Forecast",
        "Ontario Solar Embedded Forecast",
        "Ontario Dispatchable Load Capacity",
        "Ontario Dispatchable Load Bid Forecasted",
        "Ontario Dispatchable Load Scheduled ON",
        "Ontario Dispatchable Load Scheduled OFF",
        "Ontario Hourly Demand Response Bid Forecasted",
        "Ontario Hourly Demand Response Scheduled",
        "Ontario Hourly Demand Response Curtailed",
        "Last Modified",
    ]

    @pytest.mark.parametrize(
        "date",
        [date[0] for date in RESOURCE_ADEQUACY_TEST_DATES],
    )
    def test_get_resource_adequacy_report_single_date_latest_report(
        self,
        date: str | datetime.date,
    ):
        with file_vcr.use_cassette(f"test_get_resource_adequacy_report_{date}.yaml"):
            df = self.iso.get_resource_adequacy_report(date, vintage="latest")

        assert isinstance(df, pd.DataFrame)
        assert df.shape == (24, 99)  # 24 rows and 99 columns for each file
        for col in self.REQUIRED_RESOURCE_ADEQUACY_COLUMNS:
            assert col in df.columns

        assert self._check_is_datetime_type(df["Interval Start"])
        assert self._check_is_datetime_type(df["Interval End"])
        assert self._check_is_datetime_type(df["Publish Time"])
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    @pytest.mark.parametrize(
        "date, end",
        RESOURCE_ADEQUACY_TEST_DATES,
    )
    def test_get_latest_resource_adequacy_report_date_range(self, date: str, end: str):
        with file_vcr.use_cassette(
            f"test_get_latest_resource_adequacy_report_{date}_to_{end}.yaml",
        ):
            df = self.iso.get_resource_adequacy_report(date, end=end, vintage="latest")

        assert isinstance(df, pd.DataFrame)
        assert df.shape[1] == 99
        for col in self.REQUIRED_RESOURCE_ADEQUACY_COLUMNS:
            assert col in df.columns
        expected_rows = ((pd.Timestamp(end) - pd.Timestamp(date)).days) * 24
        assert df.shape[0] == expected_rows

    def test_get_all_resource_adequacy_report_date_range(self):
        # Reports a month out have few versions to download
        today = pd.Timestamp.now(tz=self.default_timezone).normalize()
        date = (today + pd.Timedelta(days=30)).strftime("%Y-%m-%d")
        end = (today + pd.Timedelta(days=32)).strftime("%Y-%m-%d")

        with file_vcr.use_cassette(
            f"test_get_all_resource_adequacy_report_{date}_to_{end}.yaml",
        ):
            df = self.iso.get_resource_adequacy_report(date, end=end, vintage="all")

        assert isinstance(df, pd.DataFrame)
        assert df.shape[1] == 99
        for col in self.REQUIRED_RESOURCE_ADEQUACY_COLUMNS:
            assert col in df.columns
        assert df["Interval Start"].dt.date.nunique() == 2

    @file_vcr.use_cassette("test_get_latest_resource_adequacy_json.yaml")
    def test_get_latest_resource_adequacy_json(self):
        date = pd.Timestamp.now(tz=self.default_timezone)
        json_data, last_modified = self.iso._get_latest_resource_adequacy_json(date)

        assert isinstance(json_data, dict)
        assert isinstance(last_modified, pd.Timestamp)
        assert "Document" in json_data
        assert "DocHeader" in json_data["Document"]
        assert "DocBody" in json_data["Document"]

        doc_body = json_data["Document"]["DocBody"]
        assert "ForecastSupply" in doc_body
        assert "ForecastDemand" in doc_body
        assert "DeliveryDate" in doc_body

    @file_vcr.use_cassette("test_get_all_resource_adequacy_json.yaml")
    def test_get_all_resource_adequacy_json(self):
        date = pd.Timestamp.now(tz=self.default_timezone) + pd.Timedelta(days=30)
        json_data_with_times = self.iso._get_all_resource_adequacy_jsons(date)

        assert isinstance(json_data_with_times, list)
        for json_data, last_modified in json_data_with_times:
            assert isinstance(json_data, dict)
            assert isinstance(last_modified, pd.Timestamp)
            assert "Document" in json_data
            assert "DocHeader" in json_data["Document"]
            assert "DocBody" in json_data["Document"]

            doc_body = json_data["Document"]["DocBody"]
            assert "ForecastSupply" in doc_body
            assert "ForecastDemand" in doc_body
            assert "DeliveryDate" in doc_body

    def test_get_resource_adequacy_report_by_last_modified(self):
        last_modified = pd.Timestamp.now(tz=self.default_timezone) - pd.Timedelta(
            hours=1,
        )
        with file_vcr.use_cassette(
            "test_get_resource_adequacy_report_by_last_modified.yaml",
        ):
            df = self.iso.get_resource_adequacy_report_by_last_modified(
                last_modified,
            )

        assert isinstance(df, pd.DataFrame)
        assert df.shape[1] == 99
        for col in self.REQUIRED_RESOURCE_ADEQUACY_COLUMNS:
            assert col in df.columns
        assert (df["Last Modified"] > last_modified).all()

    @pytest.mark.parametrize("persistent_failure", [False, True])
    def test_incremental_adequacy_retries_transport_failures(
        self,
        persistent_failure: bool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        directory = f"{RESOURCE_ADEQUACY_REPORT_BASE_URL}/"
        files = ["PUB_Adequacy3_20261125_v92.xml", "PUB_Adequacy3_20261125_v93.xml"]
        listing = "\n".join(
            f'<a href="{name}">{name}</a> 25-Nov-2026 09:53' for name in files
        )
        report = Mock(ok=True, text="<Document>available</Document>")
        get = Mock(
            side_effect=[
                requests.ConnectionError("listing reset"),
                Mock(ok=True, text=listing),
                report,
                requests.ReadTimeout("file stalled"),
                requests.ReadTimeout("file stalled"),
                requests.ReadTimeout("file stalled") if persistent_failure else report,
            ],
        )
        monkeypatch.setattr("gridstatus.ieso.requests.get", get)
        monkeypatch.setattr("gridstatus.ieso.time.sleep", Mock())
        since = pd.Timestamp("2026-11-25 09:52", tz=self.default_timezone)
        if persistent_failure:
            with pytest.raises(requests.ReadTimeout):
                self.iso._get_all_resource_adequacy_jsons_by_last_modified(since)
        else:
            reports = self.iso._get_all_resource_adequacy_jsons_by_last_modified(since)
            assert len(reports) == 2
        assert [call.args[0] for call in get.call_args_list] == [
            directory,
            directory,
            directory + files[0],
            *[directory + files[1]] * 3,
        ]

    @pytest.mark.parametrize("by_last_modified", [False, True])
    def test_adequacy_missing_file_warns_and_keeps_available_reports(
        self,
        by_last_modified,
        monkeypatch,
        caplog,
    ):
        missing = "PUB_Adequacy3_20261126_v10.xml"
        available = "PUB_Adequacy3_20261126_v11.xml"
        listing = "\n".join(
            f'<a href="{file}">{file}</a> 27-Oct-2026 17:07'
            for file in (missing, available)
        )

        def request(url):
            if url.endswith(missing):
                raise NoDataFoundException("File not found")
            if url.endswith(available):
                return Mock(text="<Document>available</Document>")
            return Mock(text=listing)

        monkeypatch.setattr(self.iso, "_request", request)
        last_modified = pd.Timestamp("2026-10-27 17:00", tz=self.default_timezone)
        with caplog.at_level(logging.WARNING, logger="gridstatus"):
            if by_last_modified:
                reports = self.iso._get_all_resource_adequacy_jsons_by_last_modified(
                    last_modified,
                )
            else:
                reports = self.iso._get_all_resource_adequacy_jsons(
                    "2026-11-26",
                    last_modified,
                )

        assert reports == [
            (
                {"Document": "available"},
                pd.Timestamp("2026-10-27 17:07", tz=self.default_timezone),
            ),
        ]
        assert [record.levelno for record in caplog.records] == [logging.WARNING]
        assert missing in caplog.text

    def test_latest_adequacy_last_modified_is_the_time_of_its_own_file(
        self,
        monkeypatch,
    ):
        listing = "\n".join(
            f'<a href="{file}">{file}</a>  {listed_time}  190K'
            for file, listed_time in [
                ("PUB_Adequacy3.xml", "28-Dec-2026 16:12"),
                ("PUB_Adequacy3_20261226.xml", "26-Dec-2026 23:55"),
                ("PUB_Adequacy3_20261227.xml", "27-Dec-2026 23:55"),
                ("PUB_Adequacy3_20261227_v1.xml", "22-Nov-2026 16:12"),
            ]
        )

        def request(url):
            if url.endswith("PUB_Adequacy3_20261227.xml"):
                return Mock(text="<Document>latest</Document>")
            return Mock(text=listing)

        monkeypatch.setattr(self.iso, "_request", request)

        json_data, last_modified = self.iso._get_latest_resource_adequacy_json(
            "2026-12-27",
        )

        assert json_data == {"Document": "latest"}
        assert last_modified == pd.Timestamp("2026-12-27 23:55", tz="EST")

    @pytest.mark.parametrize("by_last_modified", [False, True])
    def test_adequacy_drops_copy_of_highest_version(
        self,
        by_last_modified,
        monkeypatch,
    ):
        start = self.local_start_of_day("2026-12-27")
        first, second = start - pd.Timedelta(hours=9), start - pd.Timedelta(hours=2)
        # The unversioned file, version 1 and version 2
        reports = [("second", second), ("first", first), ("second", second)]

        def parse(name):
            return pd.DataFrame(
                {
                    "Interval Start": [start],
                    "Interval End": [start + pd.Timedelta(hours=1)],
                    "Publish Time": [{"first": first, "second": second}[name]],
                },
            )

        monkeypatch.setattr(self.iso, "_parse_resource_adequacy_report", parse)
        for method in (
            "_get_all_resource_adequacy_jsons",
            "_get_all_resource_adequacy_jsons_by_last_modified",
        ):
            monkeypatch.setattr(self.iso, method, Mock(return_value=reports))

        if by_last_modified:
            df = self.iso.get_resource_adequacy_report_by_last_modified(first)
        else:
            df = self.iso.get_resource_adequacy_report(start, vintage="all")

        assert df["Publish Time"].tolist() == [first, second]

    @pytest.mark.parametrize(
        ("method", "kwargs"),
        [
            ("get_resource_adequacy_report", {"vintage": "latest"}),
            ("get_resource_adequacy_report", {"vintage": "all"}),
            ("get_solar_embedded_forecast", {}),
            ("get_wind_embedded_forecast", {}),
            ("get_solar_market_participant_forecast", {}),
            ("get_wind_market_participant_forecast", {}),
            ("get_shadow_prices_real_time_5_min", {}),
            ("get_shadow_prices_day_ahead_hourly", {}),
        ],
    )
    @pytest.mark.parametrize("end", [None, "2025-11-26"])
    def test_date_not_in_listing_raises_no_data(
        self,
        method,
        kwargs,
        end,
        monkeypatch,
    ):
        monkeypatch.setattr(self.iso, "_request", Mock(return_value=Mock(text="")))

        with pytest.raises(NoDataFoundException):
            getattr(self.iso, method)("2025-11-24", end=end, **kwargs)

    @pytest.mark.parametrize(
        ("method", "kwargs", "name"),
        [
            (
                "get_resource_adequacy_report",
                {"date": "2026-12-20", "vintage": "latest"},
                "PUB_Adequacy3_20261220.xml",
            ),
            (
                "get_resource_adequacy_report",
                {"date": "2026-12-20", "vintage": "all"},
                "PUB_Adequacy3_20261220.xml",
            ),
            (
                "get_resource_adequacy_report_by_last_modified",
                {},
                "PUB_Adequacy3_20261220.xml",
            ),
            (
                "get_shadow_prices_real_time_5_min",
                {"date": "2026-12-20"},
                "PUB_RealtimeConstrShadowPrices_20261220.xml",
            ),
            (
                "get_shadow_prices_day_ahead_hourly",
                {"date": "2026-12-20"},
                "PUB_DAConstrShadowPrices_20261220.xml",
            ),
        ],
    )
    def test_nothing_after_last_modified_raises_no_data(
        self,
        method,
        kwargs,
        name,
        monkeypatch,
    ):
        listing = f'<a href="{name}">{name}</a>  25-Dec-2026 08:03  1.1M'
        monkeypatch.setattr(self.iso, "_request", Mock(return_value=Mock(text=listing)))

        with pytest.raises(NoDataFoundException):
            getattr(self.iso, method)(last_modified="2026-12-26", **kwargs)

    def test_get_resource_adequacy_data_structure_map(self):
        data_map = RESOURCE_ADEQUACY_REPORT_DATA_STRUCTURE_MAP

        assert isinstance(data_map, dict)
        assert "supply" in data_map
        assert "demand" in data_map

        supply = data_map["supply"]
        assert "hourly" in supply
        assert "fuel_type_hourly" in supply
        assert "total_internal_resources" in supply
        assert "zonal_import_hourly" in supply

        demand = data_map["demand"]
        assert "ontario_demand" in demand
        assert "zonal_export_hourly" in demand
        assert "total_exports" in demand
        assert "reserves" in demand

    def test_extract_hourly_values(self):
        test_data = {
            "Capacities": {
                "Capacity": [
                    {"DeliveryHour": "1", "EnergyMW": "100"},
                    {"DeliveryHour": "2", "EnergyMW": "200"},
                    {"DeliveryHour": "3", "EnergyMW": "300"},
                    {"DeliveryHour": "4", "EnergyMW": "400"},
                    {"DeliveryHour": "5", "EnergyMW": "500"},
                    {"DeliveryHour": "6", "EnergyMW": "600"},
                    {"DeliveryHour": "7", "EnergyMW": "700"},
                    {"DeliveryHour": "8", "EnergyMW": "800"},
                    {"DeliveryHour": "9", "EnergyMW": "900"},
                    {"DeliveryHour": "10", "EnergyMW": "1000"},
                    {"DeliveryHour": "11", "EnergyMW": "1100"},
                    {"DeliveryHour": "12", "EnergyMW": "1200"},
                    {"DeliveryHour": "13", "EnergyMW": "1300"},
                    {"DeliveryHour": "14", "EnergyMW": "1400"},
                    {"DeliveryHour": "15", "EnergyMW": "1500"},
                    {"DeliveryHour": "16", "EnergyMW": "1600"},
                    {"DeliveryHour": "17", "EnergyMW": "1700"},
                    {"DeliveryHour": "18", "EnergyMW": "1800"},
                    {"DeliveryHour": "19", "EnergyMW": "1900"},
                    {"DeliveryHour": "20", "EnergyMW": "2000"},
                    {"DeliveryHour": "21", "EnergyMW": "2100"},
                    {"DeliveryHour": "22", "EnergyMW": "2200"},
                    {"DeliveryHour": "23", "EnergyMW": "2300"},
                    {"DeliveryHour": "24", "EnergyMW": "2400"},
                ],
            },
        }

        report_data = []
        self.iso._extract_hourly_values(
            data=test_data,
            path=["Capacities", "Capacity"],
            column_name="Test Capacity",
            value_key="EnergyMW",
            report_data=report_data,
        )

        assert len(report_data) == 24
        assert report_data[0]["DeliveryHour"] == 1
        assert report_data[0]["Test Capacity"] == 100.0
        assert report_data[1]["DeliveryHour"] == 2
        assert report_data[1]["Test Capacity"] == 200.0

    """get_forecast_surplus_baseload"""

    def test_get_forecast_surplus_baseload_generation_single_date(self):
        with file_vcr.use_cassette(
            "test_get_forecast_surplus_baseload_generation_2026-12-13.yaml",
        ):
            df = self.iso.get_forecast_surplus_baseload_generation("2026-12-13")

        self._check_forecast_surplus_baseload(df)
        assert df["Publish Time"].dt.strftime("%Y-%m-%d").unique() == ["2026-12-13"]
        assert df["Interval Start"].min() == self.local_start_of_day("2026-12-14")
        assert df["Interval End"].max() == self.local_start_of_day("2026-12-24")

    # IESO did not publish a file on 2026-12-14
    def test_get_forecast_surplus_baseload_generation_skipped_day(self):
        with file_vcr.use_cassette(
            "test_get_forecast_surplus_baseload_generation_2026-12-14.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_forecast_surplus_baseload_generation("2026-12-14")

    def test_get_forecast_surplus_baseload_generation_date_range(self):
        with file_vcr.use_cassette(
            "test_get_forecast_surplus_baseload_generation_2026-12-10_2026-12-13.yaml",
        ):
            df = self.iso.get_forecast_surplus_baseload_generation(
                "2026-12-10",
                end="2026-12-13",
            )

        self._check_forecast_surplus_baseload(df)
        assert df["Publish Time"].dt.strftime("%Y-%m-%d").unique().tolist() == [
            "2026-12-10",
            "2026-12-11",
            "2026-12-12",
        ]
        assert df["Interval Start"].min() == self.local_start_of_day("2026-12-11")
        assert df["Interval End"].max() == self.local_start_of_day("2026-12-23")

    def _check_forecast_surplus_baseload(self, df: pd.DataFrame) -> None:
        required_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Surplus Baseload MW",
            "Surplus State",
            "Action",
            "Export Forecast MW",
            "Minimum Generation Status",
        ]
        assert all(col in df.columns for col in required_columns)

        assert self._check_is_datetime_type(df["Interval Start"])
        assert self._check_is_datetime_type(df["Interval End"])
        assert self._check_is_datetime_type(df["Publish Time"])

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        assert (
            df["Surplus State"]
            .isin(
                [
                    "No Surplus",
                    "Managed with Exports",
                    "Nuclear Dispatch",
                    "Nuclear Shutdown",
                ],
            )
            .all()
        )

        assert df["Action"].isin(["Other", "Manoeuvre", "Shutdown", None]).all()

        assert is_numeric_dtype(df["Surplus Baseload MW"])
        assert is_numeric_dtype(df["Export Forecast MW"])

        publish_days = df["Publish Time"].nunique()
        assert publish_days == len(
            pd.date_range(
                df["Publish Time"].min().date(),
                df["Publish Time"].max().date(),
                freq="D",
            ),
        )
        assert df["Publish Time"].iloc[0].date() == df[
            "Interval Start"
        ].min().date() - pd.Timedelta(days=1)
        assert len(df) == 24 * 10 * publish_days
        assert len(df.columns) == 8

    """get_yearly_intertie_actual_schedule_flow_hourly"""

    @pytest.mark.parametrize("vintage", ["latest", "all"])
    @pytest.mark.parametrize(
        ("date", "last_modified"),
        [("2010-12-20", None), ("2026-12-20", "2027-01-01")],
    )
    def test_get_yearly_intertie_actual_schedule_flow_hourly_no_files(
        self,
        date,
        last_modified,
        vintage,
        monkeypatch,
    ):
        name = "PUB_IntertieScheduleFlowYear_2026.csv"
        listing = f'<a href="{name}">{name}</a>  29-Dec-2026 08:03  1.1M'
        monkeypatch.setattr(self.iso, "_request", Mock(return_value=Mock(text=listing)))

        with pytest.raises(NoDataFoundException):
            self.iso.get_yearly_intertie_actual_schedule_flow_hourly(
                date,
                vintage=vintage,
                last_modified=last_modified,
            )

    @pytest.mark.parametrize("date", ["2024-01-01"])
    def test_get_yearly_intertie_actual_schedule_flow_hourly_single_date(self, date):
        with file_vcr.use_cassette(
            f"test_get_yearly_intertie_actual_schedule_flow_hourly_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_yearly_intertie_actual_schedule_flow_hourly(date)

        self._check_intertie_schedule_flow(df)
        assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
        assert df["Interval Start"].max().date() == pd.Timestamp(date).date()
        assert len(df) == 24

    @pytest.mark.parametrize("date, end", [("2023-01-01", "2023-01-03")])
    def test_get_yearly_intertie_actual_schedule_flow_hourly_date_range(
        self,
        date,
        end,
    ):
        with file_vcr.use_cassette(
            f"test_get_yearly_intertie_actual_schedule_flow_hourly_{pd.Timestamp(date).strftime('%Y-%m-%d')}_{pd.Timestamp(end).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_yearly_intertie_actual_schedule_flow_hourly(
                date,
                end=end,
                vintage="latest",
            )

        self._check_intertie_schedule_flow(df)
        assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
        assert df["Interval Start"].max().date() == pd.Timestamp(end).date()
        assert (
            len(df)
            == 24 * (pd.Timestamp(end).date() - pd.Timestamp(date).date()).days + 1
        )

    @pytest.mark.parametrize("date", ["2024-01-01"])
    def test_get_yearly_intertie_actual_schedule_flow_hourly_all_vintage(self, date):
        with file_vcr.use_cassette(
            f"test_get_yearly_intertie_actual_schedule_flow_hourly_all_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_yearly_intertie_actual_schedule_flow_hourly(
                date,
                vintage="all",
            )
        self._check_intertie_schedule_flow(df)

    @pytest.mark.parametrize(
        "date, end",
        [("2024-01-01", "2025-01-02")],
    )
    def test_get_yearly_intertie_actual_schedule_flow_hourly_cross_year(
        self,
        date,
        end,
    ):
        with file_vcr.use_cassette(
            f"test_get_yearly_intertie_actual_schedule_flow_hourly_cross_year_{pd.Timestamp(date).strftime('%Y-%m-%d')}_{pd.Timestamp(end).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_yearly_intertie_actual_schedule_flow_hourly(date, end=end)

        self._check_intertie_schedule_flow(df)
        assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
        assert df["Interval Start"].max().date() == pd.Timestamp(end).date()
        assert (
            len(df)
            == 24 * (pd.Timestamp(end).date() - pd.Timestamp(date).date()).days + 1
        )

    def _check_intertie_schedule_flow(self, df):
        assert isinstance(df, pd.DataFrame)
        assert not df.empty
        assert self._check_is_datetime_type(df[TIME_COLUMN])
        assert self._check_is_datetime_type(df["Interval End"])
        assert self._check_is_datetime_type(df["Publish Time"])
        assert (df["Interval End"] - df[TIME_COLUMN] == pd.Timedelta(hours=1)).all()

        zone_prefixes = ["Manitoba", "Michigan", "Minnesota", "New York"]
        flow_types = ["Flow", "Import", "Export"]

        for zone in zone_prefixes:
            for flow_type in flow_types:
                col_name = f"{zone} {flow_type}"
                assert col_name in df.columns
                assert is_numeric_dtype(df[col_name])

        pq_columns = [col for col in df.columns if col.startswith("PQ")]
        assert len(pq_columns) > 0
        assert df[TIME_COLUMN].equals(df[TIME_COLUMN].sort_values())

    """get_intertie_actual_schedule_flow_hourly"""

    def _check_intertie_schedule_flow_hourly(self, df):
        assert list(df.columns) == INTERTIE_ACTUAL_SCHEDULE_FLOW_HOURLY_COLUMNS

        time_columns = [TIME_COLUMN, "Interval End", "Publish Time"]

        for col in time_columns:
            assert self._check_is_datetime_type(df[col])

        assert df[TIME_COLUMN].is_monotonic_increasing

        assert df[
            [col for col in df.columns if col not in time_columns]
        ].dtypes.unique() == np.dtype("float64")

        assert (df["Interval End"] - df[TIME_COLUMN] == pd.Timedelta(hours=1)).all()

    def test_get_intertie_actual_schedule_flow_hourly_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_intertie_actual_schedule_flow_hourly_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_intertie_actual_schedule_flow_hourly(start, end=end)

        self._check_intertie_schedule_flow_hourly(df)

        # Check that the data is for the specified date range
        assert df[TIME_COLUMN].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(hours=1)

    """get_intertie_flow_5_min"""

    def _check_intertie_flow_5_min(self, df):
        assert list(df.columns) == INTERTIE_FLOW_5_MIN_COLUMNS

        time_columns = [TIME_COLUMN, "Interval End", "Publish Time"]

        for col in time_columns:
            assert self._check_is_datetime_type(df[col])

        assert df[TIME_COLUMN].is_monotonic_increasing

        assert (df["Interval End"] - df[TIME_COLUMN] == pd.Timedelta(minutes=5)).all()

        # Make sure all columns except for the time columns are numeric
        assert df[
            [col for col in df.columns if col not in time_columns]
        ].dtypes.unique() == np.dtype("float64")

    def test_get_intertie_flow_5_min_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_intertie_flow_5_min_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_intertie_flow_5_min(start, end=end)

        self._check_intertie_flow_5_min(df)

        # Check that the data is for the specified date range
        assert df[TIME_COLUMN].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(minutes=5)

    """get_intertie_limits_real_time_5_min"""

    def _check_intertie_limits_real_time(self, df):
        assert list(df.columns) == INTERTIE_LIMITS_COLUMNS

        time_columns = [TIME_COLUMN, "Interval End"]

        for col in time_columns:
            assert self._check_is_datetime_type(df[col])

        assert df[TIME_COLUMN].is_monotonic_increasing

        assert (df["Interval End"] - df[TIME_COLUMN] == pd.Timedelta(minutes=5)).all()

        # Make sure all columns except for the time columns are numeric
        assert df[
            [col for col in df.columns if col not in time_columns]
        ].dtypes.unique() == np.dtype("float64")

    def test_get_intertie_limits_real_time_5_min_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_intertie_limits_real_time_5_min_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_intertie_limits_real_time_5_min(start, end=end)

        self._check_intertie_limits_real_time(df)

        # Check that the data is for the specified date range
        assert df[TIME_COLUMN].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(minutes=5)

    """get_intertie_limits_day_ahead_hourly"""

    def _check_intertie_limits_dam(self, df):
        assert list(df.columns) == INTERTIE_LIMITS_COLUMNS

        time_columns = [TIME_COLUMN, "Interval End"]

        for col in time_columns:
            assert self._check_is_datetime_type(df[col])

        assert df[TIME_COLUMN].is_monotonic_increasing

        assert (df["Interval End"] - df[TIME_COLUMN] == pd.Timedelta(hours=1)).all()

        # Make sure all columns except for the time columns are numeric
        assert df[
            [col for col in df.columns if col not in time_columns]
        ].dtypes.unique() == np.dtype("float64")

    def test_get_intertie_limits_day_ahead_hourly_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_intertie_limits_day_ahead_hourly_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_intertie_limits_day_ahead_hourly(start, end=end)

        self._check_intertie_limits_dam(df)

        # Check that the data is for the specified date range
        assert df[TIME_COLUMN].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(hours=1)

    """get_lmp_real_time_5_min"""

    def _check_lmp_data(
        self,
        data: pd.DataFrame,
        interval_minutes: int,
        predispatch: bool = False,
    ) -> None:
        column_list = [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        if predispatch:
            column_list.insert(column_list.index("Interval End") + 1, "Publish Time")

        assert data.columns.tolist() == column_list

        time_type = "interval"
        self._check_time_columns(data, instant_or_interval=time_type)

        assert np.allclose(
            data["LMP"],
            data["Energy"] + data["Loss"] + data["Congestion"],
        )

        assert (
            data["Interval End"] - data["Interval Start"]
            == pd.Timedelta(minutes=interval_minutes)
        ).all()

        assert data[TIME_COLUMN].is_monotonic_increasing

        # Make sure none of the locations have :LMP or :HUB in them
        assert not data["Location"].str.contains(":LMP").any()
        assert not data["Location"].str.contains(":HUB").any()

    def test_get_lmp_real_time_5_min_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.Timedelta(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_5_min(start, end=end)

        self._check_lmp_data(data, interval_minutes=5)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=5)

    """get_lmp_day_ahead_hourly"""

    def test_get_lmp_day_ahead_hourly_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_day_ahead_hourly(start, end=end)

        self._check_lmp_data(data, interval_minutes=60)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=60)

    """get_lmp_predispatch_hourly"""

    def test_get_lmp_predispatch_hourly_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_predispatch_hourly_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_predispatch_hourly(start, end=end)

        self._check_lmp_data(data, interval_minutes=60, predispatch=True)

        assert not data.duplicated(
            subset=["Interval Start", "Publish Time", "Location"],
        ).any()

        # Since we retrieve data by publish time, the data will go out 23 hours
        # after the end.
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == start + pd.Timedelta(hours=23)

        assert data["Publish Time"].min() > start
        assert data["Publish Time"].max() < end

    """get_lmp_real_time_5_min_virtual_zonal"""

    def _check_lmp_virtual_zonal_data(
        self,
        data: pd.DataFrame,
        interval_minutes: int,
        predispatch: bool = False,
    ) -> None:
        column_list = [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        if predispatch:
            column_list.insert(column_list.index("Interval End") + 1, "Publish Time")

        assert data.columns.tolist() == column_list

        time_type = "interval"
        self._check_time_columns(data, instant_or_interval=time_type)

        assert np.allclose(
            data["LMP"],
            data["Energy"] + data["Loss"] + data["Congestion"],
        )

        assert (
            data["Interval End"] - data["Interval Start"]
            == pd.Timedelta(minutes=interval_minutes)
        ).all()

        assert data[TIME_COLUMN].is_monotonic_increasing

        assert list(data["Location"].unique()) == [
            "EAST",
            "ESSA",
            "NIAGARA",
            "NORTHEAST",
            "NORTHWEST",
            "OTTAWA",
            "SOUTHWEST",
            "TORONTO",
            "WEST",
        ]

    def test_get_lmp_real_time_5_min_virtual_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.Timedelta(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_virtual_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_5_min_virtual_zonal(start, end=end)

        self._check_lmp_virtual_zonal_data(data, interval_minutes=5)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=5)

    """get_lmp_day_ahead_hourly_virtual_zonal"""

    def test_get_lmp_day_ahead_hourly_virtual_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=1)

        with file_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_virtual_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_day_ahead_hourly_virtual_zonal(start, end=end)

        self._check_lmp_virtual_zonal_data(data, interval_minutes=60)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=60)

    """get_lmp_predispatch_hourly_virtual_zonal"""

    def test_get_lmp_predispatch_hourly_virtual_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_predispatch_hourly_virtual_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_predispatch_hourly_virtual_zonal(start, end=end)

        self._check_lmp_virtual_zonal_data(data, interval_minutes=60, predispatch=True)

        assert not data.duplicated(
            subset=["Interval Start", "Publish Time", "Location"],
        ).any()

        assert data[TIME_COLUMN].min() == start
        # Since we retrieve data by publish time, the actual data will extend
        # beyond the end time by 23 hours
        assert data[TIME_COLUMN].max() == start + pd.Timedelta(hours=23)

        assert data["Publish Time"].min() > start
        assert data["Publish Time"].max() < end

    """get_lmp_real_time_5_min_intertie"""

    def _check_lmp_intertie(
        self,
        data: pd.DataFrame,
        interval_minutes: int,
        predispatch: bool = False,
    ) -> None:
        column_list = [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
            "External Congestion",
            "Interchange Scheduling Limit Price",
        ]

        if predispatch:
            # Add Publish Time after the Interval End column
            column_list.insert(
                column_list.index("Interval End") + 1,
                "Publish Time",
            )

        assert data.columns.tolist() == column_list

        time_type = "interval"
        self._check_time_columns(data, instant_or_interval=time_type)

        assert np.allclose(
            data["LMP"],
            data["Energy"]
            + data["Loss"]
            + data["Congestion"]
            + data["External Congestion"]
            + data["Interchange Scheduling Limit Price"],
        )

        assert (
            data["Interval End"] - data["Interval Start"]
            == pd.Timedelta(minutes=interval_minutes)
        ).all()

        assert data[TIME_COLUMN].is_monotonic_increasing

        assert list(data["Location"].unique()) == [
            "EC.MARITIMES_NYSI",
            "MB.SEVENSISTERS_MBSK",
            "MB.WHITESHELL_MBSI",
            "MD.CALVERTCLIFF_MISI",
            "MD.CALVERTCLIFF_NYSI",
            "MI.LUDINGTON_MISI",
            "MN.INTFALLS_MNSI",
            "NY.ROSETON_NYSI",
            "PQ.BEAUHARNOIS_PQBE",
            "PQ.BRYSON_PQXY",
            "PQ.KIPAWA_PQHZ",
            "PQ.MACLAREN_PQDA",
            "PQ.MASSON_PQHA",
            "PQ.OUTAOUAIS_PQAT",
            "PQ.PAUGAN_PQPC",
            "PQ.QUYON_PQQC",
            "PQ.RAPIDDESISLE_PQDZ",
            "WC.PRAIRERANGES_MISI",
        ]

    def test_get_lmp_real_time_5_min_intertie_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.Timedelta(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_intertie_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_5_min_intertie(start, end=end)

        self._check_lmp_intertie(data, interval_minutes=5)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=5)

    """get_lmp_day_ahead_hourly_intertie"""

    def test_get_lmp_day_ahead_hourly_intertie_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=1)

        with file_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_intertie_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_day_ahead_hourly_intertie(start, end=end)

        self._check_lmp_intertie(data, interval_minutes=60)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=60)

    """get_lmp_predispatch_hourly_intertie"""

    def test_get_lmp_predispatch_hourly_intertie_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_predispatch_hourly_intertie_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_predispatch_hourly_intertie(start, end=end)

        self._check_lmp_intertie(data, interval_minutes=60, predispatch=True)

        assert not data.duplicated(
            subset=["Interval Start", "Publish Time", "Location"],
        ).any()

        assert data[TIME_COLUMN].min() == start
        # Since we retrieve data by publish time, the actual data will extend
        # beyond the end time by 23 hours
        assert data[TIME_COLUMN].max() == start + pd.Timedelta(hours=23)

        assert data["Publish Time"].min() > start
        assert data["Publish Time"].max() < end

    @pytest.mark.parametrize(
        "method",
        [
            "get_lmp_predispatch_hourly",
            "get_lmp_predispatch_hourly_intertie",
            "get_lmp_predispatch_hourly_ontario_zonal",
            "get_lmp_predispatch_hourly_virtual_zonal",
        ],
    )
    def test_get_lmp_predispatch_end_is_exclusive(self, method, monkeypatch):
        end = pd.Timestamp("2026-12-28 08:12", tz=self.default_timezone)
        monkeypatch.setattr(
            self.iso,
            "_get_directory_files_and_timestamps",
            Mock(return_value=[("file", end)]),
        )
        monkeypatch.setattr(
            self.iso,
            "_process_urls_with_threadpool",
            Mock(return_value=pd.DataFrame({"Location": ["read the file"]})),
        )

        with pytest.raises(NoDataFoundException):
            getattr(self.iso, method)(
                end - pd.Timedelta(hours=1),
                end=end,
                error="raise",
            )

    """get_lmp_real_time_5_min_ontario_zonal"""

    def _check_lmp_ontario_zonal_data(
        self,
        data: pd.DataFrame,
        interval_minutes: int,
        predispatch: bool = False,
    ) -> None:
        column_list = [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]
        if predispatch:
            column_list.insert(column_list.index("Interval End") + 1, "Publish Time")

        assert data.columns.tolist() == column_list

        time_type = "interval"
        self._check_time_columns(data, instant_or_interval=time_type)

        assert np.allclose(
            data["LMP"],
            data["Energy"] + data["Loss"] + data["Congestion"],
        )

        assert (
            data["Interval End"] - data["Interval Start"]
            == pd.Timedelta(minutes=interval_minutes)
        ).all()

        assert data[TIME_COLUMN].is_monotonic_increasing
        assert (data["Location"] == ONTARIO_LOCATION).all()

    def test_get_lmp_real_time_5_min_ontario_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.Timedelta(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_ontario_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_5_min_ontario_zonal(start, end=end)

        self._check_lmp_ontario_zonal_data(data, interval_minutes=5)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=5)

    def test_get_lmp_real_time_5_min_ontario_zonal_today(self):
        """Test with today's data which uses the new XML schema (r2) with
        separate DeliveryDate/DeliveryHour elements and flat ZonalPrice
        elements."""
        start = pd.Timestamp.now(tz=self.default_timezone).normalize()
        end = start + pd.Timedelta(hours=1)

        with file_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_ontario_zonal_today_{start.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_5_min_ontario_zonal(start, end=end)

        self._check_lmp_ontario_zonal_data(data, interval_minutes=5)
        assert (data[TIME_COLUMN].dt.date == start.date()).all()

    def test_missing_file_raises_no_data_found(self, public_reports):
        start = pd.Timestamp("2025-09-01 09:00", tz=self.default_timezone)
        with pytest.raises(NoDataFoundException, match="File not found"):
            self.iso.get_lmp_real_time_5_min_ontario_zonal(start)

    @pytest.mark.parametrize(
        "method",
        [
            "get_lmp_real_time_5_min",
            "get_lmp_day_ahead_hourly",
            "get_lmp_real_time_operating_reserves",
            "get_lmp_day_ahead_operating_reserves",
        ],
    )
    def test_missing_csv_file_raises_no_data_found(self, method, public_reports):
        with pytest.raises(NoDataFoundException, match="File not found"):
            getattr(self.iso, method)("2024-12-27")

    def test_get_lmp_real_time_5_min_ontario_zonal_old_layout(self, public_reports):
        """IESO's own file from before it changed the layout in March 2026, published
        when only the first eight prices of the hour were out."""
        name = "PUB_RealtimeOntarioZonalPrice_2025090110.xml"
        directory = public_reports / "RealtimeOntarioZonalPrice"
        directory.mkdir()
        shutil.copy(IESO_FIXTURES / name, directory / name)
        start = pd.Timestamp("2025-09-01 09:00", tz=self.default_timezone)

        data = self.iso.get_lmp_real_time_5_min_ontario_zonal(start)

        self._check_lmp_ontario_zonal_data(data, interval_minutes=5)
        assert data["Interval Start"].tolist() == list(
            pd.date_range(start, periods=8, freq="5min"),
        )
        assert data["LMP"].tolist() == [
            29.83,
            30.61,
            30.59,
            29.84,
            30.34,
            30.61,
            30.6,
            30.6,
        ]
        assert np.allclose(
            data["LMP"],
            data["Energy"] + data["Congestion"] + data["Loss"],
        )
        assert (data["Loss"] != 0).any()

    """get_lmp_day_ahead_hourly_ontario_zonal"""

    def test_get_lmp_day_ahead_hourly_ontario_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=1)

        with file_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_ontario_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_day_ahead_hourly_ontario_zonal(start, end=end)

        self._check_lmp_ontario_zonal_data(data, interval_minutes=60)

        # Check that the data is for the specified date range
        assert data[TIME_COLUMN].min() == start
        assert data[TIME_COLUMN].max() == end - pd.Timedelta(minutes=60)

    """get_lmp_predispatch_hourly_ontario_zonal"""

    def test_get_lmp_predispatch_hourly_ontario_zonal_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_lmp_predispatch_hourly_ontario_zonal_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_lmp_predispatch_hourly_ontario_zonal(start, end=end)

        self._check_lmp_ontario_zonal_data(data, interval_minutes=60, predispatch=True)

        assert not data.duplicated(
            subset=["Interval Start", "Publish Time", "Location"],
        ).any()

        assert data[TIME_COLUMN].min() == start
        # Since we retrieve data by publish time, the actual data will extend
        # beyond the end time by 23 hours
        assert data[TIME_COLUMN].max() == start + pd.Timedelta(hours=23)

        assert data["Publish Time"].min() > start
        assert data["Publish Time"].max() < end

    """get_transmission_outages_planned"""

    def _check_transmission_outages_planned(self, data: pd.DataFrame) -> None:
        assert isinstance(data, pd.DataFrame)
        assert data.shape[0] >= 0

        assert set(data.columns) == {
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Outage ID",
            "Name",
            "Priority",
            "Recurrence",
            "Type",
            "Voltage",
            "Constraint",
            "Recall Time",
            "Status",
        }

        assert self._check_is_datetime_type(data["Interval Start"])
        assert self._check_is_datetime_type(data["Interval End"])
        assert self._check_is_datetime_type(data["Publish Time"])

        assert data["Outage ID"].dtype == "object"
        assert data["Name"].dtype == "object"
        assert data["Priority"].dtype == "object"
        assert data["Recurrence"].dtype == "object"
        assert data["Type"].dtype == "object"
        assert data["Voltage"].dtype == "object"
        assert data["Constraint"].dtype == "object"
        assert data["Recall Time"].dtype == "object"
        assert data["Status"].dtype == "object"

    def test_get_transmission_outages_planned_historical_date_range(self):
        # IESO keeps the planned outage files of only the three newest days
        start = self.local_start_of_today() - pd.DateOffset(days=1)
        end = start + pd.DateOffset(days=1)
        with file_vcr.use_cassette(
            f"transmission_outages_planned_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_transmission_outages_planned(start, end=end)

        self._check_transmission_outages_planned(data)
        assert data["Publish Time"].dt.date.unique().tolist() == [start.date()]

        assert not (
            data.duplicated(
                subset=[c for c in data.columns if c != "Publish Time"],
            ).any()
        )

    """get_in_service_transmission_limits"""

    def _check_transmission_limits(self, data: pd.DataFrame) -> None:
        assert set(data.columns) == {
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Issue Time",
            "Type",
            "Facility",
            "Operating Limit",
            "Comments",
        }

        assert self._check_is_datetime_type(data["Interval Start"])
        assert self._check_is_datetime_type(data["Interval End"])
        assert self._check_is_datetime_type(data["Publish Time"])
        assert self._check_is_datetime_type(data["Issue Time"])

        assert data["Facility"].dtype == "object"
        assert data["Type"].dtype == "object"
        assert data["Operating Limit"].dtype == "int64"
        assert data["Comments"].dtype == "object"

        assert not data.duplicated().any()

    def test_get_in_service_transmission_limits_historical_date(self):
        start = pd.Timestamp.now() - pd.DateOffset(days=30)

        with file_vcr.use_cassette(
            f"in_service_transmission_limits_historical_date_range_{start.date()}.yaml",
        ):
            data = self.iso.get_in_service_transmission_limits(start)

        self._check_transmission_limits(data)

    """get_outage_transmission_limits"""

    def test_get_outage_transmission_limits_latest(self):
        with file_vcr.use_cassette(
            "outage_transmission_limits_latest.yaml",
        ):
            data = self.iso.get_outage_transmission_limits("latest")

        self._check_transmission_limits(data)

    def test_get_outage_transmission_limits_historical_date(self):
        start = pd.Timestamp.now() - pd.DateOffset(days=30)

        with file_vcr.use_cassette(
            f"outage_transmission_limits_historical_date_range_{start.date()}.yaml",
        ):
            data = self.iso.get_outage_transmission_limits(start)

        self._check_transmission_limits(data)

    def test_get_outage_transmission_limits_reads_files_published_on_the_date(
        self,
        monkeypatch,
    ):
        request = Mock()
        monkeypatch.setattr(self.iso, "_request", request)
        monkeypatch.setattr(
            self.iso,
            "_process_transmission_limits",
            Mock(return_value=pd.DataFrame({"Facility": ["X2Y"]})),
        )

        self.iso.get_outage_transmission_limits("2026-12-29")

        # IESO published both of these files on December 29
        assert [call.args[0].split("/")[-1] for call in request.call_args_list] == [
            "PUB_TxLimitsOutage0to2Days_20261229.xml",
            "PUB_TxLimitsOutage3to34Days_20270101.xml",
        ]

    def test_get_outage_transmission_limits_keeps_both_reports_publish_times(
        self,
        monkeypatch,
    ):
        publish_times = {
            "0to2Days": "2026-12-31 02:07:00",
            "3to34Days": "2026-12-30 17:07:00",
        }

        def request(url, verbose=False):
            (report,) = [name for name in publish_times if name in url]
            return Mock(text=report)

        monkeypatch.setattr(self.iso, "_request", request)
        monkeypatch.setattr(
            self.iso,
            "_process_transmission_limits",
            lambda report: pd.DataFrame(
                {
                    "Publish Time": [pd.Timestamp(publish_times[report], tz="EST")],
                    "Facility": ["X2Y"],
                    "Operating Limit": [400],
                },
            ),
        )

        data = self.iso.get_outage_transmission_limits("latest")

        assert data["Publish Time"].tolist() == [
            pd.Timestamp("2026-12-31 02:07:00", tz="EST"),
            pd.Timestamp("2026-12-30 17:07:00", tz="EST"),
        ]

    def test_get_outage_transmission_limits_before_the_3_to_34_day_file_is_posted(
        self,
        monkeypatch,
    ):
        def request(url, verbose=False):
            if "3to34Days" in url:
                raise NoDataFoundException(f"File not found at {url}")
            return Mock(text="")

        monkeypatch.setattr(self.iso, "_request", request)
        limits = pd.DataFrame({"Facility": ["X2Y"]})
        monkeypatch.setattr(
            self.iso,
            "_process_transmission_limits",
            Mock(return_value=limits),
        )

        data = self.iso.get_outage_transmission_limits("2026-12-29")

        pd.testing.assert_frame_equal(data, limits)

        monkeypatch.setattr(
            self.iso,
            "_request",
            Mock(side_effect=NoDataFoundException("File not found")),
        )
        with pytest.raises(NoDataFoundException):
            self.iso.get_outage_transmission_limits("2026-12-29")

    """get_load_daily_zonal_5_min"""

    def _check_load_zonal(self, data: pd.DataFrame, frequency_minutes: int) -> None:
        assert isinstance(data, pd.DataFrame)
        assert data.shape[0] >= 0
        assert set(data.columns) == set(ZONAL_LOAD_COLUMNS)
        assert (
            data["Interval End"] - data["Interval Start"]
            == pd.Timedelta(minutes=frequency_minutes)
        ).all()

        numeric_cols = [
            col for col in data.columns if col not in ["Interval Start", "Interval End"]
        ]
        for col in numeric_cols:
            assert is_numeric_dtype(data[col])

    def test_get_load_zonal_5_min_historical_date_range(self):
        # IESO adds yesterday at about 7:30, so the day before is always out
        day = self.local_start_of_today() - pd.DateOffset(days=2)
        # The file for last year is removed at some point in the new one
        start = max(day - pd.Timedelta(hours=1), day.replace(month=1, day=1))
        end = day + pd.Timedelta(hours=1)

        with file_vcr.use_cassette(
            f"test_get_load_zonal_5_min_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_load_zonal_5_min(start, end=end)

        self._check_load_zonal(data, 5)

        assert data["Interval Start"].tolist() == list(
            pd.date_range(start, end, freq="5min", inclusive="left"),
        )

    def _write_load_zonal_file(
        self,
        directory,
        report: str,
        year: int,
        with_rows: bool = True,
    ) -> None:
        """The first and last day of a year in IESO's layout, with the year as load."""
        zones = (
            "NORTHWEST,NORTHEAST,OTTAWA,EAST,TORONTO,ESSA,BRUCE,SOUTHWEST,NIAGARA,WEST"
        )
        load = ",".join([str(year)] * 11)
        if report == "RealtimeDemandZonal":
            header = f"Date,Hour,Interval,Ontario Demand,{zones},Zones Total,DIFF"
            times = [f"{hour},{i}" for hour in range(1, 25) for i in range(1, 13)]
        else:
            header = f"Date,Hour,Ontario Demand,{zones.title()},Zone Total,Diff"
            times = [str(hour) for hour in range(1, 25)]
        rows = [
            f"{day},{time},{load},{year},0"
            for day in (f"{year}-01-01", f"{year}-12-31")
            for time in times
        ]
        (directory / report).mkdir(exist_ok=True)
        (directory / report / f"PUB_{report}_{year}.csv").write_text(
            "\n".join(
                ["Title", " CREATED AT ", f"FOR {year}", header, *(rows * with_rows)],
            ),
        )

    @pytest.mark.parametrize(
        ("method", "report", "minutes"),
        [
            ("get_load_zonal_5_min", "RealtimeDemandZonal", 5),
            ("get_load_zonal_hourly", "DemandZonal", 60),
        ],
    )
    def test_get_load_zonal_across_new_year(
        self,
        method,
        report,
        minutes,
        public_reports,
    ):
        get_load = getattr(self.iso, method)
        start = pd.Timestamp("2025-12-31 22:00", tz=self.default_timezone)
        new_year = pd.Timestamp("2026-01-01", tz=self.default_timezone)
        end = pd.Timestamp("2026-01-01 02:00", tz=self.default_timezone)
        intervals = pd.date_range(start, end, freq=f"{minutes}min", inclusive="left")

        self._write_load_zonal_file(public_reports, report, 2025)

        # Early on January 1, IESO has no file for the new year
        data = get_load(start, end=end)
        self._check_load_zonal(data, minutes)
        assert data["Interval Start"].tolist() == list(intervals[intervals < new_year])

        # Later on January 1, the new year's file is there with a header and no rows
        self._write_load_zonal_file(public_reports, report, 2026, with_rows=False)
        data = get_load(start, end=end)
        self._check_load_zonal(data, minutes)
        assert data["Interval Start"].tolist() == list(intervals[intervals < new_year])

        self._write_load_zonal_file(public_reports, report, 2026)

        data = get_load(start, end=end)
        self._check_load_zonal(data, minutes)
        assert data["Interval Start"].tolist() == list(intervals)
        assert (data["Ontario Demand"] == data["Interval Start"].dt.year).all()

        # A range that ends at New Year needs only the old year
        data = get_load(start, end=new_year)
        assert data["Interval Start"].tolist() == list(intervals[intervals < new_year])

        # Once IESO removes the old year, the new year's part is still there
        (public_reports / report / f"PUB_{report}_2025.csv").unlink()
        data = get_load(start, end=end)
        self._check_load_zonal(data, minutes)
        assert data["Interval Start"].tolist() == list(intervals[intervals >= new_year])

        (public_reports / report / f"PUB_{report}_2026.csv").unlink()
        with pytest.raises(NoDataFoundException, match="2025 to 2026"):
            get_load(start, end=end)

    """get_load_daily_zonal_hourly"""

    def test_get_load_zonal_hourly_historical_date_range(self):
        # NB: Data stopped updating here
        start = (
            pd.Timestamp.now(tz=self.default_timezone) - pd.DateOffset(days=30)
        ).floor("h")
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_load_zonal_hourly_historical_date_range_{start.date()}_{end.date()}.yaml",
        ):
            data = self.iso.get_load_zonal_hourly(start, end=end)

        self._check_load_zonal(data, 60)

        assert data["Interval Start"].min() == start
        assert data["Interval End"].max() == end

    def test_get_load_zonal_hourly_year_boundary_transition(self):
        start = pd.Timestamp("2025-12-29", tz=self.default_timezone).floor("h")
        end = pd.Timestamp("2026-01-02", tz=self.default_timezone)

        with file_vcr.use_cassette(
            "test_get_load_zonal_hourly_year_boundary_transition.yaml",
        ):
            data = self.iso.get_load_zonal_hourly(start, end=end)

        self._check_load_zonal(data, 60)

        assert data["Interval Start"].min() == start
        assert data["Interval End"].max() == end

        years_in_data = data["Interval Start"].dt.year.unique()
        assert 2025 in years_in_data
        assert 2026 in years_in_data

        assert data["Interval Start"].is_monotonic_increasing

    """get_real_time_totals"""

    def _check_real_time_totals(self, data: pd.DataFrame) -> None:
        assert list(data.columns) == [
            "Interval Start",
            "Interval End",
            "Total Energy",
            "Total Loss",
            "Market Total Load",
            "Total Dispatchable Load Scheduled Off",
            "Total 10S",
            "Total 10N",
            "Total 30R",
            "Ontario Load",
            "Flag",
        ]

        assert self._check_is_datetime_type(data["Interval Start"])
        assert self._check_is_datetime_type(data["Interval End"])

        assert data["Total Energy"].dtype == "float64"
        assert data["Total Loss"].dtype == "float64"
        assert data["Market Total Load"].dtype == "float64"
        assert data["Total Dispatchable Load Scheduled Off"].dtype == "float64"
        assert data["Total 10S"].dtype == "float64"
        assert data["Total 10N"].dtype == "float64"
        assert data["Total 30R"].dtype == "float64"
        assert data["Ontario Load"].dtype == "float64"

        assert data["Flag"].dtype == "object"

        assert (
            data["Interval End"] - data["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

        assert data["Interval Start"].is_monotonic_increasing

    def test_get_real_time_totals_historical_date_range(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=30)
        end_date = start_date + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_get_real_time_totals_historical_date_range_{start_date}_{end_date}.yaml",
        ):
            data = self.iso.get_real_time_totals(start_date, end=end_date)

        self._check_real_time_totals(data)

        assert data["Interval Start"].min() == pd.Timestamp(start_date)
        assert data["Interval End"].max() == pd.Timestamp(end_date)

    """get_variable_generation_forecast"""

    def _check_variable_generation_forecast(self, df: pd.DataFrame) -> None:
        assert isinstance(df, pd.DataFrame)
        assert not df.empty
        assert self._check_is_datetime_type(df["Interval Start"])
        assert self._check_is_datetime_type(df["Interval End"])
        assert self._check_is_datetime_type(df["Publish Time"])
        assert self._check_is_datetime_type(df["Last Modified"])

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        expected_cols = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Last Modified",
            "Zone",
            "Generation Forecast",
        ]
        assert all(col in df.columns for col in expected_cols)
        assert is_numeric_dtype(df["Generation Forecast"])

        for publish_time, forecast in df.groupby("Publish Time"):
            first_hour = publish_time.ceil("h")
            assert forecast["Interval Start"].min() == first_hour
            assert forecast["Interval End"].max() == first_hour + pd.Timedelta(hours=48)

    def test_get_solar_embedded_forecast_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_solar_embedded_forecast_historical_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_solar_embedded_forecast(start, end=end)

        self._check_variable_generation_forecast(df)

        assert df["Publish Time"].dt.date.unique().tolist() == [
            start.date(),
            (start + pd.DateOffset(days=1)).date(),
        ]

    def test_get_solar_embedded_forecast_all_versions(self):
        date = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=2,
        )

        with file_vcr.use_cassette(
            f"test_get_solar_embedded_forecast_all_{date.date()}.yaml",
        ):
            df = self.iso.get_solar_embedded_forecast(date, vintage="all")

        self._check_variable_generation_forecast(df)

        assert df["Publish Time"].nunique() > 1

    @pytest.mark.parametrize(
        "method",
        [
            "get_solar_embedded_forecast",
            "get_wind_embedded_forecast",
            "get_solar_market_participant_forecast",
            "get_wind_market_participant_forecast",
        ],
    )
    def test_variable_generation_all_versions_ordered_without_copies(
        self,
        method,
        monkeypatch,
    ):
        prefix = "PUB_VGForecastSummary_20261228"
        # The unversioned file is a copy of the highest version
        hours = {f"{prefix}.xml": 2, f"{prefix}_v1.xml": 1, f"{prefix}_v2.xml": 2}
        listing = "\n".join(
            f'<a href="{file}">{file}</a>  28-Dec-2026 0{hour}:56  102K'
            for file, hour in hours.items()
        )

        def fetch(base_url, file):
            # The first version is the last to arrive
            if file.endswith("_v1.xml"):
                time.sleep(0.5)
            forecast = {
                "ForecastDate": "2026-12-28",
                "ForecastInterval": {"ForecastHour": "5", "MWOutput": "1.5"},
            }
            fuels = [
                {
                    "FuelType": fuel,
                    "ResourceData": [
                        {"ZoneName": "EAST", "EnergyForecast": [forecast]},
                    ],
                }
                for fuel in ("Solar", "Wind")
            ]
            return {
                "Document": {
                    "DocBody": {
                        "ForecastTimeStamp": f"2026-12-28T0{hours[file]}:33:12",
                        "OrganizationData": [
                            {"OrganizationType": organization, "FuelData": fuels}
                            for organization in ("EMBEDDED", "MARKET PARTICIPANT")
                        ],
                    },
                },
            }

        monkeypatch.setattr(self.iso, "_request", Mock(return_value=Mock(text=listing)))
        monkeypatch.setattr(self.iso, "_fetch_and_parse_file", fetch)

        df = getattr(self.iso, method)("2026-12-28", vintage="all")

        assert df["Publish Time"].tolist() == [
            pd.Timestamp("2026-12-28 01:33:12", tz=self.default_timezone),
            pd.Timestamp("2026-12-28 02:33:12", tz=self.default_timezone),
        ]

    def test_get_wind_embedded_forecast_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_wind_embedded_forecast_historical_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_wind_embedded_forecast(start, end=end)

        self._check_variable_generation_forecast(df)
        assert df["Publish Time"].dt.date.unique().tolist() == [
            start.date(),
            (start + pd.DateOffset(days=1)).date(),
        ]

    def test_get_wind_market_participant_forecast_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_wind_market_participant_forecast_historical_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_wind_market_participant_forecast(start, end=end)

        self._check_variable_generation_forecast(df)
        assert df["Publish Time"].dt.date.unique().tolist() == [
            start.date(),
            (start + pd.DateOffset(days=1)).date(),
        ]

    def test_get_solar_market_participant_forecast_historical_date_range(self):
        start = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=3,
        )
        end = start + pd.DateOffset(days=2)

        with file_vcr.use_cassette(
            f"test_get_solar_market_participant_forecast_historical_{start.date()}_{end.date()}.yaml",
        ):
            df = self.iso.get_solar_market_participant_forecast(start, end=end)

        self._check_variable_generation_forecast(df)
        assert df["Publish Time"].dt.date.unique().tolist() == [
            start.date(),
            (start + pd.DateOffset(days=1)).date(),
        ]

    def _check_shadow_prices(self, df: pd.DataFrame):
        assert isinstance(df, pd.DataFrame)
        assert not df.empty
        assert set(df.columns) == {
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Constraint",
            "Shadow Price",
        }
        assert self._check_is_datetime_type(df["Interval Start"])
        assert self._check_is_datetime_type(df["Interval End"])
        assert self._check_is_datetime_type(df["Publish Time"])
        assert df["Shadow Price"].dtype == "float64"

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.now().normalize() - pd.Timedelta(days=12),
                pd.Timestamp.now().normalize() - pd.Timedelta(days=10),
            ),
        ],
    )
    def test_get_shadow_prices_real_time_5_min_historical_range(self, date, end):
        cassette_name = f"test_get_shadow_prices_real_time_5_min_historical_range_{pd.Timestamp(date, tz=self.default_timezone).date()}_{pd.Timestamp(end, tz=self.default_timezone).date()}.yaml"
        with file_vcr.use_cassette(cassette_name):
            df = self.iso.get_shadow_prices_real_time_5_min(date, end=end)
            self._check_shadow_prices(df)

            last_modified = pd.Timestamp(date, tz=self.default_timezone) + pd.Timedelta(
                hours=12,
            )
            filtered = self.iso.get_shadow_prices_real_time_5_min(
                date,
                last_modified=last_modified,
            )
            self._check_shadow_prices(filtered)
            assert (filtered["Publish Time"] >= last_modified).all()

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.now().normalize() - pd.Timedelta(days=12),
                pd.Timestamp.now().normalize() - pd.Timedelta(days=10),
            ),
        ],
    )
    def test_get_shadow_prices_day_ahead_hourly_historical_range(self, date, end):
        cassette_name = f"test_get_shadow_prices_day_ahead_hourly_historical_range_{pd.Timestamp(date, tz=self.default_timezone).date()}_{pd.Timestamp(end, tz=self.default_timezone).date()}.yaml"
        with file_vcr.use_cassette(cassette_name):
            df = self.iso.get_shadow_prices_day_ahead_hourly(date, end=end)
            self._check_shadow_prices(df)

            last_modified = pd.Timestamp(date, tz=self.default_timezone) + pd.Timedelta(
                hours=12,
            )
            filtered = self.iso.get_shadow_prices_day_ahead_hourly(
                date,
                last_modified=last_modified,
            )
            self._check_shadow_prices(filtered)
            assert (filtered["Publish Time"] >= last_modified).all()

        """get_lmp_real_time_operating_reserves"""

    def _check_lmp_real_time_5_min_operating_reserves(self, data: pd.DataFrame) -> None:
        assert data.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP 10S",
            "Congestion 10S",
            "LMP 10N",
            "Congestion 10N",
            "LMP 30R",
            "Congestion 30R",
        ]

        assert self._check_is_datetime_type(data["Interval Start"])
        assert self._check_is_datetime_type(data["Interval End"])

        assert data["Location"].dtype == "object"
        for col in [
            "LMP 10S",
            "Congestion 10S",
            "LMP 10N",
            "Congestion 10N",
            "LMP 30R",
            "Congestion 30R",
        ]:
            assert data[col].dtype == "float64"

        assert (
            data["Interval End"] - data["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

    def _check_lmp_day_ahead_operating_reserves(self, data: pd.DataFrame) -> None:
        assert data.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP 10S",
            "Congestion 10S",
            "LMP 10N",
            "Congestion 10N",
            "LMP 30R",
            "Congestion 30R",
        ]

        assert self._check_is_datetime_type(data["Interval Start"])
        assert self._check_is_datetime_type(data["Interval End"])

        assert data["Location"].dtype == "object"
        for col in [
            "LMP 10S",
            "Congestion 10S",
            "LMP 10N",
            "Congestion 10N",
            "LMP 30R",
            "Congestion 30R",
        ]:
            assert data[col].dtype == "float64"

        assert (
            data["Interval End"] - data["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def test_get_lmp_real_time_operating_reserves_historical_date_range(self):
        start_date = (pd.Timestamp.utcnow() - pd.DateOffset(days=3)).normalize()
        end_date = start_date + pd.DateOffset(hours=2)

        with file_vcr.use_cassette(
            f"test_lmp_get_real_time_5_min_operating_reserves_historical_date_range_{start_date.date()}_{end_date.date()}.yaml",
        ):
            data = self.iso.get_lmp_real_time_operating_reserves(
                start_date,
                end=end_date,
            )

        self._check_lmp_real_time_5_min_operating_reserves(data)

        assert data["Interval Start"].min() == start_date
        assert data["Interval Start"].max() == end_date - pd.Timedelta(minutes=5)

    def test_get_lmp_day_ahead_operating_reserves_historical_date_range(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=30)
        end_date = start_date + pd.DateOffset(days=1)

        with file_vcr.use_cassette(
            f"test_lmp_get_day_ahead_operating_reserves_historical_date_range_{start_date.date()}_{end_date.date()}.yaml",
        ):
            data = self.iso.get_lmp_day_ahead_operating_reserves(
                start_date,
                end=end_date,
            )

        self._check_lmp_day_ahead_operating_reserves(data)

        assert data["Interval Start"].min() == start_date
        assert data["Interval Start"].max() == end_date - pd.Timedelta(hours=1)


class TestIESOSafeXMLParsing:
    """Test the safe XML parsing helper functions."""

    def test_safe_find_text(self):
        """Test _safe_find_text with various scenarios."""
        # Valid element
        root = ElementTree.fromstring("<root><item>test_value</item></root>")
        assert _safe_find_text(root, "item") == "test_value"

        # Missing element
        assert _safe_find_text(root, "missing", default="default") == "default"

        # Empty element
        empty_root = ElementTree.fromstring("<root><item></item></root>")
        assert _safe_find_text(empty_root, "item", default="default") == "default"

        # Whitespace-only element
        ws_root = ElementTree.fromstring("<root><item>   </item></root>")
        assert _safe_find_text(ws_root, "item", default="default") == "default"

        # None element
        assert _safe_find_text(None, "item", default="default") == "default"

    def test_safe_find_int(self):
        """Test _safe_find_int with various scenarios."""
        # Valid number
        root = ElementTree.fromstring("<root><item>123</item></root>")
        assert _safe_find_int(root, "item") == 123

        # Missing element
        assert _safe_find_int(root, "missing", default=999) == 999

        # Invalid text
        invalid_root = ElementTree.fromstring("<root><item>not_a_number</item></root>")
        assert _safe_find_int(invalid_root, "item", default=999) == 999

    def test_safe_find_float(self):
        """Test _safe_find_float with various scenarios."""
        # Valid number
        root = ElementTree.fromstring("<root><item>123.45</item></root>")
        assert _safe_find_float(root, "item") == 123.45

        # Missing element
        assert _safe_find_float(root, "missing", default=999.99) == 999.99

        # Invalid text
        invalid_root = ElementTree.fromstring("<root><item>not_a_number</item></root>")
        assert _safe_find_float(invalid_root, "item", default=999.99) == 999.99

    def test_safe_find_with_namespaces(self):
        """Test safe find functions work with XML namespaces."""
        xml_with_ns = """<root xmlns:ns="http://example.com">
            <ns:item>test_value</ns:item>
            <ns:number>42</ns:number>
        </root>"""
        root = ElementTree.fromstring(xml_with_ns)
        ns = {"ns": "http://example.com"}

        assert _safe_find_text(root, "ns:item", namespaces=ns) == "test_value"
        assert _safe_find_int(root, "ns:number", namespaces=ns) == 42


class TestIESORequestTimeouts:
    iso = IESO()

    def test_request_retries_a_dropped_connection(self, monkeypatch):
        report = Mock(ok=True)
        get = Mock(side_effect=[requests.ConnectionError("reset")] * 2 + [report])
        monkeypatch.setattr("gridstatus.ieso.requests.get", get)
        monkeypatch.setattr("gridstatus.ieso.time.sleep", Mock())

        assert self.iso._request("https://reports-public.ieso.ca/public") is report

    def test_request_raises_when_every_connection_is_dropped(self, monkeypatch):
        get = Mock(side_effect=requests.ConnectionError("reset"))
        monkeypatch.setattr("gridstatus.ieso.requests.get", get)
        monkeypatch.setattr("gridstatus.ieso.time.sleep", Mock())

        with pytest.raises(requests.ConnectionError):
            self.iso._request("https://reports-public.ieso.ca/public")
        assert get.call_count == 3

    def test_request_gives_up_on_a_server_that_never_answers(
        self,
        monkeypatch,
        silent_server_url,
    ):
        monkeypatch.setattr(ieso, "REQUEST_TIMEOUT_SECONDS", 1)

        with pytest.raises(requests.exceptions.Timeout):
            self.iso._request(silent_server_url)

    @pytest.mark.parametrize(
        "dropped",
        [RemoteDisconnected("closed"), URLError(ConnectionResetError("reset"))],
    )
    def test_read_csv_retries_a_dropped_connection(self, dropped, monkeypatch):
        open_url = Mock(side_effect=[dropped, dropped, BytesIO(b"Hour,Price\n1,2.5\n")])
        monkeypatch.setattr("gridstatus.ieso.urlopen", open_url)
        monkeypatch.setattr("gridstatus.ieso.time.sleep", Mock())

        df = self.iso._read_csv("https://reports-public.ieso.ca/public/report.csv")
        assert df["Price"].tolist() == [2.5]

    def test_read_csv_gives_up_on_a_server_that_never_answers(
        self,
        monkeypatch,
        silent_server_url,
    ):
        monkeypatch.setattr(ieso, "REQUEST_TIMEOUT_SECONDS", 1)

        with pytest.raises(TimeoutError):
            self.iso._read_csv(silent_server_url)

    def test_read_csv_reads_a_served_file_and_raises_for_a_missing_one(
        self,
        tmp_path,
    ):
        (tmp_path / "report.csv").write_text(
            "CREATED AT 2026/11/25\nHour,Price\n1,2.5\n",
        )
        handler = functools.partial(
            http.server.SimpleHTTPRequestHandler,
            directory=str(tmp_path),
        )
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            base_url = f"http://127.0.0.1:{server.server_address[1]}"

            data = self.iso._read_csv(f"{base_url}/report.csv", skiprows=1)
            with pytest.raises(NoDataFoundException, match="File not found"):
                self.iso._read_csv(f"{base_url}/missing.csv", skiprows=1)
            server.shutdown()

        assert data.to_dict("records") == [{"Hour": 1, "Price": 2.5}]


@pytest.fixture
def public_reports(tmp_path, monkeypatch):
    """A folder that is served in place of IESO's public reports."""
    handler = functools.partial(
        http.server.SimpleHTTPRequestHandler,
        directory=str(tmp_path),
    )
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setattr(
            ieso,
            "PUBLIC_REPORTS_URL_PREFIX",
            f"http://127.0.0.1:{server.server_address[1]}",
        )
        yield tmp_path
        server.shutdown()


@pytest.fixture
def silent_server_url():
    """A server that accepts connections and never sends a byte."""
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen()
        yield f"http://127.0.0.1:{server.getsockname()[1]}/report.csv"


class TestIESOFailedFilesAreNotSkipped:
    iso = IESO()

    @staticmethod
    def _listing(report: str) -> Mock:
        files = [f"PUB_{report}_20260601_v1.xml", f"PUB_{report}_20260601_v2.xml"]
        return Mock(
            text="\n".join(
                f'<a href="{file}">{file}</a>  01-Jun-2026 0{hour}:00'
                for hour, file in enumerate(files, start=5)
            ),
        )

    @pytest.mark.parametrize(
        ("report", "fetch_method_name", "fetch"),
        [
            (
                "Adequacy3",
                "_fetch_and_parse_file",
                lambda iso: iso._get_all_resource_adequacy_jsons("2026-06-01"),
            ),
            (
                "Adequacy3",
                "_fetch_and_parse_file",
                lambda iso: iso._get_all_resource_adequacy_jsons_by_last_modified(
                    pd.Timestamp("2026-06-01", tz=iso.default_timezone),
                ),
            ),
            (
                "VGForecastSummary",
                "_fetch_and_parse_file",
                lambda iso: iso._get_variable_generation_forecast_json(
                    pd.Timestamp("2026-06-01", tz=iso.default_timezone),
                    vintage="all",
                ),
            ),
            (
                "RealtimeConstrShadowPrices",
                "_fetch_and_parse_shadow_prices_file",
                lambda iso: iso._get_all_shadow_prices_jsons("2026-06-01"),
            ),
        ],
        ids=[
            "resource_adequacy",
            "resource_adequacy_by_last_modified",
            "variable_generation_forecast",
            "shadow_prices",
        ],
    )
    def test_a_report_version_that_fails_raises(
        self,
        monkeypatch,
        report,
        fetch_method_name,
        fetch,
    ):
        def fetch_file(base_url: str, file: str) -> dict:
            if file.endswith("_v2.xml"):
                raise ValueError("not well-formed")
            return {"file": file}

        monkeypatch.setattr(
            self.iso,
            "_request",
            lambda *args, **kwargs: self._listing(report),
        )
        monkeypatch.setattr(self.iso, fetch_method_name, fetch_file)
        monkeypatch.setattr(ieso.time, "sleep", lambda seconds: None)

        # Returning version 1 alone would pass version 2 off as missing
        with pytest.raises(ValueError, match="not well-formed"):
            fetch(self.iso)

    def test_all_resource_adequacy_jsons_retries_a_dropped_connection(
        self,
        monkeypatch,
    ):
        attempts = []

        def fetch_file(base_url: str, file: str) -> dict:
            attempts.append(file)
            if file.endswith("_v2.xml") and attempts.count(file) == 1:
                raise RemoteDisconnected("Remote end closed connection")
            return {"file": file}

        monkeypatch.setattr(
            self.iso,
            "_request",
            lambda *args, **kwargs: self._listing("Adequacy3"),
        )
        monkeypatch.setattr(self.iso, "_fetch_and_parse_file", fetch_file)
        monkeypatch.setattr(ieso.time, "sleep", lambda seconds: None)

        fetched = self.iso._get_all_resource_adequacy_jsons("2026-06-01")

        assert sorted(json_data["file"] for json_data, _ in fetched) == [
            "PUB_Adequacy3_20260601_v1.xml",
            "PUB_Adequacy3_20260601_v2.xml",
        ]

    def test_resource_adequacy_report_that_cannot_be_parsed_raises(self, monkeypatch):
        monkeypatch.setattr(
            self.iso,
            "_get_all_resource_adequacy_jsons_by_last_modified",
            lambda last_modified: [
                ({"Document": {}}, pd.Timestamp("2026-06-01 05:00", tz="EST")),
            ],
        )

        # An empty frame would tell the caller there was nothing new
        with pytest.raises(KeyError):
            self.iso.get_resource_adequacy_report_by_last_modified("2026-06-01")

    def test_predispatch_prices_raise_when_one_file_fails(self, monkeypatch):
        start = pd.Timestamp("2026-06-01 00:00", tz=self.iso.default_timezone)
        monkeypatch.setattr(
            self.iso,
            "_get_directory_files_and_timestamps",
            lambda *args, **kwargs: [
                ("first.csv", start + pd.Timedelta(minutes=10)),
                ("second.csv", start + pd.Timedelta(minutes=70)),
            ],
        )

        def parse(url: str, verbose: bool = False, predispatch: bool = False):
            if url.endswith("second.csv"):
                raise requests.exceptions.ConnectionError("Connection reset by peer")
            return pd.DataFrame(
                {
                    "Interval Start": [start],
                    "Interval End": [start + pd.Timedelta(hours=1)],
                    "Publish Time": [start],
                    "Location": ["EAST"],
                    "LMP": [30.0],
                },
            )

        monkeypatch.setattr(self.iso, "_parse_lmp_hourly_virtual_zonal", parse)

        # Returning the first file alone would pass the second publication off
        # as missing
        with pytest.raises(requests.exceptions.ConnectionError):
            self.iso.get_lmp_predispatch_hourly_virtual_zonal(
                start,
                end=start + pd.Timedelta(hours=2),
            )
