import contextlib
import io
import json
import threading
import urllib.error
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import ClassVar
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import requests
import time_machine

from gridstatus import SPP, Markets, NoDataFoundException, NotSupported
from gridstatus.spp import (
    BAA_LOAD_THRESHOLD_MW,
    BASE_LOAD_FORECAST_MID_TERM_URL,
    BASE_LOAD_FORECAST_SHORT_TERM_URL,
    BASE_RESERVE_ZONE_FORECAST_URL,
    BASE_SOLAR_AND_WIND_MID_TERM_URL,
    BASE_SOLAR_AND_WIND_SHORT_TERM_URL,
    FILE_BROWSER_API_URL,
    FILE_BROWSER_DOWNLOAD_URL,
    LOCATION_TYPE_BUS,
    LOCATION_TYPE_HUB,
    LOCATION_TYPE_INTERFACE,
    LOCATION_TYPE_SETTLEMENT_LOCATION,
    SWPW_FUEL_MIX_START,
    BAAEnum,
    combine_baa_fuel_mix,
    fill_baa_column,
)
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

# Module-level and immutable so it is not a mutable default argument. Only ever
# consumed via set(), so a tuple is equivalent.
DEFAULT_LOCATION_TYPES = (
    LOCATION_TYPE_HUB,
    LOCATION_TYPE_INTERFACE,
    LOCATION_TYPE_SETTLEMENT_LOCATION,
)

api_vcr = setup_vcr(
    source="spp",
    record_mode=RECORD_MODE,
)

# SPP's file browser listings of the forecast files around the repeated hour on
# November 1, 2026, keyed by file system and folder.
with open(
    Path(__file__).parent.parent
    / "fixtures"
    / "spp"
    / "forecast_file_listings_2026_11_01.json",
) as listings_file:
    FALL_BACK_FORECAST_FILE_LISTINGS = json.load(listings_file)


def listed_file_path(url: str) -> str:
    """The file system, folder, and file name a download URL points to."""
    return url.removeprefix(f"{FILE_BROWSER_DOWNLOAD_URL}/").replace("?path=", "")


class TestSPP(BaseTestISO):
    iso = SPP()

    @pytest.mark.parametrize(
        "method",
        [
            "get_binding_constraints_day_ahead_hourly",
            "get_capacity_of_generation_on_outage",
            "get_day_ahead_operating_reserve_prices",
            "get_interchange_real_time",
            "get_lmp_real_time_weis",
            "get_load",
            "get_load_by_baa",
            "get_load_by_baa_hourly",
            "get_load_forecast",
            "get_load_forecast_by_baa",
            "get_load_forecast_mid_term",
            "get_load_forecast_short_term",
            "get_market_clearing_day_ahead",
            "get_market_clearing_real_time",
            "get_solar_and_wind_forecast_by_reserve_zone",
            "get_solar_and_wind_forecast_mid_term",
            "get_solar_and_wind_forecast_short_term",
            "get_ver_curtailments",
            "get_ver_curtailments_by_baa",
            "get_west_interchange_real_time",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    def test_reserve_zone_forecast_file_without_baa_column(self):
        """Files from before SPP's expansion into the west have no BAA column."""
        file = pd.DataFrame(
            {
                "IntervalEnd": ["11/24/2025 01:00:00", "11/24/2025 01:00:00"],
                " GMTIntervalEnd": ["11/24/2025 07:00:00", "11/24/2025 07:00:00"],
                " ReserveZone": [1, 2],
                " WindForecastMW": [100.0, 200.0],
                " WindActualMW": [110.0, 210.0],
                " SolarForecastMW": [0.0, 0.0],
                " SolarActualMW": [0.0, 0.0],
            },
        )
        with patch("gridstatus.spp.pd.read_csv", return_value=file):
            df = self.iso.get_solar_and_wind_forecast_by_reserve_zone("2025-11-24")

        assert df["BAA"].tolist() == ["SPP", "SPP"]
        assert df["Reserve Zone"].tolist() == [1, 2]
        assert df["Wind Forecast"].tolist() == [100.0, 200.0]

    def test_latest_not_supported_with_daily_lmp_files(self):
        with pytest.raises(NotSupported, match="daily files"):
            self.iso.get_lmp_real_time_5_min_by_location("latest", use_daily_files=True)

    @pytest.mark.parametrize(
        "method",
        [
            "get_capacity_of_generation_on_outage",
            "get_day_ahead_operating_reserve_prices",
            "get_hourly_load",
            "get_lmp_day_ahead_hourly",
            "get_lmp_day_ahead_hourly_by_bus",
            "get_market_clearing_day_ahead",
            "get_market_clearing_real_time",
            "get_solar_and_wind_forecast_short_term",
            "get_ver_curtailments",
            "get_ver_curtailments_by_baa",
        ],
    )
    @pytest.mark.parametrize("status", [404, 503])
    def test_only_a_missing_file_is_no_data(self, method, status):
        answer = urllib.error.HTTPError(
            "https://portal.spp.org",
            status,
            "",
            None,
            None,
        )
        expected_error = (
            NoDataFoundException if status == 404 else urllib.error.HTTPError
        )
        with patch("gridstatus.spp.pd.read_csv", side_effect=answer):
            with pytest.raises(expected_error):
                getattr(self.iso, method)("2026-12-10")

    def now(self):
        return pd.Timestamp.now(tz=self.iso.default_timezone)

    def latest_daily_file_date(self, file_system: str) -> pd.Timestamp:
        """The last day last month with a daily file. Listed, because SPP publishes
        them about 6 days later and some days never get one, such as 2026-12-10."""
        last_month = self.local_start_of_today().replace(day=1) - pd.DateOffset(days=1)
        response = requests.get(
            FILE_BROWSER_API_URL,
            params={
                "fsName": file_system,
                "type": "folder",
                "path": last_month.strftime("/%Y/%m/By_Day"),
            },
            timeout=60,
        )
        response.raise_for_status()
        latest_name = max(file["name"] for file in response.json())
        date = latest_name.removesuffix(".csv").split("-")[-1]
        return pd.Timestamp(date, tz=self.iso.default_timezone)

    def latest_dst_end(self) -> pd.Timestamp:
        """The start of the most recent second 1am hour. A computed date, because SPP
        moves each year's files into an annual zip a year or two later."""
        now = self.now()
        for year in (now.year, now.year - 1):
            november_first = pd.Timestamp(year=year, month=11, day=1)
            first_sunday = november_first + pd.offsets.Week(n=0, weekday=6)
            # 2am CDT becomes 1am CST
            dst_end = (first_sunday + pd.Timedelta(hours=7)).tz_localize("UTC")
            if dst_end < now - pd.Timedelta(days=2):
                return dst_end.tz_convert(self.iso.default_timezone)

    def _check_intervals_across_dst_end(self, df: pd.DataFrame, dst_end: pd.Timestamp):
        """Check a range from 10 minutes before to 10 minutes after the DST end."""
        expected = pd.date_range(
            dst_end - pd.Timedelta(minutes=10),
            periods=4,
            freq="5min",
        )
        starts = df["Interval Start"].drop_duplicates()
        # SPP sometimes leaves out one file next to the change
        assert starts.isin(expected).all()
        assert len(starts) >= 3
        assert (starts < dst_end).any()
        assert (starts >= dst_end).any()
        assert (df["Interval End"] == df["Interval Start"] + pd.Timedelta("5min")).all()

    """get_fuel_mix"""

    @pytest.fixture
    def reuse_fuel_mix_files(self):
        """Download each 365-day fuel mix file, 12 to 18 MB, once per test worker."""
        read_csv = pd.read_csv

        def read_csv_once(url, **options):
            if "GenMix365" not in str(url):
                return read_csv(url, **options)
            if url not in self.fuel_mix_files:
                self.fuel_mix_files[url] = read_csv(url, **options)
            return self.fuel_mix_files[url].copy()

        with patch("gridstatus.spp.pd.read_csv", side_effect=read_csv_once):
            yield

    fuel_mix_files: ClassVar[dict[str, pd.DataFrame]] = {}

    FUEL_MIX_COLS = [
        "Interval Start",
        "Interval End",
        "Coal",
        "Diesel Fuel Oil",
        "Hydro",
        "Natural Gas",
        "Nuclear",
        "Solar",
        "Waste Disposal Services",
        "Wind",
        "Waste Heat",
        "Other",
    ]

    FUEL_MIX_DETAILED_COLS = [
        "Interval Start",
        "Interval End",
        "Coal Market",
        "Coal Self",
        "Diesel Fuel Oil Market",
        "Diesel Fuel Oil Self",
        "Hydro Market",
        "Hydro Self",
        "Natural Gas Market",
        "Natural Gas Self",
        "Nuclear Market",
        "Nuclear Self",
        "Solar Market",
        "Solar Self",
        "Waste Disposal Services Market",
        "Waste Disposal Services Self",
        "Wind Market",
        "Wind Self",
        "Waste Heat Market",
        "Waste Heat Self",
        "Other Market",
        "Other Self",
    ]

    FUEL_MIX_OPTIONAL_COLS = [
        "Energy Storage",
    ]

    FUEL_MIX_DETAILED_OPTIONAL_COLS = [
        "Energy Storage Market",
        "Energy Storage Self",
    ]

    FUEL_MIX_BAA_COLS = [
        "Interval Start",
        "Interval End",
        "BAA",
        "Coal",
        "Diesel Fuel Oil",
        "Hydro",
        "Natural Gas",
        "Nuclear",
        "Solar",
        "Waste Disposal Services",
        "Wind",
        "Waste Heat",
        "Other",
    ]

    FUEL_MIX_DETAILED_BAA_COLS = [
        "Interval Start",
        "Interval End",
        "BAA",
        "Coal Market",
        "Coal Self",
        "Diesel Fuel Oil Market",
        "Diesel Fuel Oil Self",
        "Hydro Market",
        "Hydro Self",
        "Natural Gas Market",
        "Natural Gas Self",
        "Nuclear Market",
        "Nuclear Self",
        "Solar Market",
        "Solar Self",
        "Waste Disposal Services Market",
        "Waste Disposal Services Self",
        "Wind Market",
        "Wind Self",
        "Waste Heat Market",
        "Waste Heat Self",
        "Other Market",
        "Other Self",
    ]

    def _assert_fuel_mix_columns(
        self,
        df: pd.DataFrame,
        required: list[str],
        optional: list[str],
    ) -> None:
        assert all(c in df.columns for c in required)
        assert set(df.columns) <= set(required) | set(optional)

    def _check_fuel_mix(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.name is None
        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    # Base test uses dates >365 days old, which raises NotSupported
    @pytest.mark.integration
    def test_get_fuel_mix_historical(self):
        with pytest.raises(NotSupported):
            super().test_get_fuel_mix_historical(time_column="Interval Start")

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_date_or_start(self):
        with api_vcr.use_cassette("test_get_fuel_mix_date_or_start.yaml"):
            super().test_get_fuel_mix_date_or_start()

    # SPP writes the 365-day files once a day, at 5pm Central, so they hold nothing
    # for the current day before then.
    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_historical_with_date_range(self):
        with (
            self.travel_to_yesterday(hours=12),
            api_vcr.use_cassette("test_get_fuel_mix_historical_with_date_range.yaml"),
        ):
            super().test_get_fuel_mix_historical_with_date_range(
                time_column="Interval Start",
            )

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_range_two_days_with_day_start_endpoint(self):
        with api_vcr.use_cassette(
            "test_get_fuel_mix_range_two_days_with_day_start_endpoint.yaml",
        ):
            super().test_get_fuel_mix_range_two_days_with_day_start_endpoint(
                time_column="Interval Start",
            )

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_start_end_same_day(self):
        with api_vcr.use_cassette(
            "test_get_fuel_mix_start_end_same_day.yaml",
        ):
            super().test_get_fuel_mix_start_end_same_day(
                time_column="Interval Start",
            )

    def test_get_fuel_mix_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_latest.yaml"):
            fm = self.iso.get_fuel_mix(date="latest")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert fm["Interval Start"].iloc[0].tz.zone == self.iso.default_timezone
        assert "BAA" not in fm.columns

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            api_vcr.use_cassette("test_get_fuel_mix_today.yaml"),
        ):
            fm = self.iso.get_fuel_mix(date="today")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert "BAA" not in fm.columns

    def test_get_fuel_mix_detailed_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_detailed_latest.yaml"):
            fm = self.iso.get_fuel_mix_detailed(date="latest")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_DETAILED_COLS,
            self.FUEL_MIX_DETAILED_OPTIONAL_COLS,
        )
        assert "BAA" not in fm.columns

    def test_get_fuel_mix_too_old_raises(self):
        old_date = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ) - pd.Timedelta(days=400)
        with pytest.raises(NotSupported):
            self.iso.get_fuel_mix(date=old_date)

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_historical_recent(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.DateOffset(days=1)
        with api_vcr.use_cassette("test_get_fuel_mix_historical_recent.yaml"):
            fm = self.iso.get_fuel_mix(date=yesterday)

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert "BAA" not in fm.columns
        assert fm["Interval Start"].min() >= yesterday

    """get_fuel_mix_by_baa"""

    def test_get_fuel_mix_by_baa_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_by_baa_latest.yaml"):
            fm = self.iso.get_fuel_mix_by_baa(date="latest")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_BAA_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert fm["Interval Start"].iloc[0].tz.zone == self.iso.default_timezone
        assert set(fm["BAA"].unique()) == {"SPP", "SWPW"}

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_by_baa_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            api_vcr.use_cassette("test_get_fuel_mix_by_baa_today.yaml"),
        ):
            fm = self.iso.get_fuel_mix_by_baa(date="today")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_BAA_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert set(fm["BAA"].unique()) == {"SPP", "SWPW"}

    @pytest.mark.usefixtures("reuse_fuel_mix_files")
    def test_get_fuel_mix_by_baa_historical_recent(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.DateOffset(days=1)
        with api_vcr.use_cassette(
            "test_get_fuel_mix_by_baa_historical_recent.yaml",
        ):
            fm = self.iso.get_fuel_mix_by_baa(date=yesterday)

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_BAA_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert set(fm["BAA"].unique()).issubset({"SPP", "SWPW"})
        assert "SPP" in fm["BAA"].values
        assert fm["Interval Start"].min() >= yesterday

    """get_fuel_mix_by_baa_detailed"""

    def test_get_fuel_mix_by_baa_detailed_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_by_baa_detailed_latest.yaml"):
            fm = self.iso.get_fuel_mix_by_baa_detailed(date="latest")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_DETAILED_BAA_COLS,
            self.FUEL_MIX_DETAILED_OPTIONAL_COLS,
        )
        assert set(fm["BAA"].unique()) == {"SPP", "SWPW"}

    """get_lmp_real_time_5_min_by_location"""

    def _check_lmp_real_time_5_min_by_location(
        self,
        df,
        location_types=DEFAULT_LOCATION_TYPES,
    ):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "BAA",
            "Location",
            "Location Type",
            "PNode",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        assert set(df["Location Type"]) == set(location_types)

        assert df["Market"].unique() == [Markets.REAL_TIME_5_MIN.value]
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

        assert np.allclose(df["LMP"], df["Energy"] + df["Congestion"] + df["Loss"])

    @contextlib.contextmanager
    def _download_only_the_ends_of_the_day(self):
        """SPP has a file for every 5 minutes, and a day of them takes minutes. Download
        the first and last, and repeat some of the first one's rows in between."""
        format_url = SPP._format_5_min_url
        start_of_day = self.local_start_of_today()
        last_interval = start_of_day + pd.DateOffset(days=1) - pd.Timedelta(minutes=5)
        rows = None

        def url_or_file(iso, start, end, *args, **kwargs):
            nonlocal rows
            if start in (start_of_day, last_interval):
                url = format_url(iso, start, end, *args, **kwargs)
                if rows is None:
                    rows = pd.read_csv(url, nrows=20)
                return url
            interval_end = start.tz_convert("UTC") + pd.Timedelta(minutes=5)
            file = rows.assign(
                GMTIntervalEnd=interval_end.strftime("%m/%d/%Y %H:%M:%S"),
            )
            return io.StringIO(file.to_csv(index=False))

        with patch.object(SPP, "_format_5_min_url", url_or_file):
            yield

    def test_get_lmp_real_time_5_min_by_location_latest(self):
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_latest.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(date="latest")

        self._check_lmp_real_time_5_min_by_location(df)

        # Latest data should have one interval
        assert df["Interval Start"].nunique() == 1
        # Check that the max interval is relatively recent (within last 24 hours)
        max_interval = df["Interval Start"].max()
        assert max_interval >= self.local_start_of_today() - pd.DateOffset(days=1)
        assert max_interval <= self.local_now() + pd.Timedelta(hours=1)

    def test_get_lmp_real_time_5_min_by_location_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            self._download_only_the_ends_of_the_day(),
            api_vcr.use_cassette(
                "test_get_lmp_real_time_5_min_by_location_today.yaml",
            ),
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date="today",
                verbose=True,
            )
            start_of_day = self.local_start_of_today()

        self._check_lmp_real_time_5_min_by_location(df)

        end_of_day = start_of_day + pd.DateOffset(days=1)
        assert (
            df["Interval Start"].drop_duplicates().tolist()
            == (
                pd.date_range(start_of_day, end_of_day, freq="5min", inclusive="left")
            ).tolist()
        )

    def test_get_lmp_real_time_5_min_by_location_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0015 = three_days_ago + pd.DateOffset(minutes=15)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_date_range.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date=three_days_ago,
                end=three_days_ago_0015,
                verbose=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)

        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval End"].max() == three_days_ago_0015

    def test_get_lmp_real_time_5_min_by_location_historical_date(self):
        # For a historical date, the decorator only retrieves a single interval
        thirty_days_ago = self.local_start_of_today() - pd.DateOffset(days=30)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_historical_date.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date=thirty_days_ago,
                verbose=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)

        assert df["Interval Start"].min() == thirty_days_ago
        assert df["Interval End"].max() == thirty_days_ago + pd.DateOffset(minutes=5)

    def test_get_lmp_real_time_5_min_by_location_last_interval_of_day(self):
        two_days_ago = self.local_start_of_today() - pd.DateOffset(days=2)
        two_days_ago_2355 = two_days_ago + pd.DateOffset(hours=23, minutes=55)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_last_interval_of_day.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                (two_days_ago_2355, two_days_ago_2355 + pd.DateOffset(minutes=5)),
            )

        self._check_lmp_real_time_5_min_by_location(df)

        assert df["Interval Start"].min() == two_days_ago_2355
        assert df["Interval End"].max() == two_days_ago_2355 + pd.DateOffset(minutes=5)

    @pytest.mark.parametrize(
        "location_type",
        [
            LOCATION_TYPE_HUB,
            LOCATION_TYPE_INTERFACE,
            LOCATION_TYPE_SETTLEMENT_LOCATION,
        ],
    )
    def test_get_lmp_real_time_5_min_by_location_filters_location(self, location_type):
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_location_filters_location_{location_type}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date="latest",
                location_type=location_type,
            )

        self._check_lmp_real_time_5_min_by_location(df, location_types=[location_type])

    def test_get_lmp_real_time_5_min_by_location_dst_end(self):
        dst_end = self.latest_dst_end()
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_location_dst_end_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                dst_end - pd.Timedelta(minutes=10),
                dst_end + pd.Timedelta(minutes=10),
            )

        self._check_intervals_across_dst_end(df, dst_end)

    def test_get_lmp_real_time_5_min_by_location_with_daily_files(self):
        """Test that we can get LMP data using daily files."""
        date = self.latest_daily_file_date("rtbm-lmp-by-location")
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_location_with_daily_files_{date.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date=date,
                use_daily_files=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)
        assert df["Interval Start"].min() == date
        assert df["Interval End"].max() == date + pd.DateOffset(days=1)

    """get_lmp_real_time_5_min_by_bus"""

    def _check_lmp_real_time_5_min_by_bus(self, df):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "BAA",
            "Location",
            "Location Type",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        assert df["Market"].unique() == [Markets.REAL_TIME_5_MIN.value]

        assert df["Location Type"].unique() == [LOCATION_TYPE_BUS]
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

        assert np.allclose(df["LMP"], df["Energy"] + df["Congestion"] + df["Loss"])

    def test_get_lmp_real_time_5_min_by_bus_latest(self):
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_latest.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(date="latest")

        self._check_lmp_real_time_5_min_by_bus(df)
        # Latest data should have one interval
        assert df["Interval Start"].nunique() == 1
        # Check that the max interval is relatively recent (within last 24 hours)
        max_interval = df["Interval Start"].max()
        assert max_interval >= self.local_start_of_today() - pd.DateOffset(days=1)
        assert max_interval <= self.local_now() + pd.Timedelta(hours=1)

    def test_get_lmp_real_time_5_min_by_bus_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            self._download_only_the_ends_of_the_day(),
            api_vcr.use_cassette(
                "test_get_lmp_real_time_5_min_by_bus_today.yaml",
            ),
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(date="today", verbose=True)
            start_of_day = self.local_start_of_today()

        self._check_lmp_real_time_5_min_by_bus(df)

        end_of_day = start_of_day + pd.DateOffset(days=1)
        assert (
            df["Interval Start"].drop_duplicates().tolist()
            == (
                pd.date_range(start_of_day, end_of_day, freq="5min", inclusive="left")
            ).tolist()
        )

    def test_get_lmp_real_time_5_min_by_bus_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0015 = three_days_ago + pd.DateOffset(minutes=15)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_date_range.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                date=three_days_ago,
                end=three_days_ago_0015,
            )

        self._check_lmp_real_time_5_min_by_bus(df)

        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval End"].max() == three_days_ago_0015

    def test_get_lmp_real_time_5_min_by_bus_historical_date(self):
        # For a historical date, the decorator only retrieves a single interval
        thirty_days_ago = self.local_start_of_today() - pd.DateOffset(days=30)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_historical_date.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(date=thirty_days_ago)

        self._check_lmp_real_time_5_min_by_bus(df)

        assert df["Interval Start"].min() == thirty_days_ago
        assert df["Interval End"].max() == thirty_days_ago + pd.DateOffset(minutes=5)

    def test_get_lmp_real_time_5_min_by_bus_last_interval_of_day(self):
        two_days_ago = self.local_start_of_today() - pd.DateOffset(days=2)
        two_days_ago_2355 = two_days_ago + pd.DateOffset(hours=23, minutes=55)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_last_interval_of_day.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                (two_days_ago_2355, two_days_ago_2355 + pd.DateOffset(minutes=5)),
            )

        self._check_lmp_real_time_5_min_by_bus(df)

        assert df["Interval Start"].min() == two_days_ago_2355
        assert df["Interval End"].max() == two_days_ago_2355 + pd.DateOffset(minutes=5)

    def test_get_lmp_real_time_5_min_by_bus_from_the_daily_file(self):
        daily_file = (
            "Interval End,GMT Interval End, PNODE Name, LMP, MLC, MCC, MEC,BAA\n"
            "12/15/2026 00:05:00,12/15/2026 06:05:00,CSWS112_WGORLD1,"
            "23.0339,-0.0803,0.0000,23.1142,SPP\n"
        )
        read_urls = []
        parse_csv = pd.read_csv

        def read_csv(url, **kwargs):
            read_urls.append(url)
            return parse_csv(io.StringIO(daily_file), **kwargs)

        with patch("gridstatus.spp.pd.read_csv", side_effect=read_csv):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                pd.Timestamp("2026-12-15"),
                use_daily_files=True,
            )

        assert [url.split("?path=")[-1] for url in read_urls] == [
            "/2026/12/By_Day/RTBM-LMP-DAILY-BUS-20261215.csv",
        ]
        self._check_lmp_real_time_5_min_by_bus(df)
        assert df[["Interval Start", "Location", "LMP"]].to_dict("records") == [
            {
                "Interval Start": pd.Timestamp("2026-12-15 00:00", tz="US/Central"),
                "Location": "CSWS112_WGORLD1",
                "LMP": 23.0339,
            },
        ]

    def test_get_lmp_real_time_5_min_by_bus_dst_end(self):
        dst_end = self.latest_dst_end()
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_bus_dst_end_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                dst_end - pd.Timedelta(minutes=10),
                dst_end + pd.Timedelta(minutes=10),
            )

        self._check_intervals_across_dst_end(df, dst_end)

    """get_lmp_day_ahead_hourly"""

    def _check_lmp_day_ahead_hourly(
        self,
        df,
        location_types=DEFAULT_LOCATION_TYPES,
    ):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "BAA",
            "Location",
            "Location Type",
            "PNode",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        assert set(df["Location Type"]) == set(location_types)
        assert df["Market"].unique() == [Markets.DAY_AHEAD_HOURLY.value]
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        assert np.allclose(df["LMP"], df["Energy"] + df["Congestion"] + df["Loss"])

    @pytest.mark.integration
    def test_get_lmp_day_ahead_hourly_latest_not_supported(self):
        with pytest.raises(NotSupported):
            self.iso.get_lmp_day_ahead_hourly(date="latest")

    def test_get_lmp_day_ahead_hourly_today(self):
        with api_vcr.use_cassette(
            "test_get_lmp_day_ahead_hourly_today.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(date="today")

        self._check_lmp_day_ahead_hourly(df)
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self.local_start_of_today() + pd.DateOffset(
            days=1,
        )

    def test_get_lmp_day_ahead_hourly_date_range(self):
        four_days_ago = self.local_start_of_today() - pd.DateOffset(days=4)
        two_days_ago = four_days_ago + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_date_range_{four_days_ago.strftime('%Y%m%d')}_{two_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(
                start=four_days_ago,
                end=two_days_ago,
            )

        self._check_lmp_day_ahead_hourly(df)

        assert df["Interval Start"].min() == four_days_ago
        # Not end day inclusive
        assert df["Interval End"].max() == two_days_ago

    def test_get_lmp_day_ahead_hourly_filters_location(self):
        with api_vcr.use_cassette(
            "test_get_lmp_day_ahead_hourly_filters_location_Hub.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(
                date="today",
                location_type=LOCATION_TYPE_HUB,
            )

        self._check_lmp_day_ahead_hourly(df, location_types=[LOCATION_TYPE_HUB])

    """get_lmp_day_ahead_hourly_by_bus"""

    def _check_lmp_day_ahead_hourly_by_bus(self, df):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "BAA",
            "Location",
            "Location Type",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
        ]

        assert df["Market"].unique() == [Markets.DAY_AHEAD_HOURLY.value]
        assert df["Location Type"].unique() == [LOCATION_TYPE_BUS]
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        assert np.allclose(df["LMP"], df["Energy"] + df["Congestion"] + df["Loss"])

    @pytest.mark.integration
    def test_get_lmp_day_ahead_hourly_by_bus_latest_not_supported(self):
        with pytest.raises(NotSupported):
            self.iso.get_lmp_day_ahead_hourly_by_bus(date="latest")

    def test_get_lmp_day_ahead_hourly_by_bus_date_range(self):
        four_days_ago = self.local_start_of_today() - pd.DateOffset(days=4)
        two_days_ago = four_days_ago + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_by_bus_date_range_{four_days_ago.strftime('%Y%m%d')}_{two_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly_by_bus(
                start=four_days_ago,
                end=two_days_ago,
            )

        self._check_lmp_day_ahead_hourly_by_bus(df)
        assert df["Interval Start"].min() == four_days_ago
        # Not end day inclusive
        assert df["Interval End"].max() == two_days_ago

    # This is not a method in the class, but the base class calls it. So we need to
    # override these tests
    """get_lmp"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_lmp_date_range(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_lmp_historical(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_lmp_today(self):
        pass

    """get_operating_reserves"""

    OPERATING_RESERVES_COLUMNS = [
        "Time",
        "Interval Start",
        "Interval End",
        "Reserve Zone",
        "Reg_Up_Cleared",
        "Reg_Dn_Cleared",
        "Ramp_Up_Cleared",
        "Ramp_Dn_Cleared",
        "Unc_Up_Cleared",
        "STS_Unc_Up_Cleared",
        "Spin_Cleared",
        "Supp_Cleared",
        "BAA",
    ]

    def test_get_operating_reserves(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.DateOffset(days=1)
        yesterday_1210am = yesterday + pd.Timedelta(minutes=10)
        with api_vcr.use_cassette(
            f"test_get_operating_reserves_{yesterday.strftime('%Y%m%d')}_{yesterday_1210am.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_operating_reserves(start=yesterday, end=yesterday_1210am)
        assert len(df) > 0
        assert df.columns.tolist() == self.OPERATING_RESERVES_COLUMNS

    def test_get_operating_reserves_latest(self):
        with api_vcr.use_cassette(
            "test_get_operating_reserves_latest.yaml",
        ):
            df = self.iso.get_operating_reserves(date="latest")
        assert len(df) > 0
        assert df.columns.tolist() == self.OPERATING_RESERVES_COLUMNS

    def test_get_operative_reserves_last_interval_of_day(self):
        two_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.DateOffset(days=2)
        two_days_ago_2355 = two_days_ago + pd.Timedelta(hours=23, minutes=55)

        with api_vcr.use_cassette(
            "test_get_operative_reserves_last_interval_of_day.yaml",
        ):
            df = self.iso.get_operating_reserves(
                start=two_days_ago_2355,
                end=two_days_ago_2355 + pd.Timedelta(minutes=5),
            )

        assert df["Interval Start"].min() == two_days_ago_2355
        assert df["Interval End"].max() == two_days_ago_2355 + pd.Timedelta(minutes=5)
        assert df.columns.tolist() == self.OPERATING_RESERVES_COLUMNS

    def test_get_operating_reserves_dst_end(self):
        dst_end = self.latest_dst_end()
        with api_vcr.use_cassette(
            f"test_get_operating_reserves_dst_end_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_operating_reserves(
                dst_end - pd.Timedelta(minutes=10),
                dst_end + pd.Timedelta(minutes=10),
            )

        self._check_intervals_across_dst_end(df, dst_end)

    DAY_AHEAD_MARGINAL_CLEARING_PRICES_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Market",
        "Reserve Zone",
        "Reg_Up",
        "Reg_Dn",
        "Ramp_Up",
        "Ramp_Dn",
        "Spin",
        "Supp",
        "Unc_Up",
    ]

    def test_get_day_ahead_operating_reserve_prices(self):
        yesterday = self.local_start_of_today() - pd.DateOffset(days=1)
        tomorrow = self.local_start_of_today() + pd.DateOffset(days=1)

        with api_vcr.use_cassette(
            f"test_get_day_ahead_operating_reserve_prices_{yesterday.strftime('%Y%m%d')}_{tomorrow.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_day_ahead_operating_reserve_prices(
                date=yesterday,
                end=tomorrow,
            )

        assert df["Interval Start"].min() == yesterday
        assert df["Interval End"].max() == tomorrow
        assert df.columns.tolist() == self.DAY_AHEAD_MARGINAL_CLEARING_PRICES_COLUMNS

    def test_get_day_ahead_operating_reserve_prices_today(self):
        with api_vcr.use_cassette(
            "test_get_day_ahead_operating_reserve_prices_today.yaml",
        ):
            df = self.iso.get_day_ahead_operating_reserve_prices(date="today")

        assert (
            df["Interval Start"].min()
            == pd.Timestamp.now(tz=self.iso.default_timezone).normalize()
        )
        assert df["Interval End"].max() == pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() + pd.DateOffset(days=1)
        assert df.columns.tolist() == self.DAY_AHEAD_MARGINAL_CLEARING_PRICES_COLUMNS

    """get_as_prices_real_time_5_min"""

    REAL_TIME_MCP_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Reserve Zone",
        "Reg Up Service",
        "Reg DN Service",
        "Reg Up Mile",
        "Reg DN Mile",
        "Ramp Up",
        "Ramp DN",
        "Spin",
        "Supp",
        "Unc Up",
    ]

    def _check_as_prices_real_time_5_min(self, df: pd.DataFrame):
        assert list(df.columns) == self.REAL_TIME_MCP_COLUMNS
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

        for col in self.REAL_TIME_MCP_COLUMNS[3:]:
            assert pd.api.types.is_numeric_dtype(df[col])

    def test_get_as_prices_real_time_5_min_latest(self):
        with api_vcr.use_cassette("test_get_as_prices_real_time_5_min_latest.yaml"):
            df = self.iso.get_as_prices_real_time_5_min(date="latest")

        self._check_as_prices_real_time_5_min(df)

    def test_get_as_prices_real_time_5_min_historical_date(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_1030 = three_days_ago + pd.DateOffset(hours=10, minutes=30)

        cassette_name = f"test_get_as_prices_real_time_5_min_historical_date_{three_days_ago_1030.strftime('%Y%m%d_%H%M')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_as_prices_real_time_5_min(date=three_days_ago_1030)

        self._check_as_prices_real_time_5_min(df)
        assert df["Interval Start"].min() == three_days_ago_1030
        assert df["Interval Start"].max() == three_days_ago_1030

    def test_get_as_prices_real_time_5_min_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0015 = three_days_ago + pd.DateOffset(minutes=15)

        cassette_name = f"test_get_as_prices_real_time_5_min_date_range_{three_days_ago.strftime('%Y%m%d_%H%M')}_to_{three_days_ago_0015.strftime('%Y%m%d_%H%M')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_as_prices_real_time_5_min(
                date=three_days_ago,
                end=three_days_ago_0015,
            )

        self._check_as_prices_real_time_5_min(df)
        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval Start"].max() == three_days_ago_0015 - pd.Timedelta(
            minutes=5,
        )

    def test_get_as_prices_real_time_5_min_with_daily_files(self):
        """Test that we can get AS prices data using daily files."""
        target_date = self.latest_daily_file_date("rtbm-mcp")

        cassette_name = f"test_get_as_prices_real_time_5_min_daily_files_{target_date.strftime('%Y%m%d')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_as_prices_real_time_5_min(
                date=target_date,
                use_daily_files=True,
            )

        self._check_as_prices_real_time_5_min(df)

        # Daily files should contain a full day of data
        assert df["Interval Start"].min() == target_date
        assert df["Interval End"].max() == target_date + pd.DateOffset(days=1)

        # Should have significantly more data than single intervals
        # (24 hours * 12 intervals/hour * 6 reserve zones = 1728 rows expected)
        assert len(df) > 1000

    @pytest.mark.parametrize("baa", ["reported", "blank", "absent"])
    def test_daily_mcp_matches_interval_prices(self, baa: str) -> None:
        # A daily file puts mileage on area rows and services on zone rows.
        daily = pd.read_csv(
            io.StringIO(
                "GMTIntervalEnd,Reserve Zone,RegUPService,RegDNService,RegUpMile,"
                "RegDNMile,RampUP,RampDN,Spin,Supp,UncUP,BAA\n"
                "12/18/2026 12:05,1,3.9,2.2,0,0,0,1,2,3,4,SPP\n"
                "12/18/2026 12:05,2,3.9,2.2,0,0,0,1,2,3,4,SPP\n"
                "12/18/2026 12:05,SPP,0,0,5.12,0,0,0,0,0,0,SPP\n"
                "12/18/2026 12:10,SPP,0,0,0,7,0,0,0,0,0,SPP\n"
                "12/18/2026 12:10,1,8,0,0,0,0,0,0,0,0,SPP\n"
                "12/18/2026 12:05,SWPW,0,0,0.1,5,0,0,0,0,0,SWPW\n"
                "12/18/2026 12:05,21,6,7,0,0,8,0,9,0,0,SWPW\n",
            ),
        )
        if baa != "reported":
            daily = daily.iloc[:5].copy()
            if baa == "blank":
                daily["BAA"] = np.nan
            else:
                daily = daily.drop(columns="BAA")

        with patch("gridstatus.spp.pd.read_csv", return_value=daily):
            prices = self.iso.get_as_prices_real_time_5_min(
                date="2026-12-18",
                use_daily_files=True,
            )

        self._check_as_prices_real_time_5_min(prices)
        east = [3.9, 2.2, 5.12, 0, 0, 1, 2, 3, 4]
        west = [6, 7, 0.1, 5, 8, 0, 9, 0, 0]
        later = [8, 0, 0, 7, 0, 0, 0, 0, 0]
        expected = [
            ["1", *east],
            ["2", *east],
            ["SPP", *east],
            ["1", *later],
            ["SPP", *later],
        ]
        if baa == "reported":
            expected.insert(2, ["21", *west])
            expected.insert(4, ["SWPW", *west])
        assert prices.iloc[:, 2:].values.tolist() == expected

    def test_daily_mcp_preserves_different_zonal_prices(self) -> None:
        daily = pd.read_csv(
            io.StringIO(
                "GMTIntervalEnd,Reserve Zone,RegUPService,RegDNService,RegUpMile,"
                "RegDNMile,RampUP,RampDN,Spin,Supp,UncUP,BAA\n"
                "12/18/2026 12:05,1,0,2,0,0,0,0,0,0,0,SPP\n"
                "12/18/2026 12:05,2,4,2,0,0,0,0,0,0,0,SPP\n"
                "12/18/2026 12:05,SPP,0,0,1,3,0,0,0,0,0,SPP\n",
            ),
        )
        with patch("gridstatus.spp.pd.read_csv", return_value=daily):
            prices = self.iso.get_as_prices_real_time_5_min(
                date="2026-12-18",
                use_daily_files=True,
            ).set_index("Reserve Zone")

        assert prices.loc["1", "Reg Up Service"] == 0
        assert prices.loc["2", "Reg Up Service"] == 4
        assert pd.isna(prices.loc["SPP", "Reg Up Service"])
        assert prices.loc["SPP", "Reg DN Service"] == 2

    @pytest.mark.integration
    def test_get_as_prices_real_time_5_min_daily_files_latest_not_supported(self):
        """Test that latest is not supported with daily files."""
        with pytest.raises(ValueError, match="Latest not supported with daily files"):
            self.iso.get_as_prices_real_time_5_min(date="latest", use_daily_files=True)

    WEIS_LMP_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Market",
        "Location",
        "Location Type",
        "PNode",
        "LMP",
        "Energy",
        "Congestion",
        "Loss",
    ]

    # SPP has published no WEIS prices after March 31, 2026
    def test_get_lmp_real_time_weis_cross_day(self):
        start = pd.Timestamp("2026-03-30 23:50", tz=self.iso.default_timezone)
        end = pd.Timestamp("2026-03-31 00:10", tz=self.iso.default_timezone)

        with api_vcr.use_cassette("test_get_lmp_real_time_weis_cross_day.yaml"):
            df = self.iso.get_lmp_real_time_weis(start=start, end=end)

        assert df["Interval Start"].drop_duplicates().tolist() == list(
            pd.date_range(start, end, freq="5min", inclusive="left"),
        )
        assert df["Interval End"].max() == end
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_dst_end(self):
        # The hour from 1:00 happens twice, first in daylight saving time
        start = pd.Timestamp("2025-11-02 00:55:00-05:00")
        end = pd.Timestamp("2025-11-02 01:10:00-06:00")

        with api_vcr.use_cassette("test_get_lmp_real_time_weis_dst_end.yaml"):
            df = self.iso.get_lmp_real_time_weis(start, end)

        assert df["Interval End"].drop_duplicates().tolist() == [
            pd.Timestamp("2025-11-02 01:00:00-05:00"),
            pd.Timestamp("2025-11-02 01:05:00-05:00"),
            pd.Timestamp("2025-11-02 01:10:00-06:00"),
        ]
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_single_interval(self):
        date = pd.Timestamp("2026-03-30 12:02", tz=self.iso.default_timezone)
        with api_vcr.use_cassette("test_get_lmp_real_time_weis_single_interval.yaml"):
            df = self.iso.get_lmp_real_time_weis(date=date)

        # assert one interval that straddles date input
        assert df["Interval Start"].min() < date
        assert df["Interval End"].max() > date
        assert df["Interval Start"].nunique() == 1
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    """get_load"""

    # get_load has no "Time" column, which the base class tests require
    def _check_load(self, df):
        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        self._check_time_columns(df, skip_column_named_time=True)
        assert pd.api.types.is_numeric_dtype(df["Load"])
        assert (df["Load"] > 0).all()

    def test_get_load_today(self):
        with (
            self.travel_to_yesterday(hours=0, minutes=17),
            api_vcr.use_cassette("test_get_load_today.yaml"),
        ):
            df = self.iso.get_load("today")
            now = self.now()

        self._check_load(df)
        assert df["Interval Start"].is_unique
        # The file published at midnight also has the last intervals of the day before
        assert df["Interval Start"].min() >= now.normalize() - pd.Timedelta(minutes=30)
        assert df["Interval Start"].min() <= now.normalize()
        assert df["Interval End"].max() >= now - pd.Timedelta(minutes=10)

    @pytest.mark.integration
    def test_get_load_historical(self):
        test_date = (
            pd.Timestamp.now(tz=self.iso.default_timezone) - pd.Timedelta(days=14)
        ).date()
        df = self.iso.get_load(test_date)
        assert isinstance(df, pd.DataFrame)
        assert len(df) > 0
        assert "Interval Start" in df.columns
        assert "Interval End" in df.columns
        assert "Load" in df.columns

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_historical_with_date_range(self):
        pass

    def test_get_load_pre_baa_historical(self):
        date = pd.Timestamp("2026-03-30 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(minutes=5)],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=10),
                ],
                "Actual": [20000.0, 20100.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load(date=date, verbose=False)

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        assert len(df) == 2
        assert df["Load"].tolist() == [20000.0, 20100.0]

    def test_get_load_post_baa_historical(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [
                    date,
                    date,
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=5),
                ],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=10),
                    date + pd.Timedelta(minutes=10),
                ],
                "Actual": [15000.0, 5000.0, 15100.0, 5100.0],
                "BAA": ["SPP", "SWPW", "SPP", "SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load(date=date, verbose=False)

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        assert len(df) == 2
        assert df["Load"].tolist() == [20000.0, 20200.0]

    def test_get_load_pre_baa_historical_no_baa_column(self):
        date = pd.Timestamp("2026-03-28 08:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date],
                "Interval End": [date + pd.Timedelta(minutes=5)],
                "Actual": [18000.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load(date=date, verbose=False)

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        assert len(df) == 1
        assert df["Load"].iloc[0] == 18000.0

    def test_get_load_pre_baa_historical_null_baa_values(self):
        date = pd.Timestamp("2026-03-29 10:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(minutes=5)],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=10),
                ],
                "Actual": [19000.0, 19100.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load(date=date, verbose=False)

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        assert len(df) == 2

    def test_get_load_null_baa_mixed_load_values(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=5),
                ],
                "Actual": [15000.0, 3500.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load(date=date, verbose=False)

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Load"]
        assert len(df) == 1
        assert df["Load"].iloc[0] == 18500.0

    """get_load_forecast"""

    LOAD_FORECAST_COLS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Load Forecast",
    ]

    # TODO: Refactor Base Tests such that we don't have to skip them everywhere
    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_forecast_historical_with_date_range(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_forecast_historical(self):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_forecast_today(self):
        pass

    def test_get_load_forecast_post_baa(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        publish_time = date
        source_df = pd.DataFrame(
            {
                "Interval Start": [
                    date,
                    date,
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=1),
                ],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=2),
                    date + pd.Timedelta(hours=2),
                ],
                "Publish Time": [publish_time] * 4,
                "MTLF": [15000.0, 4000.0, 15100.0, 4100.0],
                "BAA": ["SPP", "SWPW", "SPP", "SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_COLS
        assert len(df) == 2
        assert df["Load Forecast"].tolist() == [19000.0, 19200.0]

    def test_get_load_forecast_pre_baa_no_column(self):
        date = pd.Timestamp("2026-03-28 08:00:00-0500")
        publish_time = date
        source_df = pd.DataFrame(
            {
                "Interval Start": [date],
                "Interval End": [date + pd.Timedelta(hours=1)],
                "Publish Time": [publish_time],
                "MTLF": [20000.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_COLS
        assert len(df) == 1
        assert df["Load Forecast"].iloc[0] == 20000.0

    def test_get_load_forecast_null_baa_mixed_values(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        publish_time = date
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=1),
                ],
                "Publish Time": [publish_time] * 2,
                "MTLF": [14000.0, 3500.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_COLS
        assert len(df) == 1
        assert df["Load Forecast"].iloc[0] == 17500.0

    """get_load_forecast_by_baa"""

    LOAD_FORECAST_BY_BAA_COLS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "BAA",
        "Load Forecast",
    ]

    def test_get_load_forecast_by_baa_post_baa(self):
        now = self.local_now().floor("h")
        publish_time = now
        source_df = pd.DataFrame(
            {
                "Interval Start": [now, now],
                "Interval End": [
                    now + pd.Timedelta(hours=1),
                    now + pd.Timedelta(hours=1),
                ],
                "Publish Time": [publish_time] * 2,
                "MTLF": [15000.0, 4000.0],
                "BAA": ["SPP", "SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast_by_baa(date=now, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2

    def test_get_load_forecast_by_baa_pre_baa_no_column(self):
        date = pd.Timestamp("2026-03-28 12:00:00-0500")
        publish_time = date
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(hours=1)],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=2),
                ],
                "Publish Time": [publish_time] * 2,
                "MTLF": [20000.0, 20100.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast_by_baa(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP"}
        assert len(df) == 2

    def test_get_load_forecast_by_baa_null_baa_mixed_values(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        publish_time = date
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=1),
                ],
                "Publish Time": [publish_time] * 2,
                "MTLF": [14000.0, 3500.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_forecast_by_baa(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_FORECAST_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2
        spp_row = df[df["BAA"] == "SPP"]
        swpw_row = df[df["BAA"] == "SWPW"]
        assert spp_row["Load Forecast"].iloc[0] == 14000.0
        assert swpw_row["Load Forecast"].iloc[0] == 3500.0

    def test_get_load_forecast_by_baa_empty_data(self):
        date = pd.Timestamp("2026-03-25 10:00:00-0500")

        with patch.object(
            self.iso,
            "_get_mid_term_forecast_data",
            return_value=None,
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_load_forecast_by_baa(date=date, verbose=False)

    """get_load_forecast_short_term"""

    def test_get_load_forecast_short_term_today(self):
        with (
            self.travel_to_yesterday(hours=0, minutes=17),
            api_vcr.use_cassette("test_get_load_forecast_short_term_today.yaml"),
        ):
            df = self.iso.get_load_forecast_short_term(date="today")
            now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        # Account for small delay in publishing
        assert df["Publish Time"].max() >= (now).floor("5min") - pd.DateOffset(
            minutes=10,
        )

        assert df["Interval Start"].min() <= now
        assert df["Interval Start"].max() >= now.floor("h")

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.DateOffset(days=3)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(date=three_days_ago)

        assert (df["Publish Time"] == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago - pd.Timedelta(minutes=5)

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_hour_24_handling(self):
        # This test checks we can successfully retrieve the 24th hour of the day
        # which has a 00 ((23 + 1) % 24 = 0) for the hour in the file name.
        two_days_ago = self.local_start_of_today() - pd.DateOffset(days=2)
        two_days_ago_2350 = two_days_ago.replace(hour=23, minute=50)

        one_day_ago_0005 = two_days_ago_2350 + pd.Timedelta(minutes=15)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_hour_24_handling_{two_days_ago_2350.strftime('%Y%m%d')}_{one_day_ago_0005.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(
                date=two_days_ago_2350,
                end=one_day_ago_0005,
            )

        assert df["Publish Time"].min() == two_days_ago_2350
        assert df["Publish Time"].max() == one_day_ago_0005 - pd.Timedelta(minutes=5)

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.DateOffset(days=3)
        three_days_ago_0010 = three_days_ago + pd.Timedelta(minutes=10)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0010.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(
                three_days_ago,
                three_days_ago_0010,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0010 - pd.Timedelta(minutes=5)

        self._check_load_forecast(df, "SHORT_TERM")

    @pytest.mark.parametrize(
        "base_url,file_prefix,folder",
        [
            (
                BASE_LOAD_FORECAST_SHORT_TERM_URL,
                "OP-STLF",
                "stlf-vs-actual/2026/11/01/02",
            ),
            (
                BASE_SOLAR_AND_WIND_SHORT_TERM_URL,
                "OP-STRF",
                "shortterm-resource-forecast/2026/11/01/02",
            ),
        ],
        ids=["load", "solar_and_wind"],
    )
    def test_short_term_forecast_files_dst_end_2026(
        self,
        base_url,
        file_prefix,
        folder,
    ):
        # Every 5 minutes of both 1am hours, 01:00 CDT through 01:55 CST
        request_times = pd.date_range(
            "2026-11-01 06:00",
            "2026-11-01 07:55",
            freq="5min",
            tz="UTC",
        ).tz_convert(self.iso.default_timezone)

        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-11-02", tz=self.iso.default_timezone),
            ),
            patch(
                "gridstatus.spp.pd.read_csv",
                return_value=pd.DataFrame(),
            ) as read_csv,
        ):
            publish_times = [
                self.iso._get_short_term_forecast_data(
                    request_time,
                    base_url=base_url,
                    file_prefix=file_prefix,
                )[1]
                for request_time in request_times
            ]

        read_paths = [
            listed_file_path(call.args[0]) for call in read_csv.call_args_list
        ]
        listed_paths = {
            f"{folder}/{name}" for name in FALL_BACK_FORECAST_FILE_LISTINGS[folder]
        }
        assert set(read_paths) == listed_paths
        assert len(read_paths) == 24
        assert publish_times == list(request_times)

    @pytest.mark.parametrize(
        "base_url,file_prefix,folder",
        [
            (BASE_LOAD_FORECAST_MID_TERM_URL, "OP-MTLF", "mtlf-vs-actual/2026/11/01"),
            (
                BASE_SOLAR_AND_WIND_MID_TERM_URL,
                "OP-MTRF",
                "midterm-resource-forecast/2026/11/01",
            ),
            (
                BASE_RESERVE_ZONE_FORECAST_URL,
                "RF_RESERVE_ZONE",
                "resource-forecast-by-reserve-zone/2026/11/01",
            ),
        ],
        ids=["load", "solar_and_wind", "reserve_zone"],
    )
    def test_mid_term_forecast_files_dst_end_2026(self, base_url, file_prefix, folder):
        # 00:00 CDT, 01:00 CDT, 01:00 CST, 02:00 CST, and 03:00 CST
        request_times = pd.date_range(
            "2026-11-01 05:00",
            "2026-11-01 09:00",
            freq="h",
            tz="UTC",
        ).tz_convert(self.iso.default_timezone)

        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-11-02", tz=self.iso.default_timezone),
            ),
            patch(
                "gridstatus.spp.pd.read_csv",
                return_value=pd.DataFrame(),
            ) as read_csv,
        ):
            publish_times = [
                self.iso._get_mid_term_forecast_data(
                    request_time,
                    base_url=base_url,
                    file_prefix=file_prefix,
                )[1]
                for request_time in request_times
            ]

        read_paths = [
            listed_file_path(call.args[0]) for call in read_csv.call_args_list
        ]
        # The 0200 file is the one published in the second 1am hour
        assert [path.rsplit("-", 1)[1] for path in read_paths] == [
            "202611010000.csv",
            "202611010100.csv",
            "202611010200.csv",
            "202611010200d.csv",
            "202611010300.csv",
        ]
        assert set(read_paths) == {
            f"{folder}/{name}" for name in FALL_BACK_FORECAST_FILE_LISTINGS[folder]
        }
        assert publish_times == list(request_times)

    @pytest.mark.parametrize(
        "request_time,path",
        [
            # SPP files a forecast in the folder of the next clock hour. The hour
            # after 1am is 3am when DST starts, as listed on 2026-03-08.
            (
                "2026-03-08 00:55",
                "stlf-vs-actual/2026/03/08/01/OP-STLF-202603080055.csv",
            ),
            (
                "2026-03-08 01:00",
                "stlf-vs-actual/2026/03/08/03/OP-STLF-202603080100.csv",
            ),
            (
                "2026-03-08 01:55",
                "stlf-vs-actual/2026/03/08/03/OP-STLF-202603080155.csv",
            ),
            (
                "2026-03-08 03:00",
                "stlf-vs-actual/2026/03/08/04/OP-STLF-202603080300.csv",
            ),
            (
                "2026-03-08 23:30",
                "stlf-vs-actual/2026/03/08/00/OP-STLF-202603082330.csv",
            ),
        ],
    )
    def test_short_term_forecast_folder_when_dst_starts(self, request_time, path):
        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-03-10", tz=self.iso.default_timezone),
            ),
            patch(
                "gridstatus.spp.pd.read_csv",
                return_value=pd.DataFrame(),
            ) as read_csv,
        ):
            self.iso._get_short_term_forecast_data(
                pd.Timestamp(request_time, tz=self.iso.default_timezone),
                base_url=BASE_LOAD_FORECAST_SHORT_TERM_URL,
                file_prefix="OP-STLF",
            )

        assert listed_file_path(read_csv.call_args.args[0]) == path

    def test_get_load_forecast_short_term_dst_end_2026_range(self):
        start = pd.Timestamp("2026-11-01 06:00", tz="UTC")
        end = pd.Timestamp("2026-11-01 08:00", tz="UTC")
        source_df = pd.DataFrame(
            {
                "Interval": ["11/01/2026 01:00:00"],
                "GMTInterval": ["11/01/2026 06:00:00"],
                "STLF": [27426],
                "Actual": [27362],
                "BAA": ["SPP"],
            },
        )

        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-11-02", tz=self.iso.default_timezone),
            ),
            patch(
                "gridstatus.spp.pd.read_csv",
                side_effect=lambda url: source_df.copy(),
            ) as read_csv,
        ):
            df = self.iso.get_load_forecast_short_term(date=start, end=end)

        read_names = {
            listed_file_path(call.args[0]).rsplit("/", 1)[1]
            for call in read_csv.call_args_list
        }
        assert read_names == set(
            FALL_BACK_FORECAST_FILE_LISTINGS["stlf-vs-actual/2026/11/01/02"],
        )
        assert df["Publish Time"].nunique() == 24
        assert df["Publish Time"].dt.tz_convert("UTC").min() == start
        assert df["Publish Time"].dt.tz_convert("UTC").max() == end - pd.Timedelta(
            minutes=5,
        )

    def test_get_load_forecast_short_term_dst_ending(self):
        dst_end = self.latest_dst_end()
        start = dst_end - pd.Timedelta(minutes=10)
        end = dst_end + pd.Timedelta(minutes=10)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_dst_ending_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(date=start, end=end)

        assert df["Publish Time"].drop_duplicates().sort_values().tolist() == list(
            pd.date_range(start, end, freq="5min", inclusive="left"),
        )

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_keep_null_forecast_values(self):
        start = self.local_start_of_today() - pd.DateOffset(days=3)
        end = start + pd.Timedelta(minutes=10)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_keep_null_forecast_values_{start.strftime('%Y%m%d')}.yaml",
        ):
            df_dropped = self.iso.get_load_forecast_short_term(
                date=start,
                end=end,
                drop_null_forecast_rows=True,
            )

            df_kept = self.iso.get_load_forecast_short_term(
                date=start,
                end=end,
                drop_null_forecast_rows=False,
            )

        assert len(df_kept) >= len(df_dropped)
        self._check_load_forecast(df_kept, "SHORT_TERM")

    """get_load_forecast_mid_term"""

    def test_get_load_forecast_mid_term_today(self):
        with (
            self.travel_to_yesterday(hours=1, minutes=17),
            api_vcr.use_cassette("test_get_load_forecast_mid_term_today.yaml"),
        ):
            df = self.iso.get_load_forecast_mid_term(date="today")
            now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        assert df["Publish Time"].max() >= (now.floor("h") - pd.DateOffset(hours=1))

        assert df["Interval Start"].min() <= now

        time_in_future = pd.Timedelta(days=5)

        assert df["Interval Start"].max() >= now + time_in_future

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.DateOffset(days=3)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(date=three_days_ago)

        assert (df["Publish Time"].unique() == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago + pd.DateOffset(days=6)

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.DateOffset(days=3)
        three_days_ago_0145 = three_days_ago + pd.Timedelta(hours=1, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0145.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(
                three_days_ago,
                three_days_ago_0145,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0145 - pd.Timedelta(
            minutes=45,
        )

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_dst_ending(self):
        dst_end = self.latest_dst_end()
        start = dst_end - pd.Timedelta(hours=1)
        end = dst_end + pd.Timedelta(hours=2)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_dst_ending_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(date=start, end=end)

        assert df["Publish Time"].drop_duplicates().sort_values().tolist() == list(
            pd.date_range(start, end, freq="h", inclusive="left"),
        )

        self._check_load_forecast(df, "MID_TERM")

    """get_solar_and_wind_forecast_short_term"""

    def test_get_solar_and_wind_forecast_short_term_today(self):
        with (
            self.travel_to_yesterday(hours=0, minutes=17),
            api_vcr.use_cassette(
                "test_get_solar_and_wind_forecast_short_term_today.yaml",
            ),
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(date="today")
            now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        # Account for small delay in publishing
        assert df["Publish Time"].max() >= (now).floor("5min") - pd.DateOffset(
            minutes=5,
        )

        assert df["Interval Start"].min() <= now

        time_in_future = pd.Timedelta(hours=3)

        assert df["Interval Start"].max() >= now + time_in_future

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.DateOffset(days=3)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(date=three_days_ago)

        assert (df["Publish Time"] == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago + pd.Timedelta(hours=3)

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_hour_24_handling(self):
        # This test checks we can successfully retrieve the 24th hour of the day
        # which has a 00 ((23 + 1) % 24 = 0) for the hour in the file name.
        two_days_ago = self.local_start_of_today() - pd.DateOffset(days=2)
        two_days_ago_2350 = two_days_ago.replace(hour=23, minute=50)

        one_day_ago_0005 = two_days_ago_2350 + pd.Timedelta(minutes=15)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_hour_24_handling_{two_days_ago_2350.strftime('%Y%m%d')}_{one_day_ago_0005.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(
                date=two_days_ago_2350,
                end=one_day_ago_0005,
            )

        assert df["Publish Time"].min() == two_days_ago_2350
        assert df["Publish Time"].max() == one_day_ago_0005 - pd.Timedelta(minutes=5)

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.DateOffset(days=3)
        three_days_ago_0010 = three_days_ago + pd.Timedelta(minutes=10)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0010.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(
                three_days_ago,
                three_days_ago_0010,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0010 - pd.Timedelta(minutes=5)

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_dst_ending(self):
        dst_end = self.latest_dst_end()
        start = dst_end - pd.Timedelta(minutes=10)
        end = dst_end + pd.Timedelta(minutes=10)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_dst_ending_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(date=start, end=end)

        assert df["Publish Time"].drop_duplicates().sort_values().tolist() == list(
            pd.date_range(start, end, freq="5min", inclusive="left"),
        )

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    """get_solar_and_wind_forecast_mid_term"""

    def test_get_solar_and_wind_forecast_mid_term_today(self):
        with (
            self.travel_to_yesterday(hours=1, minutes=17),
            api_vcr.use_cassette(
                "test_get_solar_and_wind_forecast_mid_term_today.yaml",
            ),
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(date="today")
            now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        assert df["Publish Time"].max() >= (now.floor("h") - pd.DateOffset(hours=1))

        assert df["Interval Start"].min() <= now

        time_in_future = pd.Timedelta(days=5)

        assert df["Interval Start"].max() >= now + time_in_future

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_by_reserve_zone_historical(self):
        publish_time = self.iso.now().normalize() - pd.DateOffset(days=3)
        publish_time = publish_time.replace(hour=10, minute=0, second=0, microsecond=0)

        with api_vcr.use_cassette(
            "test_get_solar_and_wind_forecast_by_reserve_zone_historical_"
            f"{publish_time.strftime('%Y%m%d%H')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_by_reserve_zone(
                date=publish_time,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "BAA",
            "Reserve Zone",
            "Wind Forecast",
            "Wind Actual",
            "Solar Forecast",
            "Solar Actual",
        ]
        assert (df["Publish Time"].unique() == publish_time).all()
        assert df["Reserve Zone"].nunique() > 1
        assert df["Interval Start"].max() >= publish_time + pd.DateOffset(days=5)

    def test_get_solar_and_wind_forecast_mid_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.DateOffset(days=3)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(date=three_days_ago)

        assert (df["Publish Time"].unique() == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago + pd.DateOffset(days=6)

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_mid_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.DateOffset(days=3)
        three_days_ago_0145 = three_days_ago + pd.Timedelta(hours=1, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0145.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(
                three_days_ago,
                three_days_ago_0145,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0145 - pd.Timedelta(
            minutes=45,
        )

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_mid_term_dst_ending(self):
        dst_end = self.latest_dst_end()
        start = dst_end - pd.Timedelta(hours=1)
        end = dst_end + pd.Timedelta(hours=2)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_dst_ending_{dst_end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(date=start, end=end)

        assert df["Publish Time"].drop_duplicates().sort_values().tolist() == list(
            pd.date_range(start, end, freq="h", inclusive="left"),
        )

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    """get_load_by_baa"""

    LOAD_BY_BAA_COLS = ["Interval Start", "Interval End", "BAA", "Load"]

    def test_get_load_by_baa_post_baa(self):
        now = self.local_now().floor("5min")
        source_df = pd.DataFrame(
            {
                "Interval Start": [now, now, now],
                "Interval End": [
                    now + pd.Timedelta(minutes=5),
                    now + pd.Timedelta(minutes=5),
                    now + pd.Timedelta(minutes=5),
                ],
                "Actual": [1000.0, 1005.0, 1001.0],
                "BAA": ["SWPW", "SPP", "SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa(date=now, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2

    def test_get_load_by_baa_pre_baa_no_column(self):
        date = pd.Timestamp("2026-03-28 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(minutes=5)],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=10),
                ],
                "Actual": [20000.0, 20100.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP"}
        assert len(df) == 2

    def test_get_load_by_baa_pre_baa_null_values(self):
        date = pd.Timestamp("2026-03-29 10:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(minutes=5)],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=10),
                ],
                "Actual": [19000.0, 19100.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP"}
        assert len(df) == 2

    def test_get_load_by_baa_null_baa_mixed_load_values(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date],
                "Interval End": [
                    date + pd.Timedelta(minutes=5),
                    date + pd.Timedelta(minutes=5),
                ],
                "Actual": [15000.0, 3500.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2
        spp_row = df[df["BAA"] == "SPP"]
        swpw_row = df[df["BAA"] == "SWPW"]
        assert spp_row["Load"].iloc[0] == 15000.0
        assert swpw_row["Load"].iloc[0] == 3500.0

    def test_get_load_by_baa_missing_actual_load_column(self):
        now = self.local_now().floor("5min")
        source_df = pd.DataFrame(
            {
                "Interval Start": [now],
                "Interval End": [now + pd.Timedelta(minutes=5)],
                "Actual Wind MW": [100.0],
                "BAA": ["SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_short_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            with pytest.raises(KeyError):
                self.iso.get_load_by_baa(date=now, verbose=False)

    """get_load_by_baa_hourly"""

    def test_get_load_by_baa_hourly_post_baa(self):
        now = self.local_now().floor("h")
        source_df = pd.DataFrame(
            {
                "Interval Start": [now, now],
                "Interval End": [
                    now + pd.Timedelta(hours=1),
                    now + pd.Timedelta(hours=1),
                ],
                "Averaged Actual": [15000.0, 5000.0],
                "BAA": ["SPP", "SWPW"],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=now, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2

    def test_get_load_by_baa_hourly_pre_baa_no_column(self):
        date = pd.Timestamp("2026-03-28 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(hours=1)],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=2),
                ],
                "Averaged Actual": [20000.0, 20100.0],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP"}
        assert len(df) == 2

    def test_get_load_by_baa_hourly_pre_baa_null_values(self):
        date = pd.Timestamp("2026-03-29 10:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date + pd.Timedelta(hours=1)],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=2),
                ],
                "Averaged Actual": [19000.0, 19100.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP"}
        assert len(df) == 2

    def test_get_load_by_baa_hourly_null_baa_mixed_load_values(self):
        date = pd.Timestamp("2026-04-02 12:00:00-0500")
        source_df = pd.DataFrame(
            {
                "Interval Start": [date, date],
                "Interval End": [
                    date + pd.Timedelta(hours=1),
                    date + pd.Timedelta(hours=1),
                ],
                "Averaged Actual": [14000.0, 4000.0],
                "BAA": [None, None],
            },
        )

        with (
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ),
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert set(df["BAA"].unique()) == {"SPP", "SWPW"}
        assert len(df) == 2
        spp_row = df[df["BAA"] == "SPP"]
        swpw_row = df[df["BAA"] == "SWPW"]
        assert spp_row["Load"].iloc[0] == 14000.0
        assert swpw_row["Load"].iloc[0] == 4000.0

    def test_get_load_by_baa_hourly_no_data(self):
        date = pd.Timestamp("2026-03-25 10:00:00-0500")

        with patch.object(
            self.iso,
            "_get_mid_term_forecast_data",
            return_value=None,
        ):
            df = self.iso.get_load_by_baa_hourly(date=date, verbose=False)

        assert df.columns.tolist() == self.LOAD_BY_BAA_COLS
        assert len(df) == 0

    def _hourly_baa_source_df(self, interval_starts: list[pd.Timestamp]):
        return pd.DataFrame(
            {
                "Interval Start": interval_starts,
                "Interval End": [ts + pd.Timedelta(hours=1) for ts in interval_starts],
                "Averaged Actual": [1000.0 + i for i in range(len(interval_starts))],
                "BAA": ["SPP"] * len(interval_starts),
            },
        )

    def test_get_load_by_baa_hourly_past_date_keeps_2300_hour(self):
        day = pd.Timestamp("2026-10-10", tz="US/Central")
        source_df = self._hourly_baa_source_df(
            [day + pd.Timedelta(hours=h) for h in (22, 23, 24)],
        )

        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-10-12 09:00", tz="US/Central"),
            ),
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ) as mock_fetch,
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=day, verbose=False)

        assert mock_fetch.call_args.kwargs["date"] == pd.Timestamp(
            "2026-10-11 00:00",
            tz="US/Central",
        )
        assert df["Interval Start"].tolist() == [
            day + pd.Timedelta(hours=22),
            day + pd.Timedelta(hours=23),
        ]

    def test_get_load_by_baa_hourly_yesterday_before_midnight_file_is_due(self):
        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-10-11 00:05", tz="US/Central"),
            ),
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=None,
            ) as mock_fetch,
        ):
            self.iso.get_load_by_baa_hourly(
                date=pd.Timestamp("2026-10-10", tz="US/Central"),
                verbose=False,
            )

        assert mock_fetch.call_args.kwargs["date"] == pd.Timestamp(
            "2026-10-10 23:55",
            tz="US/Central",
        )

    def test_get_load_by_baa_hourly_dst_fall_back_day_keeps_all_25_hours(self):
        day = pd.Timestamp("2026-11-01", tz="US/Central")
        interval_starts = list(
            pd.date_range(day, periods=26, freq="h"),
        )
        source_df = self._hourly_baa_source_df(interval_starts)

        with (
            patch.object(
                self.iso,
                "now",
                return_value=pd.Timestamp("2026-11-03 09:00", tz="US/Central"),
            ),
            patch.object(
                self.iso,
                "_get_mid_term_forecast_data",
                return_value=(pd.DataFrame(), "mock-publish-time"),
            ) as mock_fetch,
            patch.object(
                self.iso,
                "_post_process_load_forecast",
                return_value=source_df,
            ),
        ):
            df = self.iso.get_load_by_baa_hourly(date=day, verbose=False)

        assert mock_fetch.call_args.kwargs["date"] == pd.Timestamp(
            "2026-11-02 00:00",
            tz="US/Central",
        )
        assert len(df) == 25
        assert df["Interval Start"].iloc[-1] == pd.Timestamp(
            "2026-11-01 23:00",
            tz="US/Central",
        )

    """get_status"""

    @pytest.mark.integration
    def test_get_status_latest(self):
        with pytest.raises(NotImplementedError):
            super().test_get_status_latest()

    """get_storage"""

    @pytest.mark.integration
    def test_get_storage_historical(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_historical()

    @pytest.mark.integration
    def test_get_storage_today(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_today()

    """ get_ver_curtailments """

    _ver_curtailment_cols = [
        "Interval Start",
        "Interval End",
        "Wind Redispatch Curtailments",
        "Wind Manual Curtailments",
        "Wind Curtailed For Energy",
        "Solar Redispatch Curtailments",
        "Solar Manual Curtailments",
        "Solar Curtailed For Energy",
    ]

    def _check_ver_curtailments(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self._ver_curtailment_cols
        assert "BAA" not in df.columns

    def _check_ver_curtailments_by_baa(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self._ver_curtailment_cols + ["BAA"]

    def test_get_ver_curtailments_historical(self):
        start = self.local_start_of_today() - pd.DateOffset(days=4)
        end = start + pd.DateOffset(days=2)
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_historical_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_ver_curtailments(start=start, end=end)

        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end
        self._check_ver_curtailments(df)

    def test_get_ver_curtailments_annual(self):
        year = 2020
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_annual_{year}.yaml",
        ):
            df = self.iso.get_ver_curtailments_annual(year=year)

        assert df["Interval Start"].min().date() == pd.Timestamp(f"{year}-01-01").date()
        assert df["Interval Start"].max().date() == pd.Timestamp(f"{year}-12-31").date()

        self._check_ver_curtailments(df)

    def test_get_ver_curtailments_annual_counts_each_interval_once(self):
        """SPP's zips have daily files and monthly files with the same rows."""
        file = (
            "GMTIntervalEnding,WindRedispatchCurtailments,WindManualCurtailments\n"
            "06/10/2024 17:50:00,60.8,28.39\n"
            "06/10/2024 17:55:00,50.0,20.0\n"
        )
        content = io.BytesIO()
        with zipfile.ZipFile(content, "w") as archive:
            archive.writestr("2024/06/VER-Curtailments-20240610.csv", file)
            archive.writestr("2024/06/VER-Curtailments-MONTHLY-202406.csv", file)

        with patch(
            "gridstatus.utils.get_zip_folder",
            side_effect=lambda *args, **kwargs: zipfile.ZipFile(content),
        ):
            total = self.iso.get_ver_curtailments_annual(2024)
            by_baa = self.iso.get_ver_curtailments_by_baa_annual(2024)

        assert total["Wind Redispatch Curtailments"].tolist() == [60.8, 50.0]
        assert by_baa["Wind Redispatch Curtailments"].tolist() == [60.8, 50.0]

    def test_get_ver_curtailments_keeps_missing_values(self):
        # Files from before SPP published solar curtailments have no solar columns
        file = pd.DataFrame(
            {
                "GMTIntervalEnding": ["01/02/2020 06:05:00"],
                "WindRedispatchCurtailments": [10.0],
                "WindManualCurtailments": [0.0],
            },
        )
        with patch("gridstatus.spp.pd.read_csv", return_value=file):
            df = self.iso.get_ver_curtailments("2020-01-02")

        assert df["Wind Redispatch Curtailments"].tolist() == [10.0]
        assert df["Wind Manual Curtailments"].tolist() == [0.0]
        assert df["Solar Redispatch Curtailments"].isna().all()

    """ get_ver_curtailments_by_baa """

    def test_get_ver_curtailments_by_baa_historical(self):
        start = self.local_start_of_today() - pd.DateOffset(days=4)
        end = start + pd.DateOffset(days=2)
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_by_baa_historical_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_ver_curtailments_by_baa(start=start, end=end)

        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end
        self._check_ver_curtailments_by_baa(df)

    def test_get_ver_curtailments_by_baa_annual(self):
        year = 2020
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_by_baa_annual_{year}.yaml",
        ):
            df = self.iso.get_ver_curtailments_by_baa_annual(year=year)

        assert df["Interval Start"].min().date() == pd.Timestamp(f"{year}-01-01").date()
        assert df["Interval Start"].max().date() == pd.Timestamp(f"{year}-12-31").date()

        self._check_ver_curtailments_by_baa(df)

    # get_capacity_of_generation_on_outage

    def _check_capacity_of_generation_on_outage(self, df, has_baa):
        columns = [
            "Publish Time",
            "Interval Start",
            "Interval End",
            "Total Outaged MW",
            "Coal MW",
            "Diesel Fuel Oil MW",
            "Hydro MW",
            "Natural Gas MW",
            "Nuclear MW",
            "Solar MW",
            "Waste Disposal MW",
            "Wind MW",
            "Waste Heat MW",
            "Other MW",
        ]

        # SPP added this column in late March 2026, before its western BAA joined
        if has_baa:
            columns.insert(columns.index("Total Outaged MW"), "BAA")

        assert df.columns.tolist() == columns

    def test_get_capacity_of_generation_on_outage(self):
        start = self.local_start_of_today() - pd.DateOffset(days=4)
        end = start + pd.DateOffset(days=2)
        with api_vcr.use_cassette(
            f"test_get_capacity_of_generation_on_outage_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_capacity_of_generation_on_outage(start=start, end=end)

        self._check_capacity_of_generation_on_outage(df, has_baa=True)

        assert df["Publish Time"].drop_duplicates().tolist() == [
            start,
            start + pd.DateOffset(days=1),
        ]
        # Each day has a week of hours for both BAAs and their total
        assert set(df["BAA"]) == {"SPP", "SWPW", "Total"}
        assert (df.groupby(["Publish Time", "BAA"]).size() == 168).all()

    def test_get_capacity_of_generation_on_outage_annual(self):
        year = 2020
        with api_vcr.use_cassette(
            f"test_get_capacity_of_generation_on_outage_annual_{year}.yaml",
        ):
            df = self.iso.get_capacity_of_generation_on_outage_annual(year=year)

        assert df["Interval Start"].min().date() == pd.Timestamp(f"{year}-01-01").date()

        # 2020 was a leap year
        assert df["Publish Time"].nunique() == 366

        self._check_capacity_of_generation_on_outage(df, has_baa=False)

    def _check_solar_and_wind(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Actual Wind MW",
            "Actual Solar MW",
        ]

        assert (df["Actual Wind MW"] >= 0).all()
        assert (df["Actual Solar MW"] >= 0).all()

    def _check_load_forecast(self, df, forecast_type):
        forecast_col = "STLF" if forecast_type == "SHORT_TERM" else "MTLF"
        actual_col = "Actual" if forecast_type == "SHORT_TERM" else "Averaged Actual"

        required_cols = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Forecast Type",
            forecast_col,
            actual_col,
        ]

        interval = (
            pd.Timedelta(minutes=5)
            if forecast_type == "SHORT_TERM"
            else pd.Timedelta(hours=1)
        )

        for col in required_cols:
            assert col in df.columns, f"Missing column: {col}"

        allowed_extra_cols = {"BAA"}
        extra_cols = set(df.columns) - set(required_cols)
        assert extra_cols <= allowed_extra_cols, (
            f"Unexpected columns: {extra_cols - allowed_extra_cols}"
        )

        assert (df[forecast_col] >= 0).all()

        assert (df["Interval End"] - df["Interval Start"] == interval).all()

        assert (df["Forecast Type"] == forecast_type).all()

    def _check_solar_and_wind_forecast(self, df, forecast_type):
        expected_cols = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Forecast Type",
            "Wind Forecast MW",
            "Actual Wind MW",
            "Solar Forecast MW",
            "Actual Solar MW",
            "BAA",
        ]

        if forecast_type == "MID_TERM":
            expected_cols.remove("Actual Wind MW")
            expected_cols.remove("Actual Solar MW")

        interval = (
            pd.Timedelta(minutes=5)
            if forecast_type == "SHORT_TERM"
            else pd.Timedelta(hours=1)
        )

        assert df.columns.tolist() == expected_cols

        assert set(df["BAA"]) == {"SPP", "SWPW"}

        assert (df["Wind Forecast MW"] >= 0).all()
        assert (df["Solar Forecast MW"] >= 0).all()

        assert (df["Interval End"] - df["Interval Start"] == interval).all()

        assert (df["Forecast Type"] == forecast_type).all()

    """ get_hourly_load_historical (wide format, before 2026-03-24) """

    def _check_hourly_load_historical(self, df):
        assert isinstance(df, pd.DataFrame)

        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "CSWS",
            "EDE",
            "GRDA",
            "INDN",
            "KACY",
            "KCPL",
            "LES",
            "MPS",
            "NPPD",
            "OKGE",
            "OPPD",
            "SECI",
            "SPRM",
            "SPS",
            "WAUE",
            "WFEC",
            "WR",
            "System Total",
        ]

    def test_get_hourly_load_historical(self):
        start = pd.Timestamp("2026-03-20")
        end = pd.Timestamp("2026-03-22")
        with api_vcr.use_cassette(
            f"test_get_hourly_load_historical_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_hourly_load_historical(start=start, end=end)

        assert df["Interval Start"].min().date() == start.date()
        assert df["Interval Start"].max().date() == pd.Timestamp("2026-03-21").date()
        self._check_hourly_load_historical(df)

    def test_get_hourly_load_historical_annual(self):
        year = 2020
        with api_vcr.use_cassette(
            f"test_get_hourly_load_historical_annual_{year}.yaml",
        ):
            df = self.iso.get_hourly_load_annual(year=year)

        assert df["Interval Start"].min().date() == pd.Timestamp(f"{year}-01-01").date()
        assert df["Interval Start"].max().date() == pd.Timestamp(f"{year}-12-31").date()

        self._check_hourly_load_historical(df)

    def test_get_hourly_load_historical_raises_on_new_date(self):
        with pytest.raises(NotSupported):
            self.iso.get_hourly_load_historical(pd.Timestamp("2026-03-24"))

    def test_get_hourly_load_historical_process_raises_on_new_data(self):
        new_format_df = pd.DataFrame(
            {
                "Market Hour": ["03/24/2026 06:00:00"],
                "Balancing Area Name": ["SPP"],
                "Control Zone Name": ["CSWS"],
                "Forecast Area Type": ["CF"],
                "Load MW": [4091.830],
            },
        )
        with pytest.raises(NotSupported):
            self.iso._process_hourly_load(new_format_df)

    """ get_hourly_load (long format, >= 2026-03-24) """

    def _check_hourly_load(self, df):
        assert isinstance(df, pd.DataFrame)

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Balancing Area Name",
            "Control Zone Name",
            "Forecast Area Type",
            "Load",
        ]

        assert df["Interval Start"].dtype == "datetime64[ns, US/Central]"
        assert df["Interval End"].dtype == "datetime64[ns, US/Central]"
        assert df["Balancing Area Name"].dtype == "object"
        assert df["Control Zone Name"].dtype == "object"
        assert df["Forecast Area Type"].dtype == "object"
        assert df["Load"].dtype == "float64"
        assert set(df["Forecast Area Type"].unique()).issubset({"CF", "NC"})

    def test_get_hourly_load(self):
        date = pd.Timestamp("2026-03-24")
        with api_vcr.use_cassette(
            f"test_get_hourly_load_{date}.yaml",
        ):
            df = self.iso.get_hourly_load(date)

        self._check_hourly_load(df)
        assert df["Interval Start"].min().date() == date.date()
        assert df["Interval Start"].max().date() == date.date()
        assert len(df) > 0

    def test_get_hourly_load_raises_on_old_date(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_hourly_load(pd.Timestamp("2026-03-23"))

    @pytest.mark.parametrize("date", ["today", "latest", "now"])
    def test_get_hourly_load_current_day_not_supported(self, date):
        if date == "now":
            date = self.now()
        with pytest.raises(NoDataFoundException):
            self.iso.get_hourly_load(date)

    """get_market_clearing_real_time"""

    def _check_market_clearing_real_time(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "BAA",
            "Generation",
            "Cleared DR",
            "NSI",
            "SMP",
            "Min LMP",
            "Max LMP",
            "Reg Up",
            "Reg Dn",
            "Ramp Up",
            "Ramp Dn",
            "Unc Up",
            "Spin",
            "Supp",
            "Capacity Available",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()
        assert set(df["BAA"]) == {"SPP", "SWPW"}

    def test_market_clearing_real_time_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=5)
        end = start + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_market_clearing_real_time_{start.strftime('%Y%m%d')}_to_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_market_clearing_real_time(start=start, end=end)

        assert df["Interval Start"].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(minutes=5)
        self._check_market_clearing_real_time(df)

    """get_market_clearing_day_ahead"""

    def _check_market_clearing_day_ahead(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "BAA",
            "Generation",
            "Cleared DR",
            "Cleared Demand Bid",
            "Cleared Fixed Demand Bid",
            "Cleared Virtual Bid",
            "Cleared Virtual Offer",
            "Total Demand",
            "NSI",
            "SMP",
            "Min LMP",
            "Max LMP",
            "Reg Up",
            "Reg Dn",
            "Ramp Up",
            "Ramp Dn",
            "Unc Up",
            "Spin",
            "Supp",
            "Capacity Available",
            "Fixed Obligation",
            "Net Capacity",
            "Curtailed Fixed Demand Bid",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=60)
        ).all()
        assert set(df["BAA"]) == {"SPP", "SWPW"}

    def test_market_clearing_day_ahead_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=5)
        end = start + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_market_clearing_day_ahead_{start.strftime('%Y%m%d')}_to_{end.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_market_clearing_day_ahead(start=start, end=end)

        assert df["Interval Start"].min() == start
        assert df["Interval Start"].max() == end - pd.Timedelta(hours=1)
        self._check_market_clearing_day_ahead(df)

    """get_binding_constraints_day_ahead"""

    DAY_AHEAD_BINDING_CONSTRAINTS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Constraint Name",
        "Constraint Type",
        "NERC ID",
        "State",
        "Shadow Price",
        "Monitored Facility",
        "Contingent Facility",
        "Contingency Name",
    ]

    def _check_binding_constraints_day_ahead(self, df: pd.DataFrame):
        assert list(df.columns) == self.DAY_AHEAD_BINDING_CONSTRAINTS_COLUMNS
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def test_get_binding_constraints_day_ahead_historical_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        two_days_ago = three_days_ago + pd.DateOffset(days=1)

        cassette_name = f"test_get_binding_constraints_day_ahead_{three_days_ago.strftime('%Y%m%d')}_to_{two_days_ago.strftime('%Y%m%d')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_day_ahead_hourly(
                date=three_days_ago,
                end=two_days_ago,
            )

        self._check_binding_constraints_day_ahead(df)
        assert df["Interval Start"].min() == three_days_ago
        # Not end day inclusive - end date is exclusive
        assert df["Interval End"].max() == two_days_ago

    """get_binding_constraints_real_time_5_min"""

    REAL_TIME_BINDING_CONSTRAINTS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Constraint Name",
        "Constraint Type",
        "NERC ID",
        "TLR Level",
        "State",
        "Shadow Price",
        "Monitored Facility",
        "Contingent Facility",
    ]

    def _check_binding_constraints_real_time(self, df: pd.DataFrame):
        assert list(df.columns) == self.REAL_TIME_BINDING_CONSTRAINTS_COLUMNS
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()
        # check that NERC ID is integer type and non-negative
        assert pd.api.types.is_integer_dtype(df["NERC ID"]), (
            "NERC ID column must be of integer type"
        )

    def test_get_binding_constraints_real_time_5_min_latest(self):
        with api_vcr.use_cassette(
            "test_get_binding_constraints_real_time_5_min_latest.yaml",
        ):
            df = self.iso.get_binding_constraints_real_time_5_min(date="latest")

        self._check_binding_constraints_real_time(df)
        assert df["Interval Start"].nunique() == 1

    def test_get_binding_constraints_real_time_historical_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0015 = three_days_ago + pd.DateOffset(minutes=15)

        cassette_name = f"test_get_binding_constraints_real_time_{three_days_ago.strftime('%Y%m%d_%H%M')}_to_{three_days_ago_0015.strftime('%Y%m%d_%H%M')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_real_time_5_min(
                date=three_days_ago,
                end=three_days_ago_0015,
            )

        self._check_binding_constraints_real_time(df)
        # Daily file is sliced to caller's [date, end) window
        assert df["Interval Start"].min() >= three_days_ago
        assert df["Interval Start"].max() < three_days_ago_0015

    def test_get_binding_constraints_real_time_5_min_range_includes_today(self):
        with (
            self.travel_to_yesterday(hours=0, minutes=12),
            api_vcr.use_cassette(
                "test_get_binding_constraints_real_time_5_min_range_includes_today.yaml",
            ),
        ):
            end_date = self.local_now().floor("s")
            start_date = end_date - pd.Timedelta(minutes=25)
            df = self.iso.get_binding_constraints_real_time_5_min(
                date=start_date,
                end=end_date,
            )

        self._check_binding_constraints_real_time(df)
        assert df["Interval Start"].min() >= start_date
        assert df["Interval Start"].max() < end_date
        # Both the day before and the current day
        assert df["Interval Start"].dt.date.nunique() == 2

    def test_get_binding_constraints_real_time_5_min_same_day_range_uses_intervals(
        self,
        monkeypatch,
    ):
        start_date = self.local_start_of_today() + pd.Timedelta(hours=12)
        end_date = start_date + pd.Timedelta(minutes=30)

        calls = []

        def fake_intervals_fetch(date, end=None, verbose=False):
            calls.append((date, end))
            return pd.DataFrame(
                {
                    "Interval Start": [start_date],
                    "Interval End": [start_date + pd.Timedelta(minutes=5)],
                    "Constraint Name": ["C"],
                    "Constraint Type": ["RTBM"],
                    "NERC ID": pd.Series([1], dtype="Int64"),
                    "TLR Level": [None],
                    "State": ["ACTIVE"],
                    "Shadow Price": [0.0],
                    "Monitored Facility": ["M"],
                    "Contingent Facility": ["CF"],
                },
            )

        def fail_daily_fetch(*args, **kwargs):
            raise AssertionError("Expected interval route, not daily route")

        monkeypatch.setattr(
            self.iso,
            "_get_binding_constraints_real_time_5_min_from_intervals",
            fake_intervals_fetch,
        )
        monkeypatch.setattr(
            self.iso,
            "_get_binding_constraints_real_time_5_min_from_daily_files",
            fail_daily_fetch,
        )

        self.iso.get_binding_constraints_real_time_5_min(
            date=start_date,
            end=end_date,
        )

        assert len(calls) == 6
        assert calls[0][0] == start_date
        assert calls[-1][1] == end_date

    def test_get_binding_constraints_real_time_5_min_fall_back_day_end(
        self,
        monkeypatch,
    ):
        # November 1, 2026 has 25 hours, so its last chunk ends at midnight CST
        start_date = pd.Timestamp("2026-11-01 23:45:00-06:00").tz_convert(
            self.iso.default_timezone,
        )
        midnight = pd.Timestamp("2026-11-02 00:00:00-06:00").tz_convert(
            self.iso.default_timezone,
        )
        end_date = midnight + pd.Timedelta(minutes=5)

        calls = []

        def fake_intervals_fetch(date, end=None, verbose=False):
            calls.append((date, end))
            return pd.DataFrame(
                {
                    "Interval Start": [date],
                    "Interval End": [date + pd.Timedelta(minutes=5)],
                    "Constraint Name": ["C"],
                },
            )

        monkeypatch.setattr(
            self.iso,
            "_get_binding_constraints_real_time_5_min_from_intervals",
            fake_intervals_fetch,
        )

        with time_machine.travel("2026-11-02T06:07:00Z", tick=False):
            self.iso.get_binding_constraints_real_time_5_min(
                date=start_date,
                end=end_date,
            )

        assert calls[0] == (start_date, midnight)
        assert calls[1][0] == midnight

    @pytest.mark.parametrize(
        "arguments",
        [
            {"date": (pd.Timestamp("2026-12-10"), pd.Timestamp("2026-12-11"))},
            {"date": "2026-12-10", "end": "today"},
        ],
    )
    def test_get_binding_constraints_real_time_5_min_range_arguments(
        self,
        arguments,
        monkeypatch,
    ):
        def fake_daily_fetch(date, end=None, verbose=False):
            return pd.DataFrame({"Interval Start": [date], "Constraint Name": ["C"]})

        monkeypatch.setattr(
            self.iso,
            "_get_binding_constraints_real_time_5_min_from_daily_files",
            fake_daily_fetch,
        )
        monkeypatch.setattr(
            self.iso,
            "_get_binding_constraints_real_time_5_min_from_intervals",
            fake_daily_fetch,
        )

        with time_machine.travel("2026-12-10T18:00:00Z", tick=False):
            df = self.iso.get_binding_constraints_real_time_5_min(**arguments)

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-12-10", tz=self.iso.default_timezone),
        ]

    """get_interchange_real_time"""

    interchange_real_time_cols = [
        "Time",
        "Region",
        "Interchange",
    ]

    def _check_interchange_real_time(self, df):
        assert len(df) > 0
        assert df["Time"].dt.tz is not None
        assert list(df.columns) == self.interchange_real_time_cols
        # Core interchange regions are present
        regions = df["Region"].unique()
        assert "SPP NSI" in regions
        assert "SPP NAI" in regions
        # No null interchange values
        assert df["Interchange"].notna().all()

    def test_get_interchange_real_time_today(self):
        with api_vcr.use_cassette("test_get_interchange_real_time_today.yaml"):
            df = self.iso.get_interchange_real_time("today")

        self._check_interchange_real_time(df)

    def test_get_interchange_real_time_historical_range(self):
        with api_vcr.use_cassette(
            "test_get_interchange_real_time_historical_range.yaml",
        ):
            df = self.iso.get_interchange_real_time(
                date=pd.Timestamp("2025-01-01"),
                end=pd.Timestamp("2025-03-01"),
            )

        self._check_interchange_real_time(df)
        # Every day in the range, although some minutes are missing at the source
        assert df["Time"].min().date() == pd.Timestamp("2025-01-01").date()
        assert df["Time"].max().date() == pd.Timestamp("2025-02-28").date()
        assert df["Time"].dt.date.nunique() == 59
        assert not df.duplicated(subset=["Time", "Region"]).any()

    def test_get_interchange_real_time_no_data(self):
        with api_vcr.use_cassette(
            "test_get_interchange_real_time_no_data.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_interchange_real_time(
                    pd.Timestamp("2014-02-01"),
                    error="raise",
                )

    @staticmethod
    def _fake_tie_flow_csv(
        time_column="GMTTIME",
        start="2026-03-31 00:00",
        end="2026-03-31 00:01",
        frequency="1min",
    ):
        times = pd.date_range(start, end, freq=frequency, tz="US/Central")
        return pd.DataFrame(
            {
                time_column: times.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
                "SPP_NSI": [100.0 + minute for minute in range(len(times))],
                "SPP_NAI": [110.0 + minute for minute in range(len(times))],
            },
        )

    @pytest.mark.parametrize(
        "date, expected_filename",
        [
            # Before the Mar2026 rename: tz-naive date compared to the cutoff
            (pd.Timestamp("2025-01-01"), "TieFlows_Jan2025.csv"),
            ("2026-02-15", "TieFlows_Feb2026.csv"),
            # On and after the cutoff
            (pd.Timestamp("2026-03-01"), "TieFlows_SPP_Mar2026.csv"),
            (
                pd.Timestamp("2026-04-01", tz="US/Central"),
                "TieFlows_SPP_Apr2026.csv",
            ),
            # Tuple ranges, as passed by support_date_range, naive or aware
            (
                (pd.Timestamp("2026-04-01"), pd.Timestamp("2026-05-01")),
                "TieFlows_SPP_Apr2026.csv",
            ),
            (
                (
                    pd.Timestamp("2026-02-01", tz="US/Central"),
                    pd.Timestamp("2026-03-01", tz="US/Central"),
                ),
                "TieFlows_Feb2026.csv",
            ),
        ],
    )
    def test_get_interchange_real_time_historical_filename(
        self,
        date,
        expected_filename,
    ):
        start = pd.Timestamp(date[0] if isinstance(date, tuple) else date)
        with patch(
            "gridstatus.spp.pd.read_csv",
            side_effect=lambda url: self._fake_tie_flow_csv(
                start=start.tz_localize(None),
                end=start.tz_localize(None) + pd.Timedelta(minutes=1),
            ),
        ) as mock_read_csv:
            df = self.iso.get_interchange_real_time(date)

        filenames = [
            call.args[0].split("/historical-tie-flow?path=/")[1]
            for call in mock_read_csv.call_args_list
        ]
        assert expected_filename in filenames
        self._check_interchange_real_time(df)

    # What each monthly file holds: the last day of a month is in the next file, and
    # March 2026 is split between two files.
    TIE_FLOW_FILES: ClassVar[dict[str, tuple[str, str]]] = {
        "TieFlows_Feb2026.csv": ("2026-01-31", "2026-02-27 23:00"),
        "TieFlows_Mar2026.csv": ("2026-02-28", "2026-03-24 23:00"),
        "TieFlows_SPP_Mar2026.csv": ("2026-03-25", "2026-03-30 23:00"),
        "TieFlows_SPP_Apr2026.csv": ("2026-03-31", "2026-04-29 23:00"),
        "TieFlows_SPP_May2026.csv": ("2026-04-30", "2026-05-30 23:00"),
        "TieFlows_SWPW_Apr2026.csv": ("2026-03-31", "2026-04-29 23:00"),
        "TieFlows_SWPW_May2026.csv": ("2026-04-30", "2026-05-30 23:00"),
    }

    def _read_fake_tie_flow_file(self, url):
        start, end = self.TIE_FLOW_FILES[url.split("?path=/")[1]]
        return self._fake_tie_flow_csv(start=start, end=end, frequency="1h")

    @pytest.mark.parametrize(
        "method, start, end",
        [
            ("get_interchange_real_time", "2026-04-10", "2026-04-12"),
            ("get_interchange_real_time", "2026-04-30", "2026-05-01"),
            ("get_interchange_real_time", "2026-02-10 05:00", "2026-05-02"),
            ("get_interchange_real_time", "2026-03-10", "2026-03-12"),
            ("get_west_interchange_real_time", "2026-04-10", "2026-04-12"),
            ("get_west_interchange_real_time", "2026-04-30", "2026-05-01"),
        ],
    )
    def test_interchange_real_time_returns_requested_range(self, method, start, end):
        with patch(
            "gridstatus.spp.pd.read_csv",
            side_effect=self._read_fake_tie_flow_file,
        ):
            df = getattr(self.iso, method)(start, end=end, error="raise")

        expected = pd.date_range(
            start,
            end,
            freq="1h",
            tz="US/Central",
            inclusive="left",
        )
        assert df["Time"].drop_duplicates().tolist() == expected.tolist()

    @pytest.mark.parametrize(
        "method, file_prefix",
        [
            ("get_interchange_real_time", "TieFlows_SPP"),
            ("get_west_interchange_real_time", "TieFlows_SWPW"),
        ],
    )
    @pytest.mark.parametrize(
        "now, start, end, last_time, expected_months",
        [
            # Inside the real-time endpoint's window, which starts 24 hours ago
            (
                "2026-05-15 10:00",
                "2026-05-15 08:00",
                "2026-05-15 10:00",
                "2026-05-15 09:00",
                [],
            ),
            # Polling for the last 24 hours, a few minutes after the last poll
            (
                "2026-05-15 10:00",
                "2026-05-14 09:55",
                "2026-05-17 10:00",
                "2026-05-16 10:00",
                [],
            ),
            # Yesterday, which the window holds only part of
            (
                "2026-05-15 10:00",
                "2026-05-14",
                "2026-05-15",
                "2026-05-14 23:00",
                ["May2026"],
            ),
            # From before the window until now
            (
                "2026-05-15 10:00",
                "2026-05-10",
                "2026-05-15 10:00",
                "2026-05-15 09:00",
                ["May2026"],
            ),
            # The last day of a month is in the next month's file
            (
                "2026-06-01 10:00",
                "2026-05-30",
                "2026-06-01 10:00",
                "2026-06-01 09:00",
                ["May2026", "Jun2026"],
            ),
        ],
    )
    def test_interchange_real_time_recent_range(
        self,
        method,
        file_prefix,
        now,
        start,
        end,
        last_time,
        expected_months,
    ):
        now = pd.Timestamp(now, tz="US/Central")
        months_read = []

        def read_monthly_file(url):
            month = url.split("_")[-1].removesuffix(".csv")
            months_read.append(month)
            first = pd.Timestamp(month) - pd.Timedelta(days=1)
            next_file = first + pd.offsets.MonthEnd(1)
            today = now.tz_localize(None).normalize()
            return self._fake_tie_flow_csv(
                start=first,
                end=min(next_file, today) - pd.Timedelta(hours=1),
                frequency="1h",
            )

        window = self._fake_tie_flow_csv(
            "GMTTime",
            start=now.tz_localize(None) - pd.Timedelta(days=1),
            end=now.tz_localize(None) + pd.Timedelta(days=1),
            frequency="1h",
        )
        if method == "get_west_interchange_real_time":
            regions = {"SPP_NSI": "SWPW NSI", "SPP_NAI": "SWPW NAI"}
        else:
            regions = {"SPP_NSI": "SPP NSI", "SPP_NAI": "SPP NAI"}
        window = window.rename(columns=regions)

        with (
            time_machine.travel(now, tick=False),
            patch("gridstatus.spp.pd.read_csv", side_effect=read_monthly_file),
            patch.object(self.iso, "_read_interchange_trend", return_value=window),
        ):
            df = getattr(self.iso, method)(start, end=end, error="raise")

        expected = pd.date_range(
            pd.Timestamp(start).ceil("h"),
            last_time,
            freq="1h",
            tz="US/Central",
        )
        assert df["Time"].tolist() == expected.repeat(2).tolist()
        assert not df.duplicated(subset=["Time", "Region"]).any()
        assert set(df["Region"]) == set(regions.values())
        assert months_read == expected_months

    def test_interchange_real_time_range_without_rows(self):
        """SPP's March 2026 file for SWPW starts on March 25."""
        with patch(
            "gridstatus.spp.pd.read_csv",
            return_value=self._fake_tie_flow_csv(
                "GMTTIME",
                start="2026-03-25",
                end="2026-03-26",
                frequency="1h",
            ),
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_west_interchange_real_time("2026-03-08", end="2026-03-09")

    def test_interchange_real_time_drops_repeated_rows(self):
        day = self._fake_tie_flow_csv(start="2026-02-16", end="2026-02-16 23:59")
        with patch(
            "gridstatus.spp.pd.read_csv",
            return_value=pd.concat([day, day], ignore_index=True),
        ):
            df = self.iso.get_interchange_real_time("2026-02-16")

        assert len(df) == 2 * 24 * 60
        assert not df.duplicated(subset=["Time", "Region"]).any()

    @pytest.mark.parametrize(
        "method",
        ["get_interchange_real_time", "get_west_interchange_real_time"],
    )
    @pytest.mark.parametrize("length_header_matches", [True, False])
    def test_interchange_retries_incomplete_download(
        self,
        method,
        length_header_matches,
    ):
        """SPP sometimes sends part of the file, with a Content-Length header that states
        the length of either that part or the whole file."""
        body = self._fake_tie_flow_csv("GMTTime").to_csv(index=False).encode()
        requested_paths = []

        class IncompleteFirstResponse(BaseHTTPRequestHandler):
            def do_GET(self):
                requested_paths.append(self.path)
                sent = body[:-20] if len(requested_paths) == 1 else body
                stated = sent if length_header_matches else body
                self.send_response(200)
                self.send_header("Content-Length", str(len(stated)))
                self.end_headers()
                self.wfile.write(sent)

        server = HTTPServer(("127.0.0.1", 0), IncompleteFirstResponse)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        with patch(
            "gridstatus.spp.MARKETPLACE_BASE_URL",
            f"http://127.0.0.1:{server.server_port}",
        ):
            df = getattr(self.iso, method)("today")
        server.shutdown()
        server.server_close()

        assert len(requested_paths) == 2
        assert df["Time"].nunique() == 2
        assert df["Interchange"].notna().all()

    """get_west_interchange_real_time"""

    west_interchange_real_time_cols = [
        "Time",
        "Region",
        "Interchange",
    ]

    def _check_west_interchange_real_time(self, df):
        assert len(df) > 0
        assert df["Time"].dt.tz is not None
        assert list(df.columns) == self.west_interchange_real_time_cols
        # Core interchange regions are present
        regions = df["Region"].unique()
        assert "SWPW NSI" in regions
        assert "SWPW NAI" in regions
        # No null interchange values
        assert df["Interchange"].notna().all()

    def test_get_west_interchange_real_time_today(self):
        with api_vcr.use_cassette("test_get_west_interchange_real_time_today.yaml"):
            df = self.iso.get_west_interchange_real_time("today")

        self._check_west_interchange_real_time(df)

    def test_get_west_interchange_real_time_historical_range(self):
        with api_vcr.use_cassette(
            "test_get_west_interchange_real_time_historical_range.yaml",
        ):
            df = self.iso.get_west_interchange_real_time(
                date=pd.Timestamp("2026-03-01"),
                end=pd.Timestamp("2026-05-01"),
            )

        self._check_west_interchange_real_time(df)
        # Should span Mar and Apr 2026
        assert df["Time"].min().month >= 3
        assert df["Time"].max().month == 4
        assert df["Time"].max().year == 2026

    def test_get_west_interchange_real_time_no_data(self):
        with api_vcr.use_cassette(
            "test_get_west_interchange_real_time_no_data.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_west_interchange_real_time(
                    pd.Timestamp("2025-02-01"),
                    error="raise",
                )

    @pytest.mark.parametrize("time_column", ["GMTTIME", "#GMTTIME"])
    def test_get_west_interchange_real_time_historical_time_column(
        self,
        time_column,
    ):
        # Since Apr2026, SWPW historical files name the time column "#GMTTIME"
        with patch(
            "gridstatus.spp.pd.read_csv",
            return_value=self._fake_tie_flow_csv(time_column),
        ) as mock_read_csv:
            df = self.iso.get_west_interchange_real_time(pd.Timestamp("2026-04-01"))

        url = mock_read_csv.call_args[0][0]
        assert url.endswith("/historical-tie-flow?path=/TieFlows_SWPW_Apr2026.csv")
        self._check_west_interchange_real_time(df)


def test_interconnection_queue_maps_every_status():
    statuses = {
        "IA PENDING": "Active",
        "DISIS PHASE TWO": "Active",
        "FACILITY STUDY STAGE": "Active",
        "SPECIAL STUDY": "Active",
        "ICS": "Active",
        "None": "Active",
        "TERMINATED": "Withdrawn",
        "WITHDRAWN": "Withdrawn",
        "IA FULLY EXECUTED/ON SCHEDULE": "Completed",
    }
    columns = [
        "Generation Interconnection Number",
        " Nearest Town or County",
        "State",
        "TO at POI",
        "Capacity",
        "MAX Summer MW",
        "MAX Winter MW",
        "Generation Type",
        "Fuel Type",
        "Request Received",
        "Substation or Line",
        "Date Withdrawn",
        "In-Service Date",
        "Commercial Operation Date",
        "Cessation Date",
        "Current Cluster",
        "Cluster Group",
        "Service Type",
        "Status",
    ]
    rows = ["," * (len(columns) - 1) + status for status in [*statuses, ""]]
    file = "\n".join(["Last updated", ",".join(columns), *rows])

    iso = SPP()
    with patch.object(
        iso,
        "get_raw_interconnection_queue",
        return_value=io.BytesIO(file.encode()),
    ):
        df = iso.get_interconnection_queue()

    assert df["Status"].tolist()[:-1] == list(statuses.values())
    assert df["Status (Original)"].tolist()[:-1] == list(statuses)
    assert pd.isna(df["Status"].iloc[-1])
    assert pd.isna(df["Status (Original)"].iloc[-1])


class TestFillBaaColumn:
    """Tests for the fill_baa_column utility function."""

    def test_creates_baa_column_when_missing(self):
        df = pd.DataFrame({"Load": [2000.0, 25000.0, 3000.0]})
        result = fill_baa_column(df, "Load")
        assert "BAA" in result.columns
        assert result["BAA"].tolist() == [
            BAAEnum.SWPW.value,
            BAAEnum.SPP.value,
            BAAEnum.SWPW.value,
        ]

    def test_fills_nan_baa_values(self):
        df = pd.DataFrame(
            {
                "Load": [2000.0, 25000.0, 3000.0],
                "BAA": [BAAEnum.SWPW.value, None, None],
            },
        )
        result = fill_baa_column(df, "Load")
        assert result["BAA"].tolist() == [
            BAAEnum.SWPW.value,
            BAAEnum.SPP.value,
            BAAEnum.SWPW.value,
        ]

    def test_preserves_existing_baa_values(self):
        df = pd.DataFrame(
            {
                "Load": [2000.0, 25000.0],
                "BAA": [BAAEnum.SPP.value, BAAEnum.SWPW.value],
            },
        )
        result = fill_baa_column(df, "Load")
        # Existing non-null values should not be overwritten
        assert result["BAA"].tolist() == [
            BAAEnum.SPP.value,
            BAAEnum.SWPW.value,
        ]

    def test_nan_load_maps_to_spp(self):
        df = pd.DataFrame({"Load": [float("nan"), 2000.0]})
        result = fill_baa_column(df, "Load")
        assert result["BAA"].tolist() == [
            BAAEnum.SPP.value,
            BAAEnum.SWPW.value,
        ]

    def test_threshold_boundary(self):
        df = pd.DataFrame(
            {"Load": [BAA_LOAD_THRESHOLD_MW - 1, BAA_LOAD_THRESHOLD_MW]},
        )
        result = fill_baa_column(df, "Load")
        assert result["BAA"].tolist() == [
            BAAEnum.SWPW.value,
            BAAEnum.SPP.value,
        ]

    def test_returns_same_dataframe(self):
        df = pd.DataFrame({"Load": [2000.0]})
        result = fill_baa_column(df, "Load")
        assert result is df

    def test_all_baa_present_no_changes(self):
        df = pd.DataFrame(
            {
                "Load": [2000.0, 25000.0],
                "BAA": [BAAEnum.SPP.value, BAAEnum.SPP.value],
            },
        )
        result = fill_baa_column(df, "Load")
        assert result["BAA"].tolist() == [BAAEnum.SPP.value, BAAEnum.SPP.value]


def _by_baa_fuel_mix(rows: list[tuple[str, str, float]]) -> pd.DataFrame:
    """Build a by-BAA fuel mix from (BAA, interval start in UTC, wind) rows."""
    df = pd.DataFrame(rows, columns=["BAA", "Interval Start", "Wind"])
    df["Interval Start"] = pd.to_datetime(df["Interval Start"], utc=True).dt.tz_convert(
        SPP.default_timezone,
    )
    df["Interval End"] = df["Interval Start"] + pd.Timedelta(minutes=5)
    return df


class TestCombineBaaFuelMix:
    """Tests for the combine_baa_fuel_mix utility function."""

    def test_sums_intervals_every_baa_reports(self):
        # Rolling windows one interval apart: SPP's newest interval and SWPW's
        # oldest are each reported by one BAA only.
        df = _by_baa_fuel_mix(
            [
                ("SPP", "2026-10-27 22:35", 15006.5),
                ("SPP", "2026-10-27 22:40", 15010.0),
                ("SPP", "2026-10-27 22:45", 15020.0),
                ("SWPW", "2026-10-27 22:30", 130.0),
                ("SWPW", "2026-10-27 22:35", 132.6),
                ("SWPW", "2026-10-27 22:40", 135.0),
            ],
        )

        result = combine_baa_fuel_mix(df)

        assert result.columns.tolist() == ["Interval Start", "Interval End", "Wind"]
        assert result["Interval Start"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-10-27 22:35", tz="UTC"),
            pd.Timestamp("2026-10-27 22:40", tz="UTC"),
        ]
        assert result["Wind"].tolist() == pytest.approx([15139.1, 15145.0])

    def test_keeps_spp_only_intervals_before_swpw_start(self):
        before_start = SWPW_FUEL_MIX_START - pd.Timedelta(minutes=5)
        df = _by_baa_fuel_mix(
            [
                ("SPP", str(before_start), 9000.0),
                ("SPP", str(SWPW_FUEL_MIX_START), 9100.0),
            ],
        )

        result = combine_baa_fuel_mix(df)

        assert result["Interval Start"].tolist() == [before_start]
        assert result["Wind"].tolist() == [9000.0]
