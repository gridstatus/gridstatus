import json
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import time_machine

from gridstatus import SPP, Markets, NoDataFoundException, NotSupported
from gridstatus.spp import (
    BAA_LOAD_THRESHOLD_MW,
    BASE_LOAD_FORECAST_MID_TERM_URL,
    BASE_LOAD_FORECAST_SHORT_TERM_URL,
    BASE_RESERVE_ZONE_FORECAST_URL,
    BASE_SOLAR_AND_WIND_MID_TERM_URL,
    BASE_SOLAR_AND_WIND_SHORT_TERM_URL,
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

    def now(self):
        return pd.Timestamp.now(tz=self.iso.default_timezone)

    """get_fuel_mix"""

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

    def test_get_fuel_mix_date_or_start(self):
        with api_vcr.use_cassette("test_get_fuel_mix_date_or_start.yaml"):
            super().test_get_fuel_mix_date_or_start()

    def test_get_fuel_mix_historical_with_date_range(self):
        with api_vcr.use_cassette(
            "test_get_fuel_mix_historical_with_date_range.yaml",
        ):
            super().test_get_fuel_mix_historical_with_date_range(
                time_column="Interval Start",
            )

    def test_get_fuel_mix_range_two_days_with_day_start_endpoint(self):
        with api_vcr.use_cassette(
            "test_get_fuel_mix_range_two_days_with_day_start_endpoint.yaml",
        ):
            super().test_get_fuel_mix_range_two_days_with_day_start_endpoint(
                time_column="Interval Start",
            )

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

    def test_get_fuel_mix_today(self):
        with api_vcr.use_cassette("test_get_fuel_mix_today.yaml"):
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

    def test_get_fuel_mix_historical_recent(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.Timedelta(days=1)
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

    def test_get_fuel_mix_by_baa_today(self):
        with api_vcr.use_cassette("test_get_fuel_mix_by_baa_today.yaml"):
            fm = self.iso.get_fuel_mix_by_baa(date="today")

        assert len(fm) > 0
        self._assert_fuel_mix_columns(
            fm,
            self.FUEL_MIX_BAA_COLS,
            self.FUEL_MIX_OPTIONAL_COLS,
        )
        assert set(fm["BAA"].unique()) == {"SPP", "SWPW"}

    def test_get_fuel_mix_by_baa_historical_recent(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.Timedelta(days=1)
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
        assert max_interval >= self.local_start_of_today() - pd.Timedelta(days=1)
        assert max_interval <= self.local_now() + pd.Timedelta(hours=1)

    @pytest.mark.slow
    def test_get_lmp_real_time_5_min_by_location_today(self):
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_today.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date="today",
                verbose=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)

        assert df["Interval Start"].min() >= self.local_start_of_today()
        assert df["Interval End"].max() >= self.local_now().floor(
            "5min",
        ) - pd.DateOffset(minutes=10)

    def test_get_lmp_real_time_5_min_by_location_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0215 = three_days_ago + pd.DateOffset(hours=2, minutes=15)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_date_range.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date=three_days_ago,
                end=three_days_ago_0215,
                verbose=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)

        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval End"].max() == three_days_ago_0215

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
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_location_dst_end.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                pd.Timestamp("2024-11-03 00:55:00-05:00"),
                pd.Timestamp("2024-11-03 01:25:00-06:00"),
            )

        # Note the missing files between '2024-11-03 01:05:00-05:00' and
        # '2024-11-03 01:10:00-06:00'
        assert all(
            df["Interval End"].unique()
            == pd.to_datetime(
                [
                    "2024-11-03 01:00:00-05:00",
                    "2024-11-03 01:05:00-05:00",
                    "2024-11-03 01:10:00-06:00",
                    "2024-11-03 01:15:00-06:00",
                    "2024-11-03 01:20:00-06:00",
                    "2024-11-03 01:25:00-06:00",
                ],
            ),
        )

    def test_get_lmp_real_time_5_min_by_location_with_daily_files(self):
        """Test that we can get LMP data using daily files."""
        date = self.local_start_of_today() - pd.DateOffset(days=14)
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_location_with_daily_files_{date.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_location(
                date=date,
                use_daily_files=True,
            )

        self._check_lmp_real_time_5_min_by_location(df)
        assert df["Interval Start"].min() == date
        assert df["Interval Start"].max() == date + pd.Timedelta(hours=23, minutes=55)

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
        assert max_interval >= self.local_start_of_today() - pd.Timedelta(days=1)
        assert max_interval <= self.local_now() + pd.Timedelta(hours=1)

    @pytest.mark.slow
    def test_get_lmp_real_time_5_min_by_bus_today(self):
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_today.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(date="today", verbose=True)

        self._check_lmp_real_time_5_min_by_bus(df)

        assert df["Interval Start"].min() >= self.local_start_of_today()
        assert df["Interval End"].max() >= self.local_now().floor(
            "5min",
        ) - pd.DateOffset(minutes=10)

    def test_get_lmp_real_time_5_min_by_bus_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0215 = three_days_ago + pd.DateOffset(hours=2, minutes=15)

        with api_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_by_bus_date_range.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                date=three_days_ago,
                end=three_days_ago_0215,
            )

        self._check_lmp_real_time_5_min_by_bus(df)

        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval End"].max() == three_days_ago_0215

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

    @pytest.mark.parametrize(
        "date,end",
        [
            (
                pd.Timestamp("2024-11-03 00:55:00-05:00"),
                pd.Timestamp("2024-11-03 01:25:00-06:00"),
            ),
        ],
    )
    def test_get_lmp_real_time_5_min_by_bus_dst_end(self, date, end):
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_5_min_by_bus_dst_end_{date}_{end}.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min_by_bus(
                date,
                end,
            )

        # Note the missing files between '2024-11-03 01:05:00-05:00' and
        # '2024-11-03 01:10:00-06:00'
        assert all(
            df["Interval End"].unique()
            == pd.to_datetime(
                [
                    "2024-11-03 01:00:00-05:00",
                    "2024-11-03 01:05:00-05:00",
                    "2024-11-03 01:10:00-06:00",
                    "2024-11-03 01:15:00-06:00",
                    "2024-11-03 01:20:00-06:00",
                    "2024-11-03 01:25:00-06:00",
                ],
            ),
        )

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

    def test_get_lmp_day_ahead_hourly_historical_date(self):
        thirty_days_ago = self.local_start_of_today() - pd.DateOffset(days=30)

        with api_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_historical_date_{thirty_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(date=thirty_days_ago)

        self._check_lmp_day_ahead_hourly(df)

        assert df["Interval Start"].min() == thirty_days_ago
        assert df["Interval End"].max() == thirty_days_ago + pd.DateOffset(days=1)

    @pytest.mark.parametrize(
        "location_type",
        [
            LOCATION_TYPE_HUB,
            LOCATION_TYPE_INTERFACE,
            LOCATION_TYPE_SETTLEMENT_LOCATION,
        ],
    )
    def test_get_lmp_day_ahead_hourly_filters_location(self, location_type):
        with api_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_filters_location_{location_type}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(
                date="today",
                location_type=location_type,
            )

        self._check_lmp_day_ahead_hourly(df, location_types=[location_type])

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

    def test_get_lmp_day_ahead_hourly_by_bus_today(self):
        with api_vcr.use_cassette(
            "test_get_lmp_day_ahead_hourly_by_bus_today.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly_by_bus(date="today")

        self._check_lmp_day_ahead_hourly_by_bus(df)
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self.local_start_of_today() + pd.DateOffset(
            days=1,
        )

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

    def test_get_lmp_day_ahead_hourly_by_bus_historical_date(self):
        thirty_days_ago = self.local_start_of_today() - pd.DateOffset(days=30)

        with api_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_by_bus_historical_date_{thirty_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly_by_bus(date=thirty_days_ago)

        self._check_lmp_day_ahead_hourly_by_bus(df)
        assert df["Interval Start"].min() == thirty_days_ago
        assert df["Interval End"].max() == thirty_days_ago + pd.DateOffset(days=1)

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
    def test_get_lmp_latest(self):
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
    ]

    def test_get_operating_reserves(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.Timedelta(
            days=1,
        )
        yesterday_1230am = yesterday + pd.Timedelta(minutes=30)
        with api_vcr.use_cassette(
            f"test_get_operating_reserves_{yesterday.strftime('%Y%m%d')}_{yesterday_1230am.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_operating_reserves(start=yesterday, end=yesterday_1230am)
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
        ).normalize() - pd.Timedelta(
            days=2,
        )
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

    @pytest.mark.parametrize(
        "date,end",
        [
            (
                pd.Timestamp("2024-11-03 00:55:00-05:00"),
                pd.Timestamp("2024-11-03 01:25:00-06:00"),
            ),
        ],
    )
    def test_get_operating_reserves_dst_end(self, date, end):
        with api_vcr.use_cassette(
            f"test_get_operating_reserves_dst_end_{date}_{end}.yaml",
        ):
            df = self.iso.get_operating_reserves(
                date,
                end,
            )

        # Note the missing files between '2024-11-03 01:05:00-05:00' and
        # '2024-11-03 01:10:00-06:00'
        assert all(
            df["Interval End"].unique()
            == pd.to_datetime(
                [
                    "2024-11-03 01:00:00-05:00",
                    "2024-11-03 01:05:00-05:00",
                    "2024-11-03 01:10:00-06:00",
                    "2024-11-03 01:15:00-06:00",
                    "2024-11-03 01:20:00-06:00",
                    "2024-11-03 01:25:00-06:00",
                ],
            ),
        )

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
        tomorrow = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() + pd.Timedelta(
            days=1,
        )
        three_days_ago = (tomorrow - pd.Timedelta(days=4)).normalize()

        with api_vcr.use_cassette(
            f"test_get_day_ahead_operating_reserve_prices_{three_days_ago.strftime('%Y%m%d')}_{tomorrow.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_day_ahead_operating_reserve_prices(
                date=three_days_ago,
                end=tomorrow,
            )

        assert df["Interval Start"].min() == three_days_ago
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
        ).normalize() + pd.Timedelta(days=1)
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
        three_days_ago_0025 = three_days_ago + pd.DateOffset(hours=2, minutes=15)

        cassette_name = f"test_get_as_prices_real_time_5_min_date_range_{three_days_ago.strftime('%Y%m%d_%H%M')}_to_{three_days_ago_0025.strftime('%Y%m%d_%H%M')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_as_prices_real_time_5_min(
                date=three_days_ago,
                end=three_days_ago_0025,
            )

        self._check_as_prices_real_time_5_min(df)
        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval Start"].max() == three_days_ago_0025 - pd.Timedelta(
            minutes=5,
        )

    def test_get_as_prices_real_time_5_min_with_daily_files(self):
        """Test that we can get AS prices data using daily files."""
        # Use a fixed recent date that is known to have daily files available
        target_date = pd.Timestamp("2024-09-21", tz=self.iso.default_timezone)

        cassette_name = f"test_get_as_prices_real_time_5_min_daily_files_{target_date.strftime('%Y%m%d')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_as_prices_real_time_5_min(
                date=target_date,
                use_daily_files=True,
            )

        self._check_as_prices_real_time_5_min(df)

        # Daily files should contain a full day of data
        assert df["Interval Start"].min() == target_date
        assert df["Interval Start"].max() == target_date + pd.Timedelta(
            hours=23,
            minutes=55,
        )

        # Should have significantly more data than single intervals
        # (24 hours * 12 intervals/hour * 6 reserve zones = 1728 rows expected)
        assert len(df) > 1000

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

    def test_get_lmp_real_time_weis_latest(self):
        with api_vcr.use_cassette(
            "test_get_lmp_real_time_weis_latest.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(date="latest")

        assert len(df) > 0
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_1_hour_range(self):
        three_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.Timedelta(
            days=3,
        )
        three_days_ago_0015 = three_days_ago + pd.Timedelta(minutes=15)

        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_weis_1_hour_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0015.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(
                start=three_days_ago,
                end=three_days_ago_0015,
            )

        assert df["Interval Start"].min() == three_days_ago
        assert df["Interval End"].max() == three_days_ago_0015
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_cross_day(self):
        two_days_ago_2345 = (
            pd.Timestamp.now(tz=self.iso.default_timezone).normalize()
            - pd.Timedelta(days=2)
            + pd.Timedelta(hours=23, minutes=45)
        )
        one_day_ago_0010 = two_days_ago_2345 + pd.Timedelta(minutes=25)

        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_weis_cross_day_{two_days_ago_2345.strftime('%Y%m%d')}_{one_day_ago_0010.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(
                start=two_days_ago_2345,
                end=one_day_ago_0010,
            )

        assert df["Interval Start"].min() == two_days_ago_2345
        assert df["Interval End"].max() <= one_day_ago_0010
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_single_interval(self):
        three_weeks_ago = pd.Timestamp.now(tz=self.iso.default_timezone) - pd.Timedelta(
            days=21,
        )
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_weis_single_interval_{three_weeks_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(date=three_weeks_ago)

        # assert one interval that straddles date input
        assert df["Interval Start"].min() < three_weeks_ago
        assert df["Interval End"].max() > three_weeks_ago
        assert df["Interval Start"].nunique() == 1
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    def test_get_lmp_real_time_weis_last_interval_of_day(self):
        two_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize() - pd.Timedelta(
            days=2,
        )
        two_days_ago_2355 = two_days_ago + pd.Timedelta(hours=23, minutes=55)

        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_weis_last_interval_of_day_{two_days_ago_2355.strftime('%Y%m%d')}_{(two_days_ago_2355 + pd.Timedelta(minutes=5)).strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(
                start=two_days_ago_2355,
                end=two_days_ago_2355 + pd.Timedelta(minutes=5),
            )

        assert df["Interval Start"].min() == two_days_ago_2355
        assert df["Interval End"].max() == two_days_ago_2355 + pd.Timedelta(minutes=5)
        assert df.columns.tolist() == self.WEIS_LMP_COLUMNS

    @pytest.mark.parametrize(
        "date,end",
        [
            (
                pd.Timestamp("2024-11-03 00:55:00-05:00"),
                pd.Timestamp("2024-11-03 01:25:00-06:00"),
            ),
        ],
    )
    def test_get_lmp_real_time_weis_dst_end(self, date, end):
        with api_vcr.use_cassette(
            f"test_get_lmp_real_time_weis_dst_end_{date}_{end}.yaml",
        ):
            df = self.iso.get_lmp_real_time_weis(
                date,
                end,
            )

        # Note the missing files between '2024-11-03 01:05:00-05:00' and
        # '2024-11-03 01:10:00-06:00'
        assert all(
            df["Interval End"].unique()
            == pd.to_datetime(
                [
                    "2024-11-03 01:00:00-05:00",
                    "2024-11-03 01:05:00-05:00",
                    "2024-11-03 01:10:00-06:00",
                    "2024-11-03 01:15:00-06:00",
                    "2024-11-03 01:20:00-06:00",
                    "2024-11-03 01:25:00-06:00",
                ],
            ),
        )

    """get_load"""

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
        with api_vcr.use_cassette(
            "test_get_load_forecast_short_term_today.yaml",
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

    def test_get_load_forecast_short_term_latest(self):
        with api_vcr.use_cassette(
            "test_get_load_forecast_short_term_latest.yaml",
        ):
            latest = self.iso.get_load_forecast_short_term(date="latest")

        # Single publish time
        assert (
            latest["Publish Time"]
            == (self.iso.now() - pd.Timedelta(minutes=2)).floor("5min")
        ).all()

        self._check_load_forecast(latest, "SHORT_TERM")

    def test_get_load_forecast_short_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.Timedelta(days=3)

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
        two_days_ago_2300 = (
            pd.Timestamp.now(tz=self.iso.default_timezone).normalize()
            - pd.Timedelta(days=2)
            + pd.Timedelta(hours=23, minutes=0)
        )

        one_day_ago_0000 = two_days_ago_2300 + pd.Timedelta(hours=1)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_hour_24_handling_{two_days_ago_2300.strftime('%Y%m%d')}_{one_day_ago_0000.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(
                date=two_days_ago_2300,
                end=one_day_ago_0000,
            )

        assert df["Publish Time"].min() == two_days_ago_2300
        assert df["Publish Time"].max() == one_day_ago_0000 - pd.Timedelta(minutes=5)

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.Timedelta(days=3)
        three_days_ago_0345 = three_days_ago + pd.Timedelta(hours=3, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0345.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(
                three_days_ago,
                three_days_ago_0345,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0345 - pd.Timedelta(minutes=5)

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
        # Test we can handle DST end with the repeated hour
        start = "2025-11-02 01:00:00-0500"
        end = "2025-11-02 02:00:00-0600"

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_hour_dst_ending_{start}_{end}.yaml",
        ):
            df = self.iso.get_load_forecast_short_term(
                date=start,
                end=end,
            )

        assert df["Publish Time"].min() == pd.Timestamp("2025-11-02 01:00:00-0500")
        assert df["Publish Time"].max() == pd.Timestamp("2025-11-02 01:55:00-0600")
        assert df["Publish Time"].nunique() == 12

        self._check_load_forecast(df, "SHORT_TERM")

    def test_get_load_forecast_short_term_keep_null_forecast_values(self):
        start = "2025-12-02 00:00:00"
        end = "2025-12-02 00:15:00"

        with api_vcr.use_cassette(
            f"test_get_load_forecast_short_term_keep_null_forecast_values_{start}_{end}.yaml",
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
        with api_vcr.use_cassette(
            "test_get_load_forecast_mid_term_today.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(date="today")

        now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        assert df["Publish Time"].max() >= (now.floor("h") - pd.DateOffset(hours=1))

        assert df["Interval Start"].min() <= now

        time_in_future = pd.Timedelta(days=5)

        assert df["Interval Start"].max() >= now + time_in_future

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_latest(self):
        with api_vcr.use_cassette(
            "test_get_load_forecast_mid_term_latest.yaml",
        ):
            latest = self.iso.get_load_forecast_mid_term(date="latest")

        # Single publish time
        assert (
            latest["Publish Time"]
            == (self.iso.now() - pd.Timedelta(minutes=10)).floor("h")
        ).all()

        self._check_load_forecast(latest, "MID_TERM")

    def test_get_load_forecast_mid_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.Timedelta(days=3)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(date=three_days_ago)

        assert (df["Publish Time"].unique() == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago + pd.Timedelta(days=6)

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.Timedelta(days=3)
        three_days_ago_0345 = three_days_ago + pd.Timedelta(hours=3, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0345.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(
                three_days_ago,
                three_days_ago_0345,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0345 - pd.Timedelta(
            minutes=45,
        )

        self._check_load_forecast(df, "MID_TERM")

    def test_get_load_forecast_mid_term_dst_ending(self):
        # Test we can handle DST end with the repeated hour
        start = "2025-11-02 01:00:00-0500"
        end = "2025-11-02 03:00:00-0600"

        with api_vcr.use_cassette(
            f"test_get_load_forecast_mid_term_dst_ending_{start}_{end}.yaml",
        ):
            df = self.iso.get_load_forecast_mid_term(
                date=start,
                end=end,
            )

        assert df["Publish Time"].min() == pd.Timestamp("2025-11-02 01:00:00-0500")
        assert df["Publish Time"].max() == pd.Timestamp("2025-11-02 02:00:00-0600")
        assert df["Publish Time"].nunique() == 2

        self._check_load_forecast(df, "MID_TERM")

    """get_solar_and_wind_forecast_short_term"""

    def test_get_solar_and_wind_forecast_short_term_today(self):
        with api_vcr.use_cassette(
            "test_get_solar_and_wind_forecast_short_term_today.yaml",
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

    def test_get_solar_and_wind_forecast_short_term_latest(self):
        latest = self.iso.get_solar_and_wind_forecast_short_term(date="latest")

        # Single publish time
        assert (
            latest["Publish Time"]
            == (self.iso.now() - pd.Timedelta(minutes=2)).floor("5min")
        ).all()

        self._check_solar_and_wind_forecast(latest, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.Timedelta(days=3)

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
        two_days_ago_2300 = (
            pd.Timestamp.now(tz=self.iso.default_timezone).normalize()
            - pd.Timedelta(days=2)
            + pd.Timedelta(hours=23, minutes=0)
        )

        one_day_ago_0000 = two_days_ago_2300 + pd.Timedelta(hours=1)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_hour_24_handling_{two_days_ago_2300.strftime('%Y%m%d')}_{one_day_ago_0000.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(
                date=two_days_ago_2300,
                end=one_day_ago_0000,
            )

        assert df["Publish Time"].min() == two_days_ago_2300
        assert df["Publish Time"].max() == one_day_ago_0000 - pd.Timedelta(minutes=5)

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.Timedelta(days=3)
        three_days_ago_0345 = three_days_ago + pd.Timedelta(hours=3, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0345.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(
                three_days_ago,
                three_days_ago_0345,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0345 - pd.Timedelta(minutes=5)

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    def test_get_solar_and_wind_forecast_short_term_dst_ending(self):
        # Test we can handle DST end with the repeated hour
        start = "2025-11-02 01:00:00-0500"
        end = "2025-11-02 02:00:00-0600"

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_short_term_dst_ending_{start}_{end}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_short_term(
                date=start,
                end=end,
            )

        assert df["Publish Time"].min() == pd.Timestamp("2025-11-02 01:00:00-0500")
        assert df["Publish Time"].max() == pd.Timestamp("2025-11-02 01:55:00-0600")
        assert df["Publish Time"].nunique() == 12

        self._check_solar_and_wind_forecast(df, "SHORT_TERM")

    """get_solar_and_wind_forecast_mid_term"""

    def test_get_solar_and_wind_forecast_mid_term_today(self):
        with api_vcr.use_cassette(
            "test_get_solar_and_wind_forecast_mid_term_today.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(date="today")

        now = self.iso.now()

        assert df["Publish Time"].min() == now.normalize()
        assert df["Publish Time"].max() >= (now.floor("h") - pd.DateOffset(hours=1))

        assert df["Interval Start"].min() <= now

        time_in_future = pd.Timedelta(days=5)

        assert df["Interval Start"].max() >= now + time_in_future

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_mid_term_latest(self):
        with api_vcr.use_cassette(
            "test_get_solar_and_wind_forecast_mid_term_latest.yaml",
        ):
            latest = self.iso.get_solar_and_wind_forecast_mid_term(date="latest")

        # Single publish time
        assert (
            latest["Publish Time"]
            == (self.iso.now() - pd.Timedelta(minutes=10)).floor("h")
        ).all()

        self._check_solar_and_wind_forecast(latest, "MID_TERM")

    def test_get_solar_and_wind_forecast_by_reserve_zone_historical(self):
        publish_time = self.iso.now().normalize() - pd.Timedelta(days=3)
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
        assert df["Interval Start"].max() >= publish_time + pd.Timedelta(days=5)

    def test_get_solar_and_wind_forecast_mid_term_historical(self):
        now = self.iso.now()

        three_days_ago = now.normalize() - pd.Timedelta(days=3)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_historical_{three_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(date=three_days_ago)

        assert (df["Publish Time"].unique() == three_days_ago).all()

        # Each file contains data going back into the past
        assert df["Interval Start"].min() <= three_days_ago
        assert df["Interval Start"].max() >= three_days_ago + pd.Timedelta(days=6)

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_mid_term_historical_with_date_range(self):
        now = self.iso.now()
        three_days_ago = now.normalize() - pd.Timedelta(days=3)
        three_days_ago_0345 = three_days_ago + pd.Timedelta(hours=3, minutes=45)

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_historical_with_date_range_{three_days_ago.strftime('%Y%m%d')}_{three_days_ago_0345.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(
                three_days_ago,
                three_days_ago_0345,
            )

        assert df["Publish Time"].min() == three_days_ago
        assert df["Publish Time"].max() == three_days_ago_0345 - pd.Timedelta(
            minutes=45,
        )

        self._check_solar_and_wind_forecast(df, "MID_TERM")

    def test_get_solar_and_wind_forecast_mid_term_dst_ending(self):
        # Test we can handle DST end with the repeated hour
        # For mid-term hourly forecasts: 100 file has no "d", 200d file has "d"
        # The 200d file represents what would have been 2:00 AM before DST ended
        start = "2025-11-02 01:00:00-0500"
        end = "2025-11-02 03:00:00-0600"

        with api_vcr.use_cassette(
            f"test_get_solar_and_wind_forecast_mid_term_dst_ending_{start}_{end}.yaml",
        ):
            df = self.iso.get_solar_and_wind_forecast_mid_term(
                date=start,
                end=end,
            )

        assert df["Publish Time"].min() == pd.Timestamp("2025-11-02 01:00:00-0500")
        assert df["Publish Time"].max() == pd.Timestamp("2025-11-02 02:00:00-0600")
        assert df["Publish Time"].nunique() == 2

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
        two_days_ago = pd.Timestamp.now() - pd.Timedelta(days=2)
        start = two_days_ago - pd.Timedelta(days=2)
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_historical_{start.strftime('%Y%m%d')}_{two_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_ver_curtailments(start=start, end=two_days_ago)

        assert df["Interval Start"].min().date() == start.date()
        assert df["Interval Start"].max().date() == two_days_ago.date()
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

    """ get_ver_curtailments_by_baa """

    def test_get_ver_curtailments_by_baa_historical(self):
        two_days_ago = pd.Timestamp.now() - pd.Timedelta(days=2)
        start = two_days_ago - pd.Timedelta(days=2)
        with api_vcr.use_cassette(
            f"test_get_ver_curtailments_by_baa_historical_{start.strftime('%Y%m%d')}_{two_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_ver_curtailments_by_baa(start=start, end=two_days_ago)

        assert df["Interval Start"].min().date() == start.date()
        assert df["Interval Start"].max().date() == two_days_ago.date()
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

    def _check_capacity_of_generation_on_outage(self, df):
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

        assert df.columns.tolist() == columns

    def test_get_capacity_of_generation_on_outage(self):
        two_days_ago = pd.Timestamp.now() - pd.Timedelta(days=2)
        start = two_days_ago - pd.Timedelta(days=2)
        with api_vcr.use_cassette(
            f"test_get_capacity_of_generation_on_outage_{start.strftime('%Y%m%d')}_{two_days_ago.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_capacity_of_generation_on_outage(
                start=start,
                end=two_days_ago,
            )

        self._check_capacity_of_generation_on_outage(df)

        # confirm three weeks of data
        assert df.shape[0] / 168 == 3
        assert df["Publish Time"].dt.date.nunique() == 3

    def test_get_capacity_of_generation_on_outage_annual(self):
        year = 2020
        with api_vcr.use_cassette(
            f"test_get_capacity_of_generation_on_outage_annual_{year}.yaml",
        ):
            df = self.iso.get_capacity_of_generation_on_outage_annual(year=year)

        assert df["Interval Start"].min().date() == pd.Timestamp(f"{year}-01-01").date()

        # 2020 was a leap year
        assert df["Publish Time"].nunique() == 366

        self._check_capacity_of_generation_on_outage(df)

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

    @pytest.mark.parametrize(
        "date",
        ["today", "latest", pd.Timestamp.now()],
    )
    def test_get_hourly_load_current_day_not_supported(self, date):
        with pytest.raises(NoDataFoundException):
            self.iso.get_hourly_load(date)

    """get_market_clearing_real_time"""

    def _check_market_clearing_real_time(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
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

    def test_market_clearing_real_time_latest(self):
        with api_vcr.use_cassette("test_market_clearing_real_time_latest.yaml"):
            df = self.iso.get_market_clearing_real_time(date="latest")

        self._check_market_clearing_real_time(df)

    def test_market_clearing_real_time_date_range(self):
        start = (self.local_now() - pd.Timedelta(days=5)).normalize()
        end = start + pd.DateOffset(days=3)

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

    def test_market_clearing_day_ahead_latest(self):
        with api_vcr.use_cassette("test_market_clearing_day_ahead_latest.yaml"):
            df = self.iso.get_market_clearing_day_ahead(date="latest")

        self._check_market_clearing_day_ahead(df)

    def test_market_clearing_day_ahead_date_range(self):
        start = (self.local_now() - pd.Timedelta(days=5)).normalize()
        end = start + pd.DateOffset(days=3)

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

    def test_get_binding_constraints_day_ahead_latest(self):
        with api_vcr.use_cassette(
            "test_get_binding_constraints_day_ahead_latest.yaml",
        ):
            df = self.iso.get_binding_constraints_day_ahead_hourly(date="latest")

        self._check_binding_constraints_day_ahead(df)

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

    def test_get_binding_constraints_real_time_latest(self):
        with api_vcr.use_cassette(
            "test_get_binding_constraints_real_time_latest.yaml",
        ):
            df = self.iso.get_binding_constraints_real_time_5_min(date="latest")

        self._check_binding_constraints_real_time(df)

    def test_get_binding_constraints_real_time_historical_date_range(self):
        three_days_ago = self.local_start_of_today() - pd.DateOffset(days=3)
        three_days_ago_0215 = three_days_ago + pd.DateOffset(hours=2, minutes=15)

        cassette_name = f"test_get_binding_constraints_real_time_{three_days_ago.strftime('%Y%m%d_%H%M')}_to_{three_days_ago_0215.strftime('%Y%m%d_%H%M')}.yaml"

        with api_vcr.use_cassette(cassette_name):
            df = self.iso.get_binding_constraints_real_time_5_min(
                date=three_days_ago,
                end=three_days_ago_0215,
            )

        self._check_binding_constraints_real_time(df)
        # Daily file is sliced to caller's [date, end) window
        assert df["Interval Start"].min() >= three_days_ago
        assert df["Interval Start"].max() < three_days_ago_0215

    def test_get_binding_constraints_real_time_5_min_range_includes_today(self):
        start_date = self.local_now() - pd.Timedelta(days=1)
        end_date = self.local_now()

        with api_vcr.use_cassette(
            f"test_get_binding_constraints_real_time_5_min_range_includes_today_{start_date.strftime('%Y%m%d')}_to_{end_date.strftime('%Y%m%d')}.yaml",
        ):
            df = self.iso.get_binding_constraints_real_time_5_min(
                date=start_date,
                end=end_date,
            )

        self._check_binding_constraints_real_time(df)
        assert df["Interval Start"].min() >= start_date
        assert df["Interval Start"].max() < end_date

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

    def test_get_interchange_real_time_latest(self):
        with api_vcr.use_cassette("test_get_interchange_real_time_latest.yaml"):
            df = self.iso.get_interchange_real_time("latest")

        self._check_interchange_real_time(df)

    def test_get_interchange_real_time_today(self):
        with api_vcr.use_cassette("test_get_interchange_real_time_today.yaml"):
            df = self.iso.get_interchange_real_time("today")

        self._check_interchange_real_time(df)

    def test_get_interchange_real_time_historical(self):
        with api_vcr.use_cassette(
            "test_get_interchange_real_time_historical.yaml",
        ):
            df = self.iso.get_interchange_real_time(
                pd.Timestamp("2025-01-01"),
            )

        self._check_interchange_real_time(df)
        # The Jan 2025 file starts Dec 31 UTC-6 due to GMT→Central conversion
        assert df["Time"].min().year >= 2024
        assert df["Time"].max().month == 1
        assert df["Time"].max().year == 2025

    def test_get_interchange_real_time_historical_range(self):
        with api_vcr.use_cassette(
            "test_get_interchange_real_time_historical_range.yaml",
        ):
            df = self.iso.get_interchange_real_time(
                date=pd.Timestamp("2025-01-01"),
                end=pd.Timestamp("2025-03-01"),
            )

        self._check_interchange_real_time(df)
        # Should span Jan and Feb 2025 (starts Dec 31 due to GMT→Central)
        assert df["Time"].min().year >= 2024
        assert df["Time"].max().month == 2
        assert df["Time"].max().year == 2025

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
    def _fake_tie_flow_csv(time_column="GMTTIME"):
        return pd.DataFrame(
            {
                time_column: ["2026-03-31T05:00:00Z", "2026-03-31T05:01:00Z"],
                "SPP_NSI": [100.0, 101.0],
                "SPP_NAI": [110.0, 111.0],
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
        with patch(
            "gridstatus.spp.pd.read_csv",
            return_value=self._fake_tie_flow_csv(),
        ) as mock_read_csv:
            df = self.iso.get_interchange_real_time(date)

        url = mock_read_csv.call_args[0][0]
        assert url.endswith(f"/historical-tie-flow?path=/{expected_filename}")
        self._check_interchange_real_time(df)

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

    def test_get_west_interchange_real_time_latest(self):
        with api_vcr.use_cassette(
            "test_get_west_interchange_real_time_latest.yaml",
        ):
            df = self.iso.get_west_interchange_real_time("latest")

        self._check_west_interchange_real_time(df)

    def test_get_west_interchange_real_time_today(self):
        with api_vcr.use_cassette(
            "test_get_west_interchange_real_time_today.yaml",
        ):
            df = self.iso.get_west_interchange_real_time("today")

        self._check_west_interchange_real_time(df)

    def test_get_west_interchange_real_time_historical(self):
        with api_vcr.use_cassette(
            "test_get_west_interchange_real_time_historical.yaml",
        ):
            df = self.iso.get_west_interchange_real_time(
                pd.Timestamp("2026-04-01"),
            )

        self._check_west_interchange_real_time(df)
        assert df["Time"].min().month >= 3
        assert df["Time"].max().month == 4
        assert df["Time"].max().year == 2026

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
