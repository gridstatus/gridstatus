import os
from types import SimpleNamespace

import pandas as pd
import pytest
import requests
import time_machine
from requests.exceptions import RequestException

from gridstatus.aeso.aeso import AESO
from gridstatus.aeso.aeso_constants import (
    ASSET_LIST_COLUMN_MAPPING,
    FUEL_MIX_COLUMN_MAPPING,
    RESERVES_COLUMN_MAPPING,
    SUPPLY_DEMAND_COLUMN_MAPPING,
)
from gridstatus.base import NoDataFoundException, NotSupported
from gridstatus.tests.base_test_iso import TestHelperMixin
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

api_vcr = setup_vcr(
    source="aeso",
    record_mode=RECORD_MODE,
)


def test_default_timezone_stays_on_utc_minus_six_after_november_2026():
    # Alberta stopped changing clocks on November 1, 2026
    for utc in ["2026-10-31 12:00", "2026-12-15 12:00"]:
        local = pd.Timestamp(utc, tz="UTC").tz_convert(AESO.default_timezone)
        assert local.utcoffset() == pd.Timedelta(hours=-6)


class TestAESO(TestHelperMixin):
    @classmethod
    def setup_class(cls):
        cls.iso = AESO(api_key=os.getenv("AESO_API_KEY"))

    @pytest.mark.parametrize(
        "method",
        [
            "get_daily_average_pool_price",
            "get_forecast_pool_price",
            "get_generator_outages_hourly",
            "get_load",
            "get_load_forecast",
            "get_pool_price",
            "get_system_marginal_price",
            "get_transmission_outages",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    def _check_supply_and_demand(self, df: pd.DataFrame) -> None:
        expected_columns = list(SUPPLY_DEMAND_COLUMN_MAPPING.values())
        for col in expected_columns:
            assert col in df.columns, f"Expected column {col} not found in DataFrame"

        assert df.dtypes["Time"] == f"datetime64[ns, {self.iso.default_timezone}]"

    def test_get_supply_and_demand(self):
        with api_vcr.use_cassette("test_get_supply_and_demand.yaml"):
            df = self.iso.get_supply_and_demand()
            self._check_supply_and_demand(df)

    def _check_fuel_mix(self, df: pd.DataFrame) -> None:
        expected_columns = list(FUEL_MIX_COLUMN_MAPPING.values())
        assert df.columns.tolist() == expected_columns
        assert df.dtypes["Time"] == f"datetime64[ns, {self.iso.default_timezone}]"

        numeric_cols = df.columns.drop("Time")
        for col in numeric_cols:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

    def test_get_fuel_mix(self):
        with api_vcr.use_cassette("test_get_fuel_mix.yaml"):
            df = self.iso.get_fuel_mix()
            self._check_fuel_mix(df)

    def _check_interchange(self, df: pd.DataFrame) -> None:
        expected_columns = [
            "Time",
            "Net Interchange Flow",
            "British Columbia Flow",
            "Montana Flow",
            "Saskatchewan Flow",
        ]
        assert df.columns.tolist() == expected_columns
        assert df.dtypes["Time"] == f"datetime64[ns, {self.iso.default_timezone}]"

        flow_columns = [col for col in df.columns if col != "Time"]
        for col in flow_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

        individual_flows = [
            col for col in flow_columns if col != "Net Interchange Flow"
        ]
        assert (df["Net Interchange Flow"] == df[individual_flows].sum(axis=1)).all(), (
            "Net Interchange Flow should be the sum of individual flows"
        )

    def test_get_interchange(self):
        with api_vcr.use_cassette("test_get_interchange.yaml"):
            df = self.iso.get_interchange()
            self._check_interchange(df)

    def _check_reserves(self, df: pd.DataFrame) -> None:
        expected_columns = list(RESERVES_COLUMN_MAPPING.values())
        assert df.columns.tolist() == expected_columns

        assert df.dtypes["Time"] == f"datetime64[ns, {self.iso.default_timezone}]"

    def test_get_reserves(self):
        with api_vcr.use_cassette("test_get_reserves.yaml"):
            df = self.iso.get_reserves()
            self._check_reserves(df)

    def _check_asset_list(self, df: pd.DataFrame) -> None:
        expected_columns = list(ASSET_LIST_COLUMN_MAPPING.values())
        for col in expected_columns:
            assert col in df.columns, f"Expected column {col} not found in DataFrame"

        assert df["Asset ID"].dtype == "object"
        assert df["Asset Name"].dtype == "object"
        assert df["Asset Type"].dtype == "object"
        assert df["Operating Status"].dtype == "object"
        assert df["Pool Participant ID"].dtype == "object"
        assert df["Pool Participant Name"].dtype == "object"
        assert df["Net To Grid Asset Flag"].dtype == "object"
        assert df["Asset Include Storage Flag"].dtype == "object"

    def test_get_asset_list(self):
        with api_vcr.use_cassette("test_get_asset_list.yaml"):
            df = self.iso.get_asset_list()
            self._check_asset_list(df)

    def test_get_asset_list_empty(self):
        with api_vcr.use_cassette("test_get_asset_list_empty.yaml"):
            df = self.iso.get_asset_list(asset_id="NONEXISTENT")
            self._check_asset_list(df)
            assert len(df) == 0

    def _check_pool_price(self, df: pd.DataFrame) -> None:
        """Check pool price DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Pool Price",
            "Rolling 30 Day Average Pool Price",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert pd.api.types.is_numeric_dtype(df["Pool Price"])
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def _check_forecast_pool_price(self, df: pd.DataFrame) -> None:
        """Check forecast pool price DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Forecast Pool Price",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Publish Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert pd.api.types.is_numeric_dtype(df["Forecast Pool Price"])
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        request_time = pd.Timestamp.now(tz=self.iso.default_timezone)
        for _, row in df.iterrows():
            if row["Interval Start"] > request_time:
                # For future intervals: use request time floored to 5 minutes
                assert row["Publish Time"] == request_time.floor("5min")
            else:
                # For past/current intervals: use 5 minutes before interval start
                assert row["Publish Time"] == row["Interval Start"] - pd.Timedelta(
                    minutes=5,
                )

    @pytest.mark.parametrize(
        "start_date,end_date,expected_hours",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
                96,
            ),
        ],
    )
    def test_get_pool_price_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_hours: int,
    ) -> None:
        """Test getting historical pool price data."""
        with api_vcr.use_cassette(
            f"test_get_pool_price_historical_range_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_pool_price(
                date=start_date,
                end=end_date,
            )
            self._check_pool_price(df)
            assert len(df) == expected_hours

    def freeze_time(self):
        """Stop the clock, because publish times are derived from the request time."""
        return time_machine.travel(
            pd.Timestamp.now(tz=self.iso.default_timezone),
            tick=False,
        )

    @pytest.mark.parametrize(
        "start_date,end_date,expected_hours",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
                96,
            ),
        ],
    )
    def test_get_forecast_pool_price_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_hours: int,
    ) -> None:
        """Test getting historical forecast pool price data."""
        with api_vcr.use_cassette(
            f"test_get_forecast_pool_price_historical_range_{start_date.date()}_{end_date.date()}.yaml",
        ):
            df = self.iso.get_forecast_pool_price(
                date=start_date,
                end=end_date,
            )
            self._check_forecast_pool_price(df)
            assert len(df) == expected_hours

    def _check_system_marginal_price(self, df: pd.DataFrame) -> None:
        """Check system marginal price DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "System Marginal Price",
            "Volume",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert pd.api.types.is_numeric_dtype(df["System Marginal Price"])
        assert pd.api.types.is_numeric_dtype(df["Volume"])

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=1)
        ).all()
        assert df["Interval Start"].is_monotonic_increasing
        assert df["Interval End"].is_monotonic_increasing
        assert not df["System Marginal Price"].isna().any()
        assert not df["Volume"].isna().any()

    @pytest.mark.parametrize(
        "start_date,end_date,expected_minutes",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-01 01:00"),
                60,
            ),
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-03"),
                2880,
            ),
        ],
    )
    def test_get_system_marginal_price_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_minutes: int,
    ) -> None:
        """Test getting historical system marginal price data."""
        with api_vcr.use_cassette(
            f"test_get_system_marginal_price_historical_range_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            start_date = start_date.tz_localize(self.iso.default_timezone)
            end_date = end_date.tz_localize(self.iso.default_timezone)
            df = self.iso.get_system_marginal_price(
                date=start_date,
                end=end_date,
            )
            self._check_system_marginal_price(df)
            assert len(df) == expected_minutes
            assert df["Interval Start"].min() == start_date
            assert df["Interval End"].max() == end_date

    def _check_load(self, df: pd.DataFrame) -> None:
        """Check load DataFrame structure and types."""
        expected_columns = ["Interval Start", "Interval End", "Load"]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert pd.api.types.is_numeric_dtype(df["Load"])
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def _check_load_forecast(self, df: pd.DataFrame) -> None:
        """Check load forecast DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Load",
            "Load Forecast",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Publish Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert pd.api.types.is_numeric_dtype(df["Load"])
        assert pd.api.types.is_numeric_dtype(df["Load Forecast"])
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        current_time = pd.Timestamp.now(tz=self.iso.default_timezone)
        today_7am = current_time.floor("D") + pd.Timedelta(hours=7)

        for _, row in df.iterrows():
            if row["Interval Start"] > current_time:
                expected_publish = (
                    today_7am
                    if current_time >= today_7am
                    else today_7am - pd.Timedelta(days=1)
                )
                assert row["Publish Time"] == expected_publish
            else:
                # Historical intervals should have 7am on their day or previous day
                interval_day_7am = row["Interval Start"].floor("D") + pd.Timedelta(
                    hours=7,
                )
                expected_publish = (
                    interval_day_7am
                    if row["Interval Start"] >= interval_day_7am
                    else interval_day_7am - pd.Timedelta(days=1)
                )
                assert row["Publish Time"] == expected_publish

    @pytest.mark.parametrize(
        "start_date,end_date,expected_hours",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
                96,
            ),
        ],
    )
    def test_get_load_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_hours: int,
    ) -> None:
        """Test getting historical load data."""
        with api_vcr.use_cassette(
            f"test_get_load_historical_range_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load(
                date=start_date,
                end=end_date,
            )
            self._check_load(df)
            assert len(df) == expected_hours

    @pytest.mark.parametrize(
        "start_date,end_date,expected_hours",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
                96,
            ),
        ],
    )
    def test_get_load_forecast_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_hours: int,
    ) -> None:
        """Test getting historical load forecast data."""
        with api_vcr.use_cassette(
            f"test_get_load_forecast_historical_range_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast(
                date=start_date,
                end=end_date,
            )
            self._check_load_forecast(df)
            assert len(df) == expected_hours

    def test_get_load_forecast_future_publish_times(self):
        """Test that future intervals have correct publish times."""
        with (
            api_vcr.use_cassette("test_get_load_forecast_future_publish_times.yaml"),
            self.freeze_time(),
        ):
            future_date = pd.Timestamp.now(tz=self.iso.default_timezone) + pd.Timedelta(
                days=1,
            )
            df = self.iso.get_load_forecast(date=future_date)

            current_time = pd.Timestamp.now(tz=self.iso.default_timezone)
            today_7am = current_time.floor("D") + pd.Timedelta(hours=7)
            expected_publish = (
                today_7am
                if current_time >= today_7am
                else today_7am - pd.Timedelta(days=1)
            )

            assert (df["Publish Time"] == expected_publish).all()

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
            ),
        ],
    )
    def test_get_load_forecast_historical_publish_times(
        self,
        date: pd.Timestamp,
        end: pd.Timestamp,
    ):
        """Test that historical intervals have correct publish times."""
        with api_vcr.use_cassette(
            "test_get_load_forecast_historical_publish_times.yaml",
        ):
            df = self.iso.get_load_forecast(date=date, end=end)

            for _, row in df.iterrows():
                interval_day_7am = row["Interval Start"].floor("D") + pd.Timedelta(
                    hours=7,
                )
                expected_publish = (
                    interval_day_7am
                    if row["Interval Start"] >= interval_day_7am
                    else interval_day_7am - pd.Timedelta(days=1)
                )
                assert row["Publish Time"] == expected_publish

    def _check_unit_status(self, df: pd.DataFrame) -> None:
        """Check unit status DataFrame structure and types."""
        expected_columns = [
            "Time",
            "Asset",
            "Fuel Type",
            "Sub Fuel Type",
            "Maximum Capability",
            "Net Generation",
            "Dispatched Contingency Reserve",
        ]
        assert df.columns.tolist() == expected_columns
        assert df.dtypes["Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        assert df["Asset"].dtype == "object"
        assert df["Fuel Type"].dtype == "object"
        assert df["Sub Fuel Type"].dtype == "object"

        numeric_columns = [
            "Maximum Capability",
            "Net Generation",
            "Dispatched Contingency Reserve",
        ]
        for col in numeric_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

    def test_get_unit_status(self):
        """Test getting current unit status data."""
        with api_vcr.use_cassette("test_get_unit_status.yaml"):
            df = self.iso.get_unit_status(date="latest")
            self._check_unit_status(df)
            assert len(df) > 0

    def _check_generator_outages_hourly(self, df: pd.DataFrame) -> None:
        """Check generator outages DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Total Outage",
            "Simple Cycle",
            "Combined Cycle",
            "Cogeneration",
            "Gas Fired Steam",
            "Coal",
            "Hydro",
            "Wind",
            "Solar",
            "Energy Storage",
            "Biomass and Other",
            "Mothball Outage",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Publish Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        numeric_columns = [
            col
            for col in df.columns
            if col not in ["Interval Start", "Interval End", "Publish Time"]
        ]
        for col in numeric_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

        # NB: Total Outage should be sum of all numeric columns except Mothball Outage and Total Outage
        outage_columns = [
            col
            for col in numeric_columns
            if col not in ["Mothball Outage", "Total Outage"]
        ]
        assert (df["Total Outage"] == df[outage_columns].sum(axis=1)).all()

    @pytest.mark.parametrize(
        "start_date,end_date",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
            ),
        ],
    )
    def test_get_generator_outages_hourly_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
    ) -> None:
        """Test getting historical generator outages data."""
        with api_vcr.use_cassette(
            f"test_get_generator_outages_hourly_historical_range_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_generator_outages_hourly(
                date=start_date,
                end=end_date,
            )
            self._check_generator_outages_hourly(df)
            assert df["Interval Start"].min() >= start_date.tz_localize(
                self.iso.default_timezone,
            )
            assert df["Interval Start"].max() <= end_date.tz_localize(
                self.iso.default_timezone,
            )

    def _check_transmission_outages(self, df: pd.DataFrame) -> None:
        """Check transmission outages DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Transmission Owner",
            "Type",
            "Element",
            "Scheduled Activity",
            "Date Time Comments",
            "Interconnection",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Publish Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        string_columns = [
            "Transmission Owner",
            "Type",
            "Element",
            "Scheduled Activity",
            "Date Time Comments",
            "Interconnection",
        ]
        for col in string_columns:
            assert df[col].dtype == "object", (
                f"Column {col} should be object/string type"
            )

        assert (df["Interval End"] >= df["Interval Start"]).all()

    def test_get_transmission_outages_historical_range(self) -> None:
        """Test getting historical transmission outages data."""
        # Recent dates keep the walk back through previous versions short
        start_date = self._days_ago(35)
        end_date = self._days_ago(14)
        with api_vcr.use_cassette(
            f"test_get_transmission_outages_historical_range_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transmission_outages(
                date=start_date,
                end=end_date,
            )
            self._check_transmission_outages(df)
            assert df["Publish Time"].nunique() > 1
            assert df["Publish Time"].min().date() >= start_date.date()
            assert df["Publish Time"].max().date() <= end_date.date()

    def test_get_transmission_outages_single_date(self) -> None:
        """Test getting transmission outages for a single date (most recent file before target date)."""
        # AESO does not publish on Sundays, so an earlier file must be returned
        target_date = self._days_ago(14)
        target_date -= pd.Timedelta(days=(target_date.dayofweek + 1) % 7)
        with api_vcr.use_cassette(
            f"test_get_transmission_outages_single_date_{target_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transmission_outages(date=target_date)
            self._check_transmission_outages(df)
            assert len(df) > 0
            assert df["Publish Time"].nunique() == 1
            publish_time = df["Publish Time"].iloc[0]
            assert publish_time.date() < target_date.date(), (
                f"Publish time {publish_time.date()} should be before target date {target_date.date()}"
            )

    def _days_ago(self, days: int) -> pd.Timestamp:
        today = pd.Timestamp.now(tz=self.iso.default_timezone).tz_localize(None)
        return today.normalize() - pd.Timedelta(days=days)

    def _check_wind_solar_forecast(self, df: pd.DataFrame, forecast_type: str) -> None:
        """Check wind/solar forecast DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Minimum Generation Forecast",
            "Most Likely Generation Forecast",
            "Maximum Generation Forecast",
            f"Total {forecast_type.capitalize()} Capacity",
            "Minimum Generation Percentage",
            "Most Likely Generation Percentage",
            "Maximum Generation Percentage",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Publish Time"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )

        numeric_columns = [
            "Minimum Generation Forecast",
            "Most Likely Generation Forecast",
            "Maximum Generation Forecast",
            f"Total {forecast_type.capitalize()} Capacity",
            "Minimum Generation Percentage",
            "Most Likely Generation Percentage",
            "Maximum Generation Percentage",
        ]
        for col in numeric_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

        assert df["Interval Start"].is_monotonic_increasing
        assert (df["Interval End"] > df["Interval Start"]).all()

    def test_get_wind_forecast_12_hour_latest(self):
        """Test getting latest 12-hour wind forecast data."""
        with api_vcr.use_cassette("test_get_wind_forecast_12_hour_latest.yaml"):
            df = self.iso.get_wind_forecast_12_hour(date="latest")
            self._check_wind_solar_forecast(df, "wind")
            assert len(df) > 0

    def test_get_wind_forecast_7_day_latest(self):
        """Test getting latest 7-day wind forecast data."""
        with api_vcr.use_cassette("test_get_wind_forecast_7_day_latest.yaml"):
            df = self.iso.get_wind_forecast_7_day(date="latest")
            self._check_wind_solar_forecast(df, "wind")
            assert len(df) > 0

    def test_get_solar_forecast_12_hour_latest(self):
        """Test getting latest 12-hour solar forecast data."""
        with api_vcr.use_cassette("test_get_solar_forecast_12_hour_latest.yaml"):
            df = self.iso.get_solar_forecast_12_hour(date="latest")
            self._check_wind_solar_forecast(df, "solar")
            assert len(df) > 0

    def test_get_solar_forecast_7_day_latest(self):
        """Test getting latest 7-day solar forecast data."""
        with api_vcr.use_cassette("test_get_solar_forecast_7_day_latest.yaml"):
            df = self.iso.get_solar_forecast_7_day(date="latest")
            self._check_wind_solar_forecast(df, "solar")
            assert len(df) > 0

    def test_get_wind_forecast_12_hour_historical(self):
        """Test that historical 12-hour wind forecast raises NotSupported."""
        from gridstatus.base import NotSupported

        with pytest.raises(
            NotSupported,
            match="Historical data is not supported for 12-hour wind forecasts",
        ):
            self.iso.get_wind_forecast_12_hour(date="2024-01-01")

    @pytest.mark.parametrize(
        "start_date,end_date",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-03"),
            ),
        ],
    )
    def test_get_wind_forecast_7_day_historical(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
    ) -> None:
        """Test getting historical 7-day wind forecast data."""
        with api_vcr.use_cassette(
            f"test_get_wind_forecast_7_day_historical_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_forecast_7_day(
                date=start_date,
                end=end_date,
            )
            self._check_wind_solar_forecast(df, "wind")
            assert len(df) > 0
            assert df["Interval Start"].min().date() >= start_date.date()
            assert df["Interval Start"].max().date() <= end_date.date()

    def test_get_wind_forecast_7_day_out_of_range(self):
        """Test that out-of-range dates for 7-day wind forecast raise NotSupported."""

        with pytest.raises(
            NotSupported,
            match="Historical wind forecast data is only available from 2023-03-01 to 2025-04-01",
        ):
            self.iso.get_wind_forecast_7_day(date="2022-01-01")

    def test_get_solar_forecast_12_hour_historical(self):
        """Test that historical 12-hour solar forecast raises NotSupported."""
        from gridstatus.base import NotSupported

        with pytest.raises(
            NotSupported,
            match="Historical data is not supported for 12-hour solar forecasts",
        ):
            self.iso.get_solar_forecast_12_hour(date="2024-01-01")

    @pytest.mark.parametrize(
        "start_date,end_date",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-03"),
            ),
        ],
    )
    def test_get_solar_forecast_7_day_historical(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
    ) -> None:
        """Test getting historical 7-day solar forecast data."""
        with api_vcr.use_cassette(
            f"test_get_solar_forecast_7_day_historical_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_forecast_7_day(
                date=start_date,
                end=end_date,
            )
            self._check_wind_solar_forecast(df, "solar")
            assert len(df) > 0
            assert df["Interval Start"].min().date() >= start_date.date()
            assert df["Interval Start"].max().date() <= end_date.date()

    def test_get_solar_forecast_7_day_out_of_range(self):
        """Test that out-of-range dates for 7-day solar forecast raise NotSupported."""

        with pytest.raises(
            NotSupported,
            match="Historical solar forecast data is only available from 2023-03-01 to 2025-04-01",
        ):
            self.iso.get_solar_forecast_7_day(date="2022-01-01")

    def _check_daily_average_pool_price(self, df: pd.DataFrame) -> None:
        """Check daily average pool price DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Daily Average",
            "Daily On Peak Average",
            "Daily Off Peak Average",
            "30 Day Average",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )

        # A day is 23 or 25 hours long when the clocks change
        assert (
            df["Interval End"].dt.tz_localize(None)
            - df["Interval Start"].dt.tz_localize(None)
            == pd.Timedelta(days=1)
        ).all()

        price_columns = [
            "Daily Average",
            "Daily On Peak Average",
            "Daily Off Peak Average",
            "30 Day Average",
        ]
        for col in price_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

    def test_get_daily_average_pool_price_before_on_peak_hours(self, monkeypatch):
        """AESO lists hours without a price until they are over, so there are no on-peak
        prices before 8 AM."""
        make_request = self.iso._make_request

        def answer_as_at_3_am(endpoint):
            answer = make_request(endpoint)
            for hour in answer["return"]["Pool Price Report"][3:]:
                hour.update(pool_price="", rolling_30day_avg="")
            return answer

        yesterday = self.local_start_of_today() - pd.DateOffset(days=1)
        hourly = self.iso.get_pool_price(yesterday)
        monkeypatch.setattr(self.iso, "_make_request", answer_as_at_3_am)
        df = self.iso.get_daily_average_pool_price(yesterday)

        self._check_daily_average_pool_price(df)
        assert df["Interval Start"].tolist() == [yesterday]
        average = round(hourly["Pool Price"].iloc[:3].mean(), 2)
        assert df["Daily Average"].tolist() == [average]
        assert df["Daily Off Peak Average"].tolist() == [average]
        assert df["Daily On Peak Average"].isna().all()

    @pytest.mark.parametrize(
        "start_date,end_date,expected_days",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-04"),
                4,
            ),
        ],
    )
    def test_get_daily_average_pool_price_historical_range(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
        expected_days: int,
    ) -> None:
        """Test getting historical daily average pool price data."""
        with api_vcr.use_cassette(
            f"test_get_daily_average_pool_price_historical_range_{start_date.date()}_{end_date.date()}.yaml",
        ):
            df = self.iso.get_daily_average_pool_price(date=start_date, end=end_date)
            self._check_daily_average_pool_price(df)
            assert len(df) == expected_days

    @pytest.mark.parametrize("method", ["get_pool_price", "get_system_marginal_price"])
    def test_unpublished_day_raises_no_data_found(self, method):
        with pytest.raises(NoDataFoundException):
            getattr(self.iso, method)(
                date=self.local_start_of_today() + pd.DateOffset(days=2),
            )

    def _check_wind_solar(self, df: pd.DataFrame, generation_type: str) -> None:
        """Check wind/solar actual generation DataFrame structure and types."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Actual Generation",
            f"Total {generation_type.capitalize()} Capacity",
        ]
        assert df.columns.tolist() == expected_columns
        assert (
            df.dtypes["Interval Start"]
            == f"datetime64[ns, {self.iso.default_timezone}]"
        )
        assert (
            df.dtypes["Interval End"] == f"datetime64[ns, {self.iso.default_timezone}]"
        )

        numeric_columns = [
            "Actual Generation",
            f"Total {generation_type.capitalize()} Capacity",
        ]
        for col in numeric_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

        assert df["Interval Start"].is_monotonic_increasing
        assert (df["Interval End"] > df["Interval Start"]).all()

    def test_get_wind_10_min_latest(self):
        """Test getting latest wind generation data."""
        with api_vcr.use_cassette("test_get_wind_10_min_latest.yaml"):
            df = self.iso.get_wind_10_min(date="latest")
            self._check_wind_solar(df, "wind")
            assert len(df) > 0

    def test_get_solar_10_min_latest(self):
        """Test getting latest solar generation data."""
        with api_vcr.use_cassette("test_get_solar_10_min_latest.yaml"):
            df = self.iso.get_solar_10_min(date="latest")
            self._check_wind_solar(df, "solar")
            assert len(df) > 0

    def test_get_wind_hourly_latest(self):
        """Test getting latest hourly wind generation data."""
        with api_vcr.use_cassette("test_get_wind_hourly_latest.yaml"):
            df = self.iso.get_wind_hourly(date="latest")
            self._check_wind_solar(df, "wind")
            assert len(df) > 0

    @pytest.mark.parametrize(
        "start_date,end_date",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-03"),
            ),
        ],
    )
    def test_get_wind_hourly_historical(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
    ) -> None:
        """Test getting historical wind generation data."""
        with api_vcr.use_cassette(
            f"test_get_wind_hourly_historical_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_hourly(
                date=start_date,
                end=end_date,
            )
            self._check_wind_solar(df, "wind")
            assert len(df) > 0
            assert df["Interval Start"].min().date() >= start_date.date()
            assert df["Interval Start"].max().date() <= end_date.date()

    def test_get_solar_hourly_latest(self):
        """Test getting latest hourly solar generation data."""
        with api_vcr.use_cassette("test_get_solar_hourly_latest.yaml"):
            df = self.iso.get_solar_hourly(date="latest")
            self._check_wind_solar(df, "solar")
            assert len(df) > 0

    @pytest.mark.parametrize(
        "start_date,end_date",
        [
            (
                pd.Timestamp("2024-01-01"),
                pd.Timestamp("2024-01-03"),
            ),
        ],
    )
    def test_get_solar_hourly_historical(
        self,
        start_date: pd.Timestamp,
        end_date: pd.Timestamp,
    ) -> None:
        """Test getting historical solar generation data."""
        with api_vcr.use_cassette(
            f"test_get_solar_hourly_historical_{start_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_hourly(
                date=start_date,
                end=end_date,
            )
            self._check_wind_solar(df, "solar")
            assert len(df) > 0
            assert df["Interval Start"].min().date() >= start_date.date()
            assert df["Interval Start"].max().date() <= end_date.date()


class _StopFetch(Exception):
    pass


@pytest.mark.parametrize(
    "fetch",
    [
        pytest.param(
            lambda iso: iso.get_transmission_outages(date="2026-01-01"),
            id="transmission_outages_historical",
        ),
        pytest.param(
            lambda iso: iso._get_wind_solar_forecast_latest_data(
                "wind",
                "shortterm",
                date="latest",
            ),
            id="wind_solar_forecast_latest",
        ),
        pytest.param(
            lambda iso: iso._get_wind_solar_forecast_historical_data(
                "wind",
                date="2024-01-01",
            ),
            id="wind_solar_forecast_historical",
        ),
        pytest.param(
            lambda iso: iso._get_wind_solar_actual_latest_data("wind"),
            id="wind_solar_actual_latest",
        ),
        pytest.param(
            lambda iso: iso._get_wind_solar_actual_historical_data(
                "wind",
                date="2024-01-01",
            ),
            id="wind_solar_actual_historical",
        ),
    ],
)
def test_public_report_fetches_use_request_timeout(fetch, monkeypatch) -> None:
    """Every ets.aeso.ca / aeso.ca file fetch must be bounded by REQUEST_TIMEOUT.

    An unbounded fetch that stalls holds the AESO worker loop until gs-etl's
    own time limit kills it, which delays every other AESO dataset.
    """
    calls: list[dict] = []

    def fake_get(url, **kwargs):
        calls.append({"url": url, **kwargs})
        raise _StopFetch(url)

    def unbounded_urlopen(*args, **kwargs):
        raise AssertionError("fetched through urllib without a timeout")

    monkeypatch.setattr("gridstatus.aeso.aeso.requests.get", fake_get)
    monkeypatch.setattr("urllib.request.urlopen", unbounded_urlopen)

    with pytest.raises((_StopFetch, RequestException, ValueError)):
        fetch(AESO(api_key="unused"))

    assert calls, "no request went through requests.get"
    assert all(call.get("timeout") == AESO.REQUEST_TIMEOUT for call in calls)


def test_transmission_outages_walks_past_one_hundred_versions(monkeypatch) -> None:
    """Older dates sit more than 100 previous versions behind the latest report."""
    newest = pd.Timestamp("2026-01-01")
    versions = 150

    def fake_get(url):
        number = int(url.rsplit("_", 1)[-1]) if "version_" in url else 0
        published = newest - pd.Timedelta(days=number)
        previous = (
            f'<a href="archives/version_{number + 1}">Previous Version</a>'
            if number < versions
            else ""
        )
        return SimpleNamespace(
            text=f'<a href="csvData/_{published:%Y-%m-%d}_12-00-00.csv">CSV</a>{previous}',
        )

    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_get", fake_get)
    monkeypatch.setattr(
        iso,
        "_read_csv",
        lambda url, **kwargs: pd.DataFrame(
            {
                "From": ["01-Jan-26 00:00"],
                "To": ["02-Jan-26 00:00"],
                "Owner": ["owner"],
                "Type": ["type"],
                "Element": ["element"],
                "Scheduled Activity": ["activity"],
                "Date/Time Comments": ["comment"],
                "Interconnection": ["interconnection"],
            },
        ),
    )
    target = newest - pd.Timedelta(days=versions - 1)

    df = iso.get_transmission_outages(date=target)

    assert df["Publish Time"].dt.date.tolist() == [target.date()]


@pytest.mark.parametrize("failing_step", ["older_report_page", "report_file"])
def test_transmission_outages_raise_when_a_report_cannot_be_read(
    monkeypatch,
    failing_step,
) -> None:
    newest = pd.Timestamp("2026-01-03")

    def fake_get(url):
        number = int(url.rsplit("_", 1)[-1]) if "version_" in url else 0
        if failing_step == "older_report_page" and number == 1:
            raise requests.exceptions.ConnectionError("Connection reset by peer")
        published = newest - pd.Timedelta(days=number)
        return SimpleNamespace(
            text=(
                f'<a href="csvData/_{published:%Y-%m-%d}_12-00-00.csv">CSV</a>'
                f'<a href="archives/version_{number + 1}">Previous Version</a>'
            ),
        )

    def fake_read_csv(url, **kwargs):
        if failing_step == "report_file" and "2026-01-02" in url:
            raise requests.exceptions.ConnectionError("Connection reset by peer")
        return pd.DataFrame(
            {
                "From": ["01-Jan-26 00:00"],
                "To": ["02-Jan-26 00:00"],
                "Owner": ["owner"],
                "Type": ["type"],
                "Element": ["element"],
                "Scheduled Activity": ["activity"],
                "Date/Time Comments": ["comment"],
                "Interconnection": ["interconnection"],
            },
        )

    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_get", fake_get)
    monkeypatch.setattr(iso, "_read_csv", fake_read_csv)

    # The report of January 3 alone would pass the two older reports off as missing
    with pytest.raises(requests.exceptions.ConnectionError):
        iso.get_transmission_outages(date="2026-01-01", end="2026-01-03")


@pytest.mark.parametrize("method", ["get_load", "get_load_forecast"])
def test_load_without_data_raises_no_data_found(method, monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_make_request",
        lambda endpoint: {"return": {"Actual Forecast Report": []}},
    )

    with pytest.raises(NoDataFoundException):
        getattr(iso, method)("2027-03-20")


@pytest.mark.parametrize("day, hours", [("2025-03-09", 23), ("2025-11-02", 25)])
def test_load_forecast_publish_time_is_7am_on_clock_change_days(
    day,
    hours,
    monkeypatch,
) -> None:
    intervals = pd.date_range(day, periods=hours, freq="h", tz=AESO.default_timezone)
    report = [
        {
            "begin_datetime_utc": interval.tz_convert("UTC").strftime("%Y-%m-%d %H:%M"),
            "alberta_internal_load": "9000",
            "forecast_alberta_internal_load": "9100",
        }
        for interval in intervals
    ]
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_make_request",
        lambda endpoint: {"return": {"Actual Forecast Report": report}},
    )

    df = iso.get_load_forecast(day)

    assert set(df["Publish Time"].dt.strftime("%H:%M")) == {"07:00"}
    published_same_day = df["Publish Time"].dt.date == pd.Timestamp(day).date()
    assert (published_same_day == (df["Interval Start"].dt.hour >= 7)).all()


def _system_marginal_price_client(
    prices: list[tuple[str, str, str]],
    monkeypatch,
) -> AESO:
    """Client whose API returns (begin in UTC, end in UTC, price) rows."""
    report = [
        {
            "begin_datetime_utc": begin,
            "end_datetime_utc": end,
            "system_marginal_price": price,
            "volume": "10",
        }
        for begin, end, price in prices
    ]
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_make_request",
        lambda endpoint: {"return": {"System Marginal Price Report": report}},
    )
    return iso


def test_system_marginal_price_stops_at_current_minute(monkeypatch) -> None:
    iso = _system_marginal_price_client(
        [
            ("2026-12-15 06:00", "2026-12-15 08:00", "20.5"),
            ("2026-12-15 08:00", "2026-12-16 05:59", "18.42"),
        ],
        monkeypatch,
    )

    with time_machine.travel("2026-12-15T14:38:30Z", tick=False):
        df = iso.get_system_marginal_price("2026-12-15", end="2026-12-16")

    assert df["Interval Start"].min() == pd.Timestamp("2026-12-15 06:00", tz="UTC")
    assert df["Interval End"].max() == pd.Timestamp("2026-12-15 14:38", tz="UTC")


def test_system_marginal_price_starts_at_requested_time(monkeypatch) -> None:
    iso = _system_marginal_price_client(
        [
            ("2024-01-10 07:00", "2024-01-10 12:30", "20.5"),
            ("2024-01-10 12:30", "2024-01-11 06:59", "18.42"),
        ],
        monkeypatch,
    )

    df = iso.get_system_marginal_price("2024-01-10 05:00", end="2024-01-10 07:00")

    assert len(df) == 120
    assert df["Interval Start"].min() == pd.Timestamp("2024-01-10 12:00", tz="UTC")
    assert df["System Marginal Price"].tolist() == [20.5] * 30 + [18.42] * 90


def test_pool_price_rolling_average_is_numeric(monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_make_request",
        lambda endpoint: {
            "return": {
                "Pool Price Report": [
                    {
                        "begin_datetime_utc": "2024-01-10 07:00",
                        "pool_price": "31.09",
                        "forecast_pool_price": "30.00",
                        "rolling_30day_avg": "56.12",
                    },
                ],
            },
        },
    )

    df = iso.get_pool_price("2024-01-10")

    assert df["Rolling 30 Day Average Pool Price"].dtype == "float64"
    assert df["Rolling 30 Day Average Pool Price"].tolist() == [56.12]


def _historical_wind_file(url: str, **kwargs) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "FORECAST_DATE_MPT": ["1/9/2024 23:00", "1/10/2024", "1/10/2024 1:00"]
            + ["1/11/2024"],
            "WIND_MIN": ["900.5", "1,000.25", "800", "700"],
            "WIND_OPT": ["1,900.5", "2,000", "1,800", "1,700"],
            "WIND_MAX": ["2,900.5", "3,000", "2,800", "2,700"],
            "WIND_MCR": ["4,000", "4,000", "4,000", "4,000"],
            "WIND_ACTUAL": ["999.93", "4,180.12", " -   ", "950"],
        },
    )


def test_wind_hourly_historical_reads_thousands_separators(monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_read_csv", _historical_wind_file)

    df = iso.get_wind_hourly("2024-01-10", end="2024-01-11")

    assert df["Actual Generation"].iloc[0] == 4180.12
    assert pd.isna(df["Actual Generation"].iloc[1])
    assert (df["Total Wind Capacity"] == 4000).all()


def test_wind_forecast_historical_reads_thousands_separators(monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_read_csv", _historical_wind_file)

    df = iso.get_wind_forecast_7_day("2024-01-10", end="2024-01-11")

    assert df["Minimum Generation Forecast"].iloc[0] == 1000.25
    assert df["Most Likely Generation Percentage"].iloc[0] == 50


@pytest.mark.parametrize("method", ["get_wind_hourly", "get_wind_forecast_7_day"])
def test_wind_historical_range_excludes_end(method, monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_read_csv", _historical_wind_file)

    df = getattr(iso, method)("2024-01-10", end="2024-01-11")

    assert df["Interval Start"].dt.strftime("%Y-%m-%d %H:%M").tolist() == [
        "2024-01-10 00:00",
        "2024-01-10 01:00",
    ]


@pytest.mark.parametrize(
    "method",
    ["get_wind_hourly", "get_wind_forecast_7_day"],
)
def test_wind_historical_single_date_is_one_day(method, monkeypatch) -> None:
    """The file holds two years, and a single date used to return all that follow."""
    hours = pd.date_range("2024-01-14", "2024-01-17", freq="h", inclusive="left")
    history = pd.DataFrame(
        {
            "FORECAST_DATE_MPT": hours.strftime("%Y-%m-%d %H:%M"),
            "WIND_MIN": 100,
            "WIND_OPT": 200,
            "WIND_MAX": 300,
            "WIND_ACTUAL": 210,
            "WIND_MCR": 4500,
        },
    )
    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_read_csv", lambda url: history.copy())

    df = getattr(iso, method)("2024-01-15")

    assert df["Interval Start"].tolist() == (
        pd.date_range(
            "2024-01-15",
            periods=24,
            freq="h",
            tz=AESO.default_timezone,
        ).tolist()
    )
    with pytest.raises(NoDataFoundException):
        getattr(iso, method)("2024-01-17")


@pytest.mark.parametrize("fuel", ["wind", "solar"])
@pytest.mark.parametrize(
    "product",
    ["forecast_12_hour", "forecast_7_day", "hourly", "10_min"],
)
def test_wind_solar_unsupported_range_raises_not_supported(fuel, product) -> None:
    with pytest.raises(NotSupported):
        getattr(AESO(api_key="test"), f"get_{fuel}_{product}")(
            "2025-06-01",
            end="2025-06-03",
        )


def _outage_api(requested_ranges: list) -> object:
    """Answers as the outage API does: the end day is left out, and more than 31 days
    is an error."""

    def answer(endpoint):
        query = dict(part.split("=") for part in endpoint.split("?")[1].split("&"))
        start, end = pd.Timestamp(query["startDate"]), pd.Timestamp(query["endDate"])
        requested_ranges.append((query["startDate"], query["endDate"]))
        if end <= start or end - start > pd.Timedelta(days=31):
            raise ValueError("400 Client Error: Bad Request")
        hours = pd.date_range(
            start,
            end,
            freq="h",
            inclusive="left",
            tz=AESO.default_timezone,
        )
        outage = {"OP OUT": 10, "MBO OUT": 5}
        fuels = [
            ("GAS", "SIMPLE_CYCLE"),
            ("GAS", "COMBINED_CYCLE"),
            ("GAS", "COGENERATION"),
            ("GAS", "GAS_FIRED_STEAM"),
            ("COAL", "COAL"),
            ("HYDRO", "HYDRO"),
            ("WIND", "WIND"),
            ("SOLAR", "SOLAR"),
            ("ENERGY STORAGE", "ENERGY STORAGE"),
            ("OTHER", "OTHER"),
        ]
        return {
            "return": [
                {
                    "fuel_type": fuel_type,
                    "sub_fuel_type": sub_fuel_type,
                    "Hours": [
                        {
                            "begin_datetime_utc": hour.tz_convert("UTC").strftime(
                                "%Y-%m-%d %H:%M",
                            ),
                            "outage_grouping": outage,
                        }
                        for hour in hours
                    ],
                }
                for fuel_type, sub_fuel_type in fuels
            ],
        }

    return answer


@pytest.mark.parametrize(
    "start, end, hours",
    [
        ("2026-06-10 06:00", "2026-06-10 09:00", 3),
        ("2026-06-10 06:00", "2026-06-11 09:00", 27),
        ("2026-06-10", "2026-06-12", 48),
        # Longer than one request can be, ending during a day
        ("2026-05-01 06:00", "2026-08-01 09:00", 92 * 24 + 3),
    ],
)
def test_generator_outages_honor_times_of_day(start, end, hours, monkeypatch) -> None:
    requested_ranges = []
    iso = AESO(api_key="test")
    monkeypatch.setattr(iso, "_make_request", _outage_api(requested_ranges))

    df = iso.get_generator_outages_hourly(start, end=end)

    expected = pd.date_range(start, periods=hours, freq="h", tz=AESO.default_timezone)
    assert df["Interval Start"].tolist() == expected.tolist()


def test_transmission_outages_accept_a_tuple(monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_get",
        lambda url: SimpleNamespace(
            text='<a href="csvData/_2026-01-01_12-00-00.csv">CSV</a>',
        ),
    )
    monkeypatch.setattr(
        iso,
        "_read_csv",
        lambda url, **kwargs: pd.DataFrame(
            {
                "From": ["01-Jan-26 00:00"],
                "To": ["02-Jan-26 00:00"],
                "Owner": ["owner"],
                "Type": ["type"],
                "Element": ["element"],
                "Scheduled Activity": ["activity"],
                "Date/Time Comments": ["comment"],
                "Interconnection": ["interconnection"],
            },
        ),
    )

    from_tuple = iso.get_transmission_outages(("2025-12-31", "2026-01-02"))
    from_end = iso.get_transmission_outages("2025-12-31", end="2026-01-02")

    assert len(from_tuple) == 1
    pd.testing.assert_frame_equal(from_tuple, from_end)


@pytest.mark.parametrize(
    "date, end",
    [
        # Before the first report
        ("2023-12-14", None),
        # A weekend, when no report is published
        ("2026-01-03", "2026-01-04"),
    ],
)
def test_transmission_outages_without_a_report_raise_no_data_found(
    date,
    end,
    monkeypatch,
) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_get",
        lambda url: SimpleNamespace(
            text='<a href="csvData/_2026-01-02_12-00-00.csv">CSV</a>',
        ),
    )

    with pytest.raises(NoDataFoundException):
        iso.get_transmission_outages(date, end=end)


def test_latest_wind_forecast_is_sorted_by_interval_start(monkeypatch) -> None:
    iso = AESO(api_key="test")
    monkeypatch.setattr(
        iso,
        "_read_csv",
        lambda url, **kwargs: pd.DataFrame(
            {
                "Forecast Transaction Date": [
                    "2026-06-01 12:20",
                    "2026-06-01 12:00",
                    "2026-06-01 12:10",
                ],
                "Min": [3, 1, 2],
                "Most Likely": [3, 1, 2],
                "Max": [3, 1, 2],
                "MCR": [100, 100, 100],
                "Pct Min": [3, 1, 2],
                "Pct Most Likely": [3, 1, 2],
                "Pct Max": [3, 1, 2],
                "Actual": [None, 1.0, None],
            },
        ),
    )

    df = iso.get_wind_forecast_12_hour("latest")

    assert df["Minimum Generation Forecast"].tolist() == [1, 2, 3]
    assert df.index.tolist() == [0, 1, 2]


def test_daily_average_pool_price_ends_at_the_next_midnight_on_a_23_hour_day(
    monkeypatch,
) -> None:
    iso = AESO(api_key="test")
    starts = pd.date_range(
        "2026-03-08 00:00",
        "2026-03-08 23:00",
        freq="h",
        tz=iso.default_timezone,
    )
    assert len(starts) == 23
    monkeypatch.setattr(
        iso,
        "_get_pool_price_data",
        lambda *args, **kwargs: pd.DataFrame(
            {
                "Interval Start": starts,
                "Interval End": starts + pd.Timedelta(hours=1),
                "Pool Price": 50.0,
                "Rolling 30 Day Average Pool Price": 40.0,
            },
        ),
    )

    df = iso.get_daily_average_pool_price("2026-03-08")

    assert df["Interval Start"].tolist() == [
        pd.Timestamp("2026-03-08", tz=iso.default_timezone),
    ]
    assert df["Interval End"].tolist() == [
        pd.Timestamp("2026-03-09", tz=iso.default_timezone),
    ]
