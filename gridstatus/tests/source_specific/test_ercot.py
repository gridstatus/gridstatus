import datetime
import itertools
import threading
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO, StringIO
from pathlib import Path
from unittest import mock
from zipfile import ZipFile

import numpy as np
import pandas as pd
import pytest
import requests
import time_machine

from gridstatus import Markets, NoDataFoundException, NotSupported
from gridstatus.ercot import (
    DAM_SYSTEM_LAMBDA_RTID,
    ELECTRICAL_BUS_LOCATION_TYPE,
    RTM_PRICE_CORRECTIONS_RTID,
    SCED_SYSTEM_LAMBDA_RTID,
    WEEKLY_RUC_MINIMUM_PUBLICATION_DELAY,
    Document,
    Ercot,
    ERCOTSevenDayLoadForecastReport,
    parse_timestamp_from_friendly_name,
)
from gridstatus.ercot_60d_utils import (
    DAM_AS_ONLY_AWARDS_COLUMNS,
    DAM_AS_ONLY_AWARDS_KEY,
    DAM_AS_ONLY_OFFERS_COLUMNS,
    DAM_AS_ONLY_OFFERS_KEY,
    DAM_ENERGY_BID_AWARDS_COLUMNS,
    DAM_ENERGY_BID_AWARDS_KEY,
    DAM_ENERGY_BIDS_COLUMNS,
    DAM_ENERGY_BIDS_KEY,
    DAM_ENERGY_ONLY_OFFER_AWARDS_COLUMNS,
    DAM_ENERGY_ONLY_OFFER_AWARDS_KEY,
    DAM_ENERGY_ONLY_OFFERS_COLUMNS,
    DAM_ENERGY_ONLY_OFFERS_KEY,
    DAM_ESR_AS_OFFERS_COLUMNS,
    DAM_ESR_AS_OFFERS_KEY,
    DAM_ESR_COLUMNS,
    DAM_ESR_KEY,
    DAM_GEN_RESOURCE_AS_OFFERS_KEY,
    DAM_GEN_RESOURCE_COLUMNS,
    DAM_GEN_RESOURCE_KEY,
    DAM_LOAD_RESOURCE_AS_OFFERS_KEY,
    DAM_LOAD_RESOURCE_COLUMNS,
    DAM_LOAD_RESOURCE_KEY,
    DAM_PTP_OBLIGATION_BID_AWARDS_COLUMNS,
    DAM_PTP_OBLIGATION_BID_AWARDS_KEY,
    DAM_PTP_OBLIGATION_BIDS_COLUMNS,
    DAM_PTP_OBLIGATION_BIDS_KEY,
    DAM_PTP_OBLIGATION_OPTION_AWARDS_COLUMNS,
    DAM_PTP_OBLIGATION_OPTION_AWARDS_KEY,
    DAM_PTP_OBLIGATION_OPTION_COLUMNS,
    DAM_PTP_OBLIGATION_OPTION_KEY,
    DAM_RESOURCE_AS_OFFERS_COLUMNS,
    SCED_AS_OFFER_UPDATES_IN_OP_HOUR_COLUMNS,
    SCED_AS_OFFER_UPDATES_IN_OP_HOUR_KEY,
    SCED_ESR_COLUMNS,
    SCED_ESR_KEY,
    SCED_GEN_RESOURCE_COLUMNS,
    SCED_GEN_RESOURCE_KEY,
    SCED_LOAD_RESOURCE_COLUMNS,
    SCED_LOAD_RESOURCE_KEY,
    SCED_RESOURCE_AS_OFFERS_COLUMNS,
    SCED_RESOURCE_AS_OFFERS_KEY,
    SCED_SMNE_COLUMNS,
    SCED_SMNE_KEY,
    CurveOutputFormat,
    _categorize_strings,
    extract_curve,
    process_as_offer_curves,
    process_sced_gen,
    process_sced_resource_as_offers,
)
from gridstatus.ercot_constants import (
    LOAD_FORECAST_BY_MODEL_COLUMNS,
    SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    SOLAR_ACTUAL_AND_FORECAST_COLUMNS,
    SYSTEM_AS_CAPACITY_MONITOR_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_COLUMNS,
)
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

ERCOT_FIXTURES = Path(__file__).parent.parent / "fixtures" / "ercot"

api_vcr = setup_vcr(
    source="ercot",
    record_mode=RECORD_MODE,
)


class RecordingSession(requests.Session):
    def __init__(self):
        super().__init__()
        self.requested_urls = []

    def get(self, url, **kwargs):
        self.requested_urls.append(url)
        return super().get(url, **kwargs)


class TestErcot(BaseTestISO):
    iso = Ercot()

    @pytest.mark.parametrize(
        "method",
        [
            "get_3_day_highest_price_bids_selected_sced",
            "get_3_day_highest_price_offered_sced",
            "get_60_day_dam_disclosure",
            "get_60_day_sced_disclosure",
            "get_aggregate_gen_summary_2_day",
            "get_aggregate_load_summary_2_day",
            "get_aggregate_output_schedule_2_day",
            "get_as_demand_curves_daily_ruc",
            "get_as_demand_curves_dam_and_sced",
            "get_as_demand_curves_hourly_ruc",
            "get_as_demand_curves_weekly_ruc",
            "get_as_deployment_factors_daily_ruc",
            "get_as_deployment_factors_hourly_ruc",
            "get_as_deployment_factors_projected",
            "get_as_deployment_factors_weekly_ruc",
            "get_as_plan",
            "get_as_prices",
            "get_as_reports",
            "get_as_reports_dam",
            "get_as_reports_sced",
            "get_as_total_capability",
            "get_ccp_resource_names",
            "get_cop_adjustment_period_snapshot_60_day",
            "get_dam_asdc_aggregated",
            "get_dam_system_lambda",
            "get_dam_total_as_sold",
            "get_dam_total_energy_purchased",
            "get_dam_total_energy_sold",
            "get_dc_tie_flow_real_time_5_min",
            "get_highest_price_as_offer_selected",
            "get_highest_price_as_offer_selected_dam",
            "get_highest_price_as_offer_selected_sced",
            "get_hourly_load_post_settlements",
            "get_hourly_resource_outage_capacity",
            "get_hub_name_dc_ties",
            "get_indicative_lmp_by_settlement_point",
            "get_indicative_mcpc_rtd",
            "get_lmp",
            "get_lmp_by_bus",
            "get_lmp_by_bus_dam",
            "get_lmp_by_settlement_point",
            "get_load",
            "get_load_by_forecast_zone",
            "get_load_by_weather_zone",
            "get_load_forecast_by_model",
            "get_load_forecast_by_weather_zone_5_min",
            "get_mcpc_dam",
            "get_mcpc_real_time_15_min",
            "get_mcpc_sced",
            "get_noie_mapping",
            "get_operations_messages",
            "get_planned_outage_capacity_7_day",
            "get_planned_outage_capacity_future",
            "get_real_time_adders",
            "get_resource_node_to_unit",
            "get_sced_system_lambda",
            "get_settlement_points_electrical_bus_mapping",
            "get_shadow_prices_dam",
            "get_short_term_system_adequacy",
            "get_solar_actual_and_forecast_by_geographical_region_hourly",
            "get_solar_actual_and_forecast_hourly",
            "get_system_wide_actual_load",
            "get_temperature_forecast_by_weather_zone",
            "get_unplanned_resource_outages",
            "get_wind_actual_and_forecast_by_geographical_region_hourly",
            "get_wind_actual_and_forecast_hourly",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    # These are the weather zones in ERCOT in the order we want them.
    weather_zone_columns = [
        "Coast",
        "East",
        "Far West",
        "North",
        "North Central",
        "South Central",
        "Southern",
        "West",
    ]

    def _days_ago(self, days: int) -> pd.Timestamp:
        """Local midnight at the start of the day this many days ago."""
        return self.local_start_of_today() - pd.DateOffset(days=days)

    def _hours_in_day(self, day: pd.Timestamp) -> int:
        """23 or 25 when daylight saving time starts or ends."""
        return (day + pd.DateOffset(days=1) - day) // pd.Timedelta(hours=1)

    def _half_hour_each_side_of_midnight(self) -> tuple[pd.Timestamp, pd.Timestamp]:
        """A window over yesterday's first midnight, to test day transitions in data
        that has already been published at any time of day."""
        midnight = self._days_ago(1)
        return midnight - pd.Timedelta(minutes=30), midnight + pd.Timedelta(minutes=30)

    """dam_system_lambda"""

    @pytest.mark.integration
    def test_get_dam_system_lambda_today(self):
        df = self.iso.get_dam_system_lambda("today", verbose=True)
        self._check_dam_system_lambda(df)
        today = pd.Timestamp.now(tz=self.iso.default_timezone).date()
        # Published yesterday
        assert df["Publish Time"].dt.date.unique() == [today - pd.Timedelta(days=1)]
        assert df["Interval Start"].dt.date.unique() == [today]

    @pytest.mark.integration
    def test_get_dam_system_lambda_historical(self):
        two_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(days=2)
        df = self.iso.get_dam_system_lambda(two_days_ago)
        self._check_dam_system_lambda(df)
        assert list(df["Publish Time"].dt.date.unique()) == [
            two_days_ago - pd.Timedelta(days=1),
        ]

    @pytest.mark.integration
    def test_get_dam_system_lambda_historical_range(self):
        three_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(days=3)
        two_days_ago = three_days_ago + pd.Timedelta(days=1)
        df = self.iso.get_dam_system_lambda(
            start=three_days_ago,
            end=two_days_ago + pd.Timedelta(days=1),
            verbose=True,
        )
        self._check_dam_system_lambda(df)
        assert list(df["Publish Time"].dt.date.unique()) == [
            three_days_ago - pd.Timedelta(days=1),
            two_days_ago - pd.Timedelta(days=1),
        ]

    """sced_system_lambda"""

    @pytest.mark.integration
    def test_get_sced_system_lambda(self):
        start, end = self._half_hour_each_side_of_midnight()
        df = self.iso.get_sced_system_lambda(start, end=end, verbose=True)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "System Lambda",
            "Uncapped System Lambda",
        ]
        # Twelve five-minute intervals in an hour
        assert df["Interval Start"].nunique() == 12
        assert df["SCED Timestamp"].min() > start
        assert df["SCED Timestamp"].max() <= end
        assert df.dtypes["System Lambda"] == "float64"

    """as_prices"""

    @pytest.mark.integration
    def test_get_as_prices(self):
        as_cols = [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "Non-Spinning Reserves",
            "Regulation Down",
            "Regulation Up",
            "Responsive Reserves",
            "ERCOT Contingency Reserve Service",
        ]

        # today
        today = pd.Timestamp.now(tz=self.iso.default_timezone).date()
        df = self.iso.get_as_prices(today)
        assert df.shape[0] >= 0
        assert df.columns.tolist() == as_cols
        assert df["Time"].unique()[0].date() == today

        date = today - pd.Timedelta(days=3)
        df = self.iso.get_as_prices(date)
        assert df.shape[0] >= 0
        assert df.columns.tolist() == as_cols
        assert df["Time"].unique()[0].date() == date

    """get_as_plan"""

    def _check_as_plan(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "NSPIN",
            "REGDN",
            "REGUP",
            "RRS",
            "ECRS",
        ]

    @pytest.mark.integration
    def test_get_as_plan_today(self):
        # Published at 5 AM
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_as_plan("today")
            today = self.local_start_of_today()
        self._check_as_plan(df)
        assert df["Interval Start"].min() == today
        assert df["Interval End"].max() == today + pd.DateOffset(days=7)
        assert df["Publish Time"].dt.date.unique().tolist() == [today.date()]

    @pytest.mark.integration
    def test_get_as_plan_historical_date(self):
        date = self.local_today() - pd.Timedelta(days=30)
        df = self.iso.get_as_plan(date)
        self._check_as_plan(df)
        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval End"].max() == self.local_start_of_day(
            date,
        ) + pd.DateOffset(days=7)
        assert df["Publish Time"].dt.date.unique().tolist() == [date]

    @pytest.mark.integration
    def test_get_as_plan_historical_date_range(self):
        start_date = self.local_today() - pd.Timedelta(days=30)
        end_date = start_date + pd.Timedelta(days=2)
        df = self.iso.get_as_plan(start_date, end_date)
        self._check_as_plan(df)
        assert df["Interval Start"].min() == self.local_start_of_day(start_date)
        assert df["Interval End"].max() == self.local_start_of_day(
            end_date,
            # Not inclusive of end date
        ) + pd.DateOffset(days=6)
        assert df["Publish Time"].dt.date.unique().tolist() == [
            start_date,
            (start_date + pd.DateOffset(days=1)).date(),
        ]

    @pytest.mark.integration
    def test_get_real_time_system_conditions(self):
        df = self.iso.get_real_time_system_conditions()
        assert len(df) == 1
        assert df.columns.tolist() == [
            "Time",
            "Current Frequency",
            "Frequency - Instantaneous Time Error",
            "Frequency - Consecutive BAAL Clock-Minute Exceedances (min)",
            "Actual System Demand",
            "Average Net Load",
            "Total System Capacity excluding Ancillary Services",
            "Total Wind Output",
            "Total PVGR Output",
            "Current System Inertia",
        ]

    """get_operations_messages"""

    expected_operations_messages_cols = [
        "Time",
        "Notice",
        "Type",
        "Status",
    ]

    SAMPLE_OPS_MESSAGES_DF = pd.DataFrame(
        {
            "Date & Time": [
                "Apr 14, 2026 2:23:50 AM",
                "Apr 14, 2026 12:04:02 AM",
            ],
            "Notice": [
                "ERCOT has cancelled the following notice: Railroad DC Tie derated.",
                "No sudden loss of generation greater than 450 MW occurred.",
            ],
            "Type": [
                "Operational Information",
                "Operational Information",
            ],
            "Status": [
                "Cancelled",
                "Active",
            ],
        },
    )

    def test_get_operations_messages(self):
        with mock.patch(
            "gridstatus.ercot.pd.read_html",
            return_value=[self.SAMPLE_OPS_MESSAGES_DF.copy()],
        ):
            df = self.iso.get_operations_messages()

        assert df.columns.tolist() == self.expected_operations_messages_cols
        assert len(df) == 2
        assert isinstance(df["Time"].dtype, pd.DatetimeTZDtype)
        assert str(df["Time"].dt.tz) == str(self.iso.default_timezone)
        assert df["Notice"].iloc[0] is not None
        assert df["Type"].iloc[0] == "Operational Information"
        assert set(df["Status"]) == {"Active", "Cancelled"}

    def test_get_operations_messages_sorted_by_time(self):
        with mock.patch(
            "gridstatus.ercot.pd.read_html",
            return_value=[self.SAMPLE_OPS_MESSAGES_DF.copy()],
        ):
            df = self.iso.get_operations_messages()

        assert df["Time"].is_monotonic_increasing

    def test_get_operations_messages_single_row(self):
        single_row_df = pd.DataFrame(
            {
                "Date & Time": ["Mar 10, 2026 9:00:00 AM"],
                "Notice": ["Advisory issued due to tool unavailability."],
                "Type": ["Advisory"],
                "Status": ["Active"],
            },
        )
        with mock.patch(
            "gridstatus.ercot.pd.read_html",
            return_value=[single_row_df],
        ):
            df = self.iso.get_operations_messages()

        assert len(df) == 1
        assert df.columns.tolist() == self.expected_operations_messages_cols
        assert df["Type"].iloc[0] == "Advisory"

    def test_get_operations_messages_historical_deduplicates(self):
        snap1 = pd.DataFrame(
            {
                "Date & Time": [
                    "Jan 10, 2026 2:00:00 PM",
                    "Jan 9, 2026 12:00:00 AM",
                ],
                "Notice": ["Msg A", "Msg B"],
                "Type": ["Operational Information", "Operational Information"],
                "Status": ["Active", "Active"],
            },
        )
        snap2 = pd.DataFrame(
            {
                "Date & Time": [
                    "Jan 15, 2026 8:00:00 AM",
                    "Jan 10, 2026 2:00:00 PM",
                ],
                "Notice": ["Msg C", "Msg A"],
                "Type": ["Advisory", "Operational Information"],
                "Status": ["Active", "Active"],
            },
        )

        with mock.patch(
            "gridstatus.ercot.requests.get",
        ) as mock_requests_get:
            mock_cdx_resp = mock.Mock()
            mock_cdx_resp.json.return_value = [
                ["timestamp", "statuscode"],
                ["20260110000000", "200"],
                ["20260115000000", "200"],
            ]
            mock_cdx_resp.raise_for_status = mock.Mock()
            mock_requests_get.return_value = mock_cdx_resp

            with mock.patch(
                "gridstatus.ercot.pd.read_html",
                side_effect=[[snap1], [snap2]],
            ):
                df = self.iso.get_operations_messages(
                    date="2026-01-01",
                    end="2026-02-01",
                )

        assert len(df) == 3
        assert df["Notice"].tolist() == ["Msg B", "Msg A", "Msg C"]
        assert df["Time"].is_monotonic_increasing

    def test_get_operations_messages_historical_filters_to_range(self):
        snap = pd.DataFrame(
            {
                "Date & Time": [
                    "Jan 15, 2026 8:00:00 AM",
                    "Dec 28, 2025 3:00:00 PM",
                ],
                "Notice": ["In range", "Out of range"],
                "Type": ["Operational Information", "Operational Information"],
                "Status": ["Active", "Active"],
            },
        )

        with mock.patch(
            "gridstatus.ercot.requests.get",
        ) as mock_requests_get:
            mock_cdx_resp = mock.Mock()
            mock_cdx_resp.json.return_value = [
                ["timestamp", "statuscode"],
                ["20260115000000", "200"],
            ]
            mock_cdx_resp.raise_for_status = mock.Mock()
            mock_requests_get.return_value = mock_cdx_resp

            with mock.patch(
                "gridstatus.ercot.pd.read_html",
                return_value=[snap],
            ):
                df = self.iso.get_operations_messages(
                    date="2026-01-01",
                    end="2026-02-01",
                )

        assert len(df) == 1
        assert df["Notice"].iloc[0] == "In range"

    def test_get_operations_messages_historical_no_messages_in_range(self):
        with (
            mock.patch.object(
                self.iso,
                "_get_wayback_snapshots",
                return_value=["20260414000000"],
            ),
            mock.patch(
                "gridstatus.ercot.pd.read_html",
                return_value=[self.SAMPLE_OPS_MESSAGES_DF.copy()],
            ),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_operations_messages("2026-04-01", end="2026-04-02")

    def test_get_operations_messages_historical_wayback(self):
        with api_vcr.use_cassette(
            "test_get_operations_messages_historical_wayback.yaml",
        ):
            df = self.iso.get_operations_messages(
                date="2026-01-01",
                end="2026-01-15",
            )
        assert df.columns.tolist() == self.expected_operations_messages_cols
        assert len(df) > 0
        assert isinstance(df["Time"].dtype, pd.DatetimeTZDtype)
        assert df["Time"].min() >= pd.Timestamp("2026-01-01", tz="US/Central")
        assert df["Time"].max() < pd.Timestamp("2026-01-15", tz="US/Central")
        assert df["Time"].is_monotonic_increasing
        assert df.duplicated(subset=["Time", "Notice"]).sum() == 0

    @pytest.mark.integration
    def test_dc_tie_flow_real_time_5_min_dashboard(self: "TestErcot") -> None:
        with api_vcr.use_cassette("test_dc_tie_flow_real_time_5_min.yaml"):
            # Anchor the range to the recorded dashboard day so a cassette also
            # works after ERCOT rolls the dashboard over to a new day.
            snapshot = self.iso._get_json(self.iso.BASE + "/dc-tie-flows.json")
            day = pd.Timestamp(snapshot["lastUpdated"]).normalize()
            df = self.iso.get_dc_tie_flow_real_time_5_min(
                date=day,
                end=day + pd.DateOffset(days=2),
            )

        assert df.columns.tolist() == ["Time", "Tie", "MW"]
        assert set(df["Tie"]) == {"East", "Laredo", "North", "Railroad"}
        assert not df.duplicated(["Time", "Tie"]).any()
        assert df.groupby("Time").size().eq(4).all()
        assert df["Time"].is_monotonic_increasing
        assert pd.api.types.is_numeric_dtype(df["MW"])

    def test_dc_tie_flow_real_time_5_min_range(self: "TestErcot") -> None:
        # The second 01:00 on the fall-back day starts five minutes after 01:55.
        start = pd.Timestamp("2026-11-01T01:55:00-05:00")
        step = pd.Timedelta(minutes=5)
        records = [
            {
                "updateTs": int((start + i * step).timestamp()),
                "dcE": -12,
                "dcL": 0,
                "dcN": 32,
                "dcR": 4,
            }
            for i in range(3)
        ]
        with mock.patch.object(self.iso, "_get_json", return_value={"data": records}):
            df = self.iso.get_dc_tie_flow_real_time_5_min((start, start + 2 * step))
            day = self.iso.get_dc_tie_flow_real_time_5_min("2026-11-01")
            with pytest.raises(NoDataFoundException):
                self.iso.get_dc_tie_flow_real_time_5_min("2026-11-02")

        assert len(day) == 12
        assert len(df) == 8
        assert str(df["Time"].dt.tz) == self.iso.default_timezone
        assert df["Time"].unique().tolist() == [start, start + step]
        assert df.iloc[:4].set_index("Tie")["MW"].to_dict() == {
            "East": -12,
            "Laredo": 0,
            "North": 32,
            "Railroad": 4,
        }

    def test_dc_tie_flow_real_time_5_min_empty_dashboard(self: "TestErcot") -> None:
        with mock.patch.object(self.iso, "_get_json", return_value={"data": []}):
            with pytest.raises(NoDataFoundException):
                self.iso.get_dc_tie_flow_real_time_5_min("2026-12-08")

    @pytest.mark.parametrize(
        "day",
        ["2024-11-03", "2025-11-02", "2026-11-01", "2027-11-07"],
    )
    @pytest.mark.parametrize("malformed", [False, True])
    def test_energy_storage_fallback(self, day, malformed):
        start = pd.Timestamp(day, tz=self.iso.default_timezone)
        times = pd.date_range(
            start,
            start + pd.DateOffset(days=1),
            freq="h",
            inclusive="left",
        )
        records = []
        for i, timestamp in enumerate(times):
            second_one = timestamp.hour == 1 and not timestamp.dst()
            source_time = (
                timestamp + pd.Timedelta(hours=1)
                if malformed and second_one
                else timestamp
            )
            records.append(
                {
                    "timestamp": source_time.isoformat(),
                    "dstFlag": "N" if second_one else "Y",
                    "totalCharging": i,
                    "totalDischarging": i + 1,
                    "netOutput": 1,
                },
            )
        with mock.patch.object(
            self.iso,
            "_get_json",
            return_value={
                "previousDay": {"data": []},
                "currentDay": {"data": records},
            },
        ):
            result = self.iso.get_energy_storage_resources()
        assert result["Time"].tolist() == times.tolist()
        assert result["Total Charging"].tolist() == list(range(25))

    @pytest.mark.parametrize(
        "day",
        ["2024-11-03", "2025-11-02", "2026-11-01", "2027-11-07"],
    )
    @pytest.mark.parametrize("malformed", [False, True])
    def test_energy_storage_fallback_incremental(self, day, malformed):
        start = pd.Timestamp(day, tz=self.iso.default_timezone)
        times = pd.date_range(
            start,
            start + pd.DateOffset(days=1),
            freq="5min",
            inclusive="left",
        )
        records = []
        for i, timestamp in enumerate(times):
            second_one = i == 24
            source_time = (
                timestamp + pd.Timedelta(hours=1)
                if malformed and second_one
                else timestamp
            )
            records.append(
                {
                    "timestamp": source_time.isoformat(),
                    "dstFlag": "N" if second_one else "Y",
                    "totalCharging": i,
                    "totalDischarging": i + 1,
                    "netOutput": 1,
                },
            )

        # Poll through the repeated hour, then once the real 2am has arrived.
        # Model a consumer that keeps the first value inserted for each time.
        stored = {}
        for count in [25, 26, 36, 37, len(records)]:
            with mock.patch.object(
                self.iso,
                "_get_json",
                return_value={
                    "previousDay": {"data": []},
                    "currentDay": {"data": records[:count]},
                },
            ):
                result = self.iso.get_energy_storage_resources()
            expected_indices = [
                i for i in range(count) if not (malformed and count < 37 and i == 24)
            ]
            assert result["Time"].tolist() == times[expected_indices].tolist()
            assert result["Total Charging"].tolist() == expected_indices
            assert result["Total Discharging"].tolist() == [
                i + 1 for i in expected_indices
            ]
            assert result["Net Output"].eq(1).all()
            for timestamp, charging, discharging, net in result.itertuples(
                index=False,
                name=None,
            ):
                stored.setdefault(timestamp, (charging, discharging, net))

        assert stored == {timestamp: (i, i + 1, 1) for i, timestamp in enumerate(times)}

    def test_energy_storage_fallback_missing_hour_is_not_guessed(self):
        two_am = {
            "timestamp": "2026-11-01T02:00:00-06:00",
            "dstFlag": "N",
            "totalCharging": 2,
            "totalDischarging": 3,
            "netOutput": 1,
        }
        one_am = {
            **two_am,
            "timestamp": "2026-11-01T01:00:00-06:00",
            "totalCharging": 1,
        }
        # With only this row, a real 2am after a source gap is indistinguishable
        # from the mislabeled 1am. If 1am subsequently arrives, keep 2am intact.
        with mock.patch.object(
            self.iso,
            "_get_json",
            side_effect=[
                {"previousDay": {"data": [two_am]}, "currentDay": {"data": []}},
                {
                    "previousDay": {"data": [one_am, two_am]},
                    "currentDay": {"data": []},
                },
            ],
        ):
            unresolved = self.iso.get_energy_storage_resources()
            resolved = self.iso.get_energy_storage_resources()
        assert unresolved.empty
        assert unresolved.columns.tolist() == resolved.columns.tolist()
        assert resolved["Time"].tolist() == [
            pd.Timestamp(one_am["timestamp"]),
            pd.Timestamp(two_am["timestamp"]),
        ]
        assert resolved["Total Charging"].tolist() == [1, 2]

    def test_energy_storage_ordinary_day_duplicate_is_unchanged(self):
        records = [
            {
                "timestamp": "2026-11-02T02:00:00-06:00",
                "dstFlag": flag,
                "totalCharging": 1,
                "totalDischarging": 2,
                "netOutput": 1,
            }
            for flag in ["N", "Y"]
        ]
        with mock.patch.object(
            self.iso,
            "_get_json",
            return_value={
                "previousDay": {"data": records},
                "currentDay": {"data": []},
            },
        ):
            result = self.iso.get_energy_storage_resources()
        assert result["Time"].eq(pd.Timestamp("2026-11-02T02:00:00-06:00")).all()
        assert len(result) == 2

    @pytest.mark.integration
    def test_get_energy_storage_resources(self):
        df = self.iso.get_energy_storage_resources()
        assert df.columns.tolist() == [
            "Time",
            "Total Charging",
            "Total Discharging",
            "Net Output",
        ]

    """get_fuel_mix"""

    fuel_mix_cols = [
        "Time",
        "Coal and Lignite",
        "Hydro",
        "Nuclear",
        "Power Storage",
        "Solar",
        "Wind",
        "Natural Gas",
        "Other",
    ]

    def test_get_fuel_mix_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            api_vcr.use_cassette("test_get_fuel_mix_today.yaml"),
        ):
            df = self.iso.get_fuel_mix("today")
            today = self.local_today()
        self._check_fuel_mix(df)
        assert df["Time"].dt.date.unique().tolist() == [today]
        assert df.columns.tolist() == self.fuel_mix_cols

    def _check_fuel_mix_latest_times(self, df):
        """All of yesterday, then today once ERCOT adds its first reading."""
        now = self.local_now()
        assert df["Time"].min() <= self._days_ago(1)
        assert now - pd.Timedelta(minutes=30) <= df["Time"].max() <= now

    @pytest.mark.parametrize("method", ["get_fuel_mix", "get_fuel_mix_detailed"])
    def test_fuel_mix_before_first_reading_of_the_day(self, method):
        dashboard = self.iso._get_json(self.iso.BASE + "/fuel-mix.json")
        yesterday = min(dashboard["data"])
        dashboard["data"] = {yesterday: dashboard["data"][yesterday]}
        just_after_midnight = self.local_start_of_day(yesterday) + pd.DateOffset(
            days=1,
            minutes=4,
        )

        with (
            mock.patch.object(self.iso, "_get_json", return_value=dashboard),
            time_machine.travel(just_after_midnight),
        ):
            df = getattr(self.iso, method)("latest")
            with pytest.raises(NoDataFoundException):
                getattr(self.iso, method)("today")

        assert df["Time"].dt.strftime("%Y-%m-%d").unique().tolist() == [yesterday]

    def test_get_fuel_mix_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_latest.yaml"):
            df = self.iso.get_fuel_mix("latest")
        self._check_fuel_mix(df)
        self._check_fuel_mix_latest_times(df)
        assert df.columns.tolist() == self.fuel_mix_cols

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

    """get_fuel_mix_detailed"""
    fuel_mix_detailed_columns = [
        "Time",
        "Coal and Lignite Gen",
        "Coal and Lignite HSL",
        "Coal and Lignite Seasonal Capacity",
        "Hydro Gen",
        "Hydro HSL",
        "Hydro Seasonal Capacity",
        "Nuclear Gen",
        "Nuclear HSL",
        "Nuclear Seasonal Capacity",
        "Power Storage Gen",
        "Power Storage HSL",
        "Power Storage Seasonal Capacity",
        "Solar Gen",
        "Solar HSL",
        "Solar Seasonal Capacity",
        "Wind Gen",
        "Wind HSL",
        "Wind Seasonal Capacity",
        "Natural Gas Gen",
        "Natural Gas HSL",
        "Natural Gas Seasonal Capacity",
        "Other Gen",
        "Other HSL",
        "Other Seasonal Capacity",
    ]

    def test_get_fuel_mix_detailed_latest(self):
        with api_vcr.use_cassette("test_get_fuel_mix_detailed_latest.yaml"):
            df = self.iso.get_fuel_mix_detailed("latest")
        assert df.columns.tolist() == self.fuel_mix_detailed_columns
        self._check_fuel_mix_latest_times(df)

    def test_get_fuel_mix_detailed_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            api_vcr.use_cassette("test_get_fuel_mix_detailed_today.yaml"),
        ):
            df = self.iso.get_fuel_mix_detailed("today")
            today = self.local_today()
        assert df.columns.tolist() == self.fuel_mix_detailed_columns
        assert df["Time"].dt.date.unique().tolist() == [today]

    def test_get_fuel_mix_detailed_interval_split_across_timestamps(self):
        # Ercot sometimes reports a single interval under two timestamps a few seconds
        # apart and splits the fuel types between them. The fuel types absent from each
        # timestamp come through as NaN rather than a dict
        fuel_types = [
            "Coal and Lignite",
            "Hydro",
            "Nuclear",
            "Power Storage",
            "Solar",
            "Wind",
            "Natural Gas",
            "Other",
        ]
        complete_interval = {fuel: {"gen": 100.0} for fuel in fuel_types}

        payload = {
            "monthlyCapacity": {fuel: 500 for fuel in fuel_types},
            "data": {
                "2026-07-28": {
                    "2026-07-28 09:39:56-0500": complete_interval,
                    # Ercot publishes these two halves of the 09:44 interval out of
                    # chronological order, with Solar on its own two seconds earlier
                    "2026-07-28 09:44:58-0500": {
                        fuel: {"gen": 100.0} for fuel in fuel_types if fuel != "Solar"
                    },
                    "2026-07-28 09:44:56-0500": {"Solar": {"gen": 200.0}},
                },
            },
        }

        with mock.patch.object(Ercot, "_get_fuel_mix", return_value=payload):
            df = self.iso.get_fuel_mix_detailed("latest")

        assert df.columns.tolist() == self.fuel_mix_detailed_columns
        assert len(df) == 3
        # ercot published the two halves of the 09:44 interval out of order
        assert df["Time"].is_monotonic_increasing

        solar_only = df[df["Time"] == pd.Timestamp("2026-07-28 09:44:56-0500")].iloc[0]
        assert solar_only["Solar Gen"] == 200.0
        assert pd.isna(solar_only["Wind Gen"])
        # Seasonal capacity comes from monthlyCapacity, not the interval, so it is
        # populated even for the fuel types missing from this timestamp
        assert solar_only["Wind Seasonal Capacity"] == 500

        everything_else = df[
            df["Time"] == pd.Timestamp("2026-07-28 09:44:58-0500")
        ].iloc[0]
        assert everything_else["Wind Gen"] == 100.0
        assert pd.isna(everything_else["Solar Gen"])

    """get_lmp"""

    @pytest.mark.skip(reason="Not Applicable")
    def test_lmp_date_range(self, markets=None):
        pass

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_lmp_historical(self, markets=None):
        pass

    """get_load"""

    def _check_load_dashboard_day(self, df):
        """The dashboard has one day, which is yesterday until its first update after
        midnight."""
        now = self.local_now()
        assert now - pd.Timedelta(minutes=15) <= df["Interval End"].max() <= now
        assert df["Interval End"].min() == df["Interval End"].max().normalize()

    @pytest.mark.integration
    def test_get_load_today(self):
        df = self.iso.get_load("today")
        self._check_load(df)
        self._check_load_dashboard_day(df)

    @pytest.mark.integration
    def test_get_load_today_before_first_dashboard_update_of_the_day(self):
        dashboard = self.iso._get_supply_demand_json()
        dashboard_day = self.local_start_of_day(
            pd.Timestamp(dashboard["lastUpdated"]).date(),
        )
        with (
            mock.patch.object(
                self.iso,
                "_get_supply_demand_json",
                return_value=dashboard,
            ),
            time_machine.travel(dashboard_day + pd.DateOffset(days=1)),
        ):
            df = self.iso.get_load("today")

        # The rows keep the day they belong to
        self._check_load(df)
        assert df["Interval End"].dt.date.unique().tolist() == [dashboard_day.date()]

    @pytest.mark.integration
    def test_get_load_historical_with_date_range(self):
        today = self.local_start_of_today()
        yesterday = self._days_ago(1)
        df = self.iso.get_load(
            date=yesterday.date(),
            end=(today + pd.DateOffset(days=1)).date(),
        )

        # Past days are hourly and today is every five minutes. They are checked apart
        # because the dashboard can still have yesterday just after midnight.
        is_today = df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        self._check_load(df[is_today].reset_index(drop=True))
        self._check_load_dashboard_day(df[is_today])
        self._check_load(df[~is_today].reset_index(drop=True))
        assert set(df.loc[~is_today, "Interval Start"].dt.date) == {yesterday.date()}

        start, end = self._days_ago(4).date(), self._days_ago(2).date()
        df = self.iso.get_load(date=start, end=end)
        assert df["Interval Start"].min() == self.local_start_of_day(start)
        assert df["Interval End"].max() == self.local_start_of_day(end)
        assert self.iso.get_load(date=(start, end)).equals(df)

    @pytest.mark.integration
    def test_get_load_3_days_ago(self):
        today = pd.Timestamp.now(tz=self.iso.default_timezone).date()
        three_days_ago = today - pd.Timedelta(days=3)
        df = self.iso.get_load(three_days_ago)
        self._check_load(df)
        assert df["Time"].unique()[0].date() == three_days_ago

    @pytest.mark.integration
    def test_get_load_by_weather_zone(self):
        # The day's page does not exist until its first hour is published
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_load_by_weather_zone("today")
            today = self.local_today()
        self._check_time_columns(df, instant_or_interval="interval")
        assert df["Interval Start"].dt.date.unique().tolist() == [today]
        cols = (
            [
                "Time",
                "Interval Start",
                "Interval End",
            ]
            + self.weather_zone_columns
            + ["System Total"]
        )

        assert df.columns.tolist() == cols

        # test 5 days ago
        five_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(days=5)
        df = self.iso.get_load_by_weather_zone(five_days_ago)
        self._check_time_columns(df, instant_or_interval="interval")
        assert df["Time"].unique()[0].date() == five_days_ago

        assert df.columns.tolist() == cols

    @pytest.mark.integration
    def test_get_load_by_forecast_zone_today(self):
        # The day's page does not exist until its first hour is published
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_load_by_forecast_zone("today")
            today = self.local_today()
        self._check_time_columns(df, instant_or_interval="interval")
        assert df["Interval Start"].dt.date.unique().tolist() == [today]
        columns = [
            "Time",
            "Interval Start",
            "Interval End",
            "NORTH",
            "SOUTH",
            "WEST",
            "HOUSTON",
            "TOTAL",
        ]
        assert df.columns.tolist() == columns

        five_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(days=5)
        df = self.iso.get_load_by_forecast_zone(five_days_ago)
        self._check_time_columns(df, instant_or_interval="interval")
        assert df["Time"].unique()[0].date() == five_days_ago

    """get_load_forecast"""

    @pytest.mark.integration
    def test_get_load_forecast_range(self):
        end = pd.Timestamp.now(tz=self.iso.default_timezone)
        start = end - pd.Timedelta(hours=3)
        df = self.iso.get_load_forecast(start=start, end=end)

        unique_load_forecast_time = df["Publish Time"].unique()
        # make sure each is between start and end
        assert (unique_load_forecast_time >= start).all()
        assert (unique_load_forecast_time <= end).all()

    expected_load_forecast_columns = [
        "Time",
        "Interval Start",
        "Interval End",
        "Publish Time",
        "North",
        "South",
        "West",
        "Houston",
        "System Total",
    ]

    @pytest.mark.integration
    def test_get_load_forecast_historical(self):
        test_date = self._days_ago(2).date()
        forecast = self.iso.get_load_forecast(date=test_date)
        self._check_forecast(
            forecast,
            expected_columns=self.expected_load_forecast_columns,
        )

    @pytest.mark.integration
    def test_get_load_forecast_latest(self):
        forecast = self.iso.get_load_forecast("latest")
        self._check_forecast(
            forecast,
            expected_columns=self.expected_load_forecast_columns,
        )
        assert forecast["Publish Time"].nunique() == 1
        # A report is published every hour
        assert forecast["Publish Time"].iloc[0] >= self.local_now() - pd.Timedelta(
            hours=2,
        )

    @pytest.mark.integration
    def test_get_load_forecast_today(self):
        forecast = self.iso.get_load_forecast("today")
        self._check_forecast(
            forecast,
            expected_columns=self.expected_load_forecast_columns,
        )

    @pytest.mark.skip(reason="Not Applicable")
    def test_get_load_forecast_historical_with_date_range(self):
        pass

    @pytest.mark.integration
    def test_get_load_forecast_by_weather_zone(self):
        df = self.iso.get_load_forecast(
            "today",
            forecast_type=ERCOTSevenDayLoadForecastReport.BY_WEATHER_ZONE,
        )

        cols = (
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Publish Time",
            ]
            + self.weather_zone_columns
            + ["System Total"]
        )

        self._check_forecast(df, expected_columns=cols)

        five_days_ago = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(days=5)
        df = self.iso.get_load_forecast(
            five_days_ago,
            forecast_type=ERCOTSevenDayLoadForecastReport.BY_WEATHER_ZONE,
        )

        self._check_forecast(df, expected_columns=cols)

    """get_load_forecast_by_model"""

    def _check_load_forecast_by_model(self, df):
        check_load_forecast_by_model(df)

    def test_get_load_forecast_by_model_date_range(self):
        start = self._days_ago(3)
        end = start + pd.Timedelta(hours=2)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_by_model_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_load_forecast_by_model(start, end, verbose=True)

        self._check_load_forecast_by_model(df)

        # Published hourly
        assert df["Publish Time"].nunique() == 2

    """get_load_forecast_by_weather_zone_5_min"""

    def test_get_load_forecast_by_weather_zone_5_min_date_range(self):
        start = self.local_start_of_day(
            self.local_today() - pd.Timedelta(days=2),
        ) + pd.Timedelta(hours=12)
        end = start + pd.Timedelta(minutes=30)

        with api_vcr.use_cassette(
            f"test_get_load_forecast_by_weather_zone_5_min_date_range_{start.date()}.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(
                start,
                end,
                verbose=True,
            )

        check_load_forecast_by_weather_zone_5_min(df)

        # Forecasts post every five minutes, each 24 intervals from two models
        publish_times = df["Publish Time"].drop_duplicates()
        assert len(publish_times) == 6
        assert (publish_times > start).all()
        assert (publish_times <= end).all()
        assert df.groupby("Publish Time").size().eq(48).all()

    """get_capacity_committed"""

    @pytest.mark.integration
    def test_get_capacity_committed(self):
        df = self.iso.get_capacity_committed("latest")

        assert df.columns.tolist() == ["Interval Start", "Interval End", "Capacity"]

        # From the start of the dashboard's day, which can still be yesterday for a
        # moment after midnight
        assert df["Interval Start"].min() == df["Interval Start"].max().normalize()
        # The end time is approximately now
        assert (
            self.local_now() - pd.Timedelta(minutes=5)
            < df["Interval End"].max()
            < self.local_now() + pd.Timedelta(minutes=5)
        )

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            minutes=5,
        )

    """get_capacity_forecast"""

    @pytest.mark.integration
    def test_get_capacity_forecast(self):
        df = self.iso.get_capacity_forecast("latest")

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Committed Capacity",
            "Available Capacity",
        ]

        # The start time is approximately now
        assert (
            self.local_now() - pd.Timedelta(minutes=5)
            < df["Interval Start"].min()
            < self.local_now() + pd.Timedelta(minutes=5)
        )

        # The rest of the day it was published, with one interval starting at midnight
        assert df["Interval End"].max() == self.local_start_of_day(
            df["Publish Time"].iloc[0].date(),
        ) + pd.DateOffset(days=1, minutes=5)

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            minutes=5,
        )

    """get_available_seasonal_capacity_forecast"""

    @pytest.mark.integration
    def test_get_available_seasonal_capacity_forecast(self):
        df = self.iso.get_available_seasonal_capacity_forecast("latest")

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Available Capacity",
            "Load Forecast",
        ]

        # Six days from the day after it was published. ERCOT's update at midnight can
        # still start a day earlier, or lack the last hour.
        # Use DateOffset for comparisons because it takes into account DST
        publish_day = self.local_start_of_day(df["Publish Time"].iloc[0].date())
        start = df["Interval Start"].min()
        end = start + pd.DateOffset(days=6)
        assert start in [publish_day, publish_day + pd.DateOffset(days=1)]
        assert end - pd.Timedelta(hours=1) <= df["Interval End"].max() <= end

        # This can use a timedelta because it doesn't span a day
        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            hours=1,
        )

    """get_spp"""

    @pytest.mark.integration
    @pytest.mark.parametrize(
        "location_type",
        ["Trading Hub", "Resource Node", "Load Zone"],
    )
    def test_get_spp_dam_today_day_ahead_hourly(self, location_type):
        df = self.iso.get_spp(
            date="today",
            market=Markets.DAY_AHEAD_HOURLY,
            location_type=location_type,
        )
        # minimum interval start is beginning of day
        assert df["Interval Start"].min() == self.local_start_of_today()
        self._check_ercot_spp(df, Markets.DAY_AHEAD_HOURLY, location_type)

    @pytest.mark.integration
    def test_get_spp_dam_range(self):
        today = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).normalize()

        two_days_ago = self._days_ago(2)

        df = self.iso.get_spp(
            start=two_days_ago,
            end=today,
            market=Markets.DAY_AHEAD_HOURLY,
            location_type="Load Zone",
        )

        # two unique days
        # should be today and yesterday since published one day ahead
        assert set(df["Interval Start"].dt.date.unique()) == {
            today.date(),
            today.date() - pd.Timedelta(days=1),
        }
        self._check_ercot_spp(df, Markets.DAY_AHEAD_HOURLY, "Load Zone")

    @pytest.mark.integration
    def test_get_spp_real_time_range(self):
        # The last interval of a day is published two minutes after midnight
        midnight = self._days_ago(1)
        one_hour_earlier = midnight - pd.Timedelta(hours=1)

        df = self.iso.get_spp(
            start=one_hour_earlier,
            end=midnight,
            market=Markets.REAL_TIME_15_MIN,
            location_type="Load Zone",
        )

        # should be 4 intervals in last hour
        assert (df.groupby("Location")["Interval Start"].count() == 4).all()
        assert df["Interval End"].min() > one_hour_earlier
        assert df["Interval End"].max() <= midnight

        self._check_ercot_spp(df, Markets.REAL_TIME_15_MIN, "Load Zone")

    @pytest.mark.integration
    def test_get_spp_real_time_past_day(self):
        date = self._days_ago(2)

        df = self.iso.get_spp(
            date=date.date(),
            market=Markets.REAL_TIME_15_MIN,
            location_type="Trading Hub",
            verbose=True,
        )

        assert df["Interval Start"].min() == date
        assert df["Interval End"].max() == self._days_ago(1)

    @pytest.mark.integration
    def test_get_spp_real_time_handles_all_location_types(self):
        start = self._days_ago(1)
        df = self.iso.get_spp(
            start=start,
            end=start + pd.Timedelta(minutes=30),
            market=Markets.REAL_TIME_15_MIN,
            verbose=True,
        )

        assert set(df["Location Type"].unique()) == {
            "Resource Node",
            "Load Zone DC Tie",
            "Load Zone DC Tie Energy Weighted",
            "Trading Hub",
            "Load Zone Energy Weighted",
            "Load Zone",
        }

    @pytest.mark.integration
    def test_get_spp_day_ahead_handles_all_location_types(self):
        today = pd.Timestamp.now(tz=self.iso.default_timezone).date()
        yesterday = today - pd.Timedelta(days=1)
        df = self.iso.get_spp(
            date=yesterday,
            market=Markets.DAY_AHEAD_HOURLY,
            verbose=True,
        )

        assert set(df["Location Type"].unique()) == {
            "Resource Node",
            "Load Zone DC Tie",
            "Trading Hub",
            "Load Zone",
        }

    @pytest.mark.integration
    def test_get_spp_rtm_historical(self):
        rtm = self.iso.get_rtm_spp(2020)
        assert isinstance(rtm, pd.DataFrame)
        assert len(rtm) > 0

    def test_get_rtm_spp_separates_energy_weighted_load_zones(self):
        file = pd.DataFrame(
            {
                "Delivery Date": ["01/01/2026"] * 2,
                "Delivery Hour": [1, 1],
                "Delivery Interval": [1, 1],
                "Repeated Hour Flag": ["N", "N"],
                "Settlement Point Name": ["LZ_AEN", "LZ_AEN"],
                "Settlement Point Type": ["LZ", "LZEW"],
                "Settlement Point Price": [24.40, 24.41],
            },
        )
        settlement_points = pd.DataFrame({"RESOURCE_NODE": ["A4_DGR1_RN"]})
        with (
            mock.patch.object(self.iso, "_get_document"),
            mock.patch("gridstatus.ercot.utils.get_zip_file"),
            mock.patch("gridstatus.ercot.pd.read_excel", return_value={"Jan": file}),
            mock.patch.object(
                self.iso,
                "_get_settlement_point_mapping",
                return_value=settlement_points,
            ),
        ):
            df = self.iso.get_rtm_spp(2026).set_index("Location")

        assert df["SPP"].to_dict() == {"LZ_AEN": 24.40, "LZ_AEN_EW": 24.41}
        assert df["Location Type"].to_dict() == {
            "LZ_AEN": "Load Zone",
            "LZ_AEN_EW": "Load Zone Energy Weighted",
        }

    """get_60_day_sced_disclosure"""

    @pytest.mark.integration
    def test_get_60_day_sced_disclosure_historical(self):
        date = self._days_ago(65).date()

        with (
            api_vcr.use_cassette(
                f"test_get_60_day_sced_disclosure_historical_{date}",
            ),
            mock.patch(
                "gridstatus.ercot.utils.get_zip_folder",
                side_effect=get_shortened_zip_folder,
            ),
        ):
            df_dict = self.iso.get_60_day_sced_disclosure(date=date, process=True)

        check_60_day_sced_disclosure(df_dict)

        for key in [
            SCED_LOAD_RESOURCE_KEY,
            SCED_GEN_RESOURCE_KEY,
            SCED_ESR_KEY,
            SCED_RESOURCE_AS_OFFERS_KEY,
        ]:
            assert df_dict[key]["SCED Timestamp"].dt.date.unique().tolist() == [date]
        assert df_dict[SCED_SMNE_KEY]["Interval Time"].dt.date.unique()[0] == date

        gen_resource = df_dict[SCED_GEN_RESOURCE_KEY]
        assert gen_resource["Telemetered Net Output"].notna().any()

        # Verify offer curves are parsed
        esr = df_dict[SCED_ESR_KEY]
        for column in [
            "SCED1 Offer Curve",
            "SCED2 Offer Curve",
            "SCED TPO Offer Curve",
        ]:
            assert esr[column].map(lambda curve: isinstance(curve, list)).any()

    @pytest.mark.integration
    def test_get_60_day_sced_disclosure_range(self):
        days_ago_66 = self._days_ago(66).date()
        days_ago_65 = self._days_ago(65).date()

        with (
            api_vcr.use_cassette(
                f"test_get_60_day_sced_disclosure_range_{days_ago_66}_{days_ago_65}",
            ),
            mock.patch(
                "gridstatus.ercot.utils.get_zip_folder",
                side_effect=get_shortened_zip_folder,
            ),
        ):
            df_dict = self.iso.get_60_day_sced_disclosure(
                start=days_ago_66,
                end=days_ago_65
                + pd.Timedelta(days=1),  # add one day to end date since exclusive
                process=True,
                verbose=True,
            )

        check_60_day_sced_disclosure(df_dict)

        for key, column in [
            (SCED_LOAD_RESOURCE_KEY, "SCED Timestamp"),
            (SCED_GEN_RESOURCE_KEY, "SCED Timestamp"),
            (SCED_SMNE_KEY, "Interval Time"),
        ]:
            assert df_dict[key][column].dt.date.unique().tolist() == [
                days_ago_66,
                days_ago_65,
            ]

    # Downloads 1.6 GB of corrections to past days, which no longer change. The offline
    # test below covers how they replace the disclosure's own data.
    @pytest.mark.integration
    def test_get_sced_supplemental_data_reads_the_corrected_file(self):
        # ERCOT's corrected files are 1.5 GB, so read only the smallest. The test below
        # checks which files replace which data.
        date = pd.Timestamp("2025-12-10", tz=self.iso.default_timezone)
        load_resource = [
            dataset
            for dataset in Ercot._SCED_SUPPLEMENTAL_DATASETS
            if dataset[0] == SCED_LOAD_RESOURCE_KEY
        ]
        with mock.patch.object(Ercot, "_SCED_SUPPLEMENTAL_DATASETS", load_resource):
            df = self.iso._get_sced_supplemental_data(date, process=True)[
                SCED_LOAD_RESOURCE_KEY
            ]

        assert df.columns.tolist() == SCED_LOAD_RESOURCE_COLUMNS
        assert df["SCED Timestamp"].dt.date.unique().tolist() == [date.date()]
        assert df["Resource Name"].nunique() > 100
        # The first supplemental file ERCOT posted had no base points.
        assert df["Base Point"].notna().sum() > 10_000

    def test_60_day_sced_disclosure_supplemental_files_replace_disclosure(self):
        """For days ERCOT corrected, the ESR, gen, load and AS offer data come from the
        day's file in the supplemental zips, and only SMNE from the disclosure."""
        file_prefixes = {
            SCED_LOAD_RESOURCE_KEY: "60d_Load_Resource_Data_in_SCED",
            SCED_GEN_RESOURCE_KEY: "60d_SCED_Gen_Resource_Data",
            SCED_ESR_KEY: "60d_ESR_Data_in_SCED",
            SCED_RESOURCE_AS_OFFERS_KEY: "60d_SCED_Resource_AS_OFFERS",
        }
        supplemental_names = {
            "60d_Load_Resource_Data_in_SCED_02032026_thru_03062026_SUPPLEMENTAL": (
                SCED_LOAD_RESOURCE_KEY
            ),
            "60d_Gen_Resource_Data_in_SCED_02032026_thru_02182026_SUPPLEMENTAL": (
                SCED_GEN_RESOURCE_KEY
            ),
            "60d_ESR_Data_in_SCED_02032026_thru_02182026_SUPPLEMENTAL": SCED_ESR_KEY,
            "60d_SCED_Resource_AS_OFFERS_02032026_thru_04032026_SUPPLEMENTAL": (
                SCED_RESOURCE_AS_OFFERS_KEY
            ),
        }

        def sced_csv(source):
            return (
                "SCED Time Stamp,Repeated Hour Flag,Source\n"
                f"12/10/2025 00:00:15,N,{source}\n"
            )

        disclosure_name = "60_Day_SCED_Disclosure"
        archives = {
            disclosure_name: {
                f"{prefix}-08-FEB-26.csv": sced_csv("disclosure")
                for prefix in file_prefixes.values()
            }
            | {
                "60d_SCED_SMNE_GEN_RES-08-FEB-26.csv": (
                    "Interval Time,Interval Number,Resource Code,Source\n"
                    "12/10/2025 00:15:00,1,A,disclosure\n"
                ),
            },
        }
        for name, key in supplemental_names.items():
            archives[name] = {
                f"{file_prefixes[key]}-{day}-FEB-26.csv": sced_csv(
                    f"supplemental {day}",
                )
                for day in ["07", "08", "09"]
            }

        def get_documents(constructed_name_contains, **kwargs):
            return [
                Document(
                    url=constructed_name_contains,
                    publish_date=pd.Timestamp("2026-04-10", tz="US/Central"),
                    constructed_name=constructed_name_contains,
                    friendly_name=constructed_name_contains,
                    friendly_name_timestamp=None,
                ),
            ]

        def get_zip_folder(url, **kwargs):
            buffer = BytesIO()
            with ZipFile(buffer, "w") as archive:
                for file_name, content in archives[url].items():
                    archive.writestr(file_name, content)
            return ZipFile(buffer)

        with (
            mock.patch.object(self.iso, "_get_documents", side_effect=get_documents),
            mock.patch(
                "gridstatus.ercot.utils.get_zip_folder",
                side_effect=get_zip_folder,
            ),
        ):
            df_dict = self.iso.get_60_day_sced_disclosure("2025-12-10")

        for key in file_prefixes:
            assert df_dict[key]["Source"].tolist() == ["supplemental 08"], key
        assert df_dict[SCED_SMNE_KEY]["Source"].tolist() == ["disclosure"]

    def test_sced_resource_as_offers_supplemental_data(self):
        """The first run of three resources in ERCOT's corrected file, which holds two
        months and is too large to download here."""
        name = "60d_SCED_Resource_AS_OFFERS-01-APR-26.csv"
        archive = BytesIO()
        with ZipFile(archive, "w") as file:
            file.write(ERCOT_FIXTURES / name, name)
        date = pd.Timestamp("2026-01-31", tz=self.iso.default_timezone)

        with (
            mock.patch.object(
                self.iso,
                "_get_documents",
                return_value=[mock.Mock(publish_date=date)],
            ),
            mock.patch(
                "gridstatus.ercot.utils.get_zip_folder",
                return_value=ZipFile(archive),
            ),
        ):
            df = self.iso._get_sced_resource_as_offers_supplemental_data(
                date,
                process=True,
            )

        assert df.columns.tolist() == SCED_RESOURCE_AS_OFFERS_COLUMNS
        assert df["Resource Name"].nunique() == 3
        assert df["SCED Timestamp"].unique().tolist() == [
            pd.Timestamp("2026-01-31 00:00:18", tz=self.iso.default_timezone),
        ]

    @pytest.mark.parametrize(
        "source_column",
        ["Telemetered Net Output", "Telemetered Net Output "],
    )
    def test_sced_gen_telemetered_net_output_column(self, source_column):
        """Some days' files have a trailing space in the column name. Both spellings
        must be read, not replaced with nulls."""
        df = process_sced_gen(
            pd.DataFrame(
                {
                    "SCED Timestamp": [pd.Timestamp("2025-12-28", tz="US/Central")],
                    source_column: [12.5],
                },
            ),
        )

        assert df.columns.tolist() == SCED_GEN_RESOURCE_COLUMNS
        assert df["Telemetered Net Output"].tolist() == [12.5]

    """get_60_day_dam_disclosure"""

    @pytest.mark.integration
    def test_get_60_day_dam_disclosure(self):
        date = self._days_ago(65).date()

        with api_vcr.use_cassette(
            f"test_get_60_day_dam_disclosure_esr_{date}",
        ):
            df_dict = self.iso.get_60_day_dam_disclosure(date=date, process=True)

        assert DAM_ESR_KEY in df_dict
        dam_esr = df_dict[DAM_ESR_KEY]

        assert dam_esr.columns.tolist() == DAM_ESR_COLUMNS
        assert len(dam_esr) > 0
        assert dam_esr["Resource Type"].unique().tolist() == ["ESR"]

        # Verify offer curves are parsed
        assert (
            dam_esr["QSE submitted Curve"]
            .apply(
                lambda x: isinstance(x, list),
            )
            .any()
        )

        assert DAM_ESR_AS_OFFERS_KEY in df_dict
        dam_esr_as_offers = df_dict[DAM_ESR_AS_OFFERS_KEY]

        assert dam_esr_as_offers.columns.tolist() == DAM_ESR_AS_OFFERS_COLUMNS
        assert len(dam_esr_as_offers) > 0

        # Verify no duplicates
        assert not dam_esr_as_offers.duplicated(
            subset=[
                "Interval Start",
                "Interval End",
                "QSE",
                "DME",
                "Resource Name",
            ],
        ).any()

        # AS Only Awards/Offers (ENG-3684/ENG-3688) landed in the bundle on the
        # same 2025-12-06 operating day as ESR, so we check them here too.
        assert DAM_AS_ONLY_AWARDS_KEY in df_dict
        assert DAM_AS_ONLY_OFFERS_KEY in df_dict

        _check_dam_as_only_awards(df_dict[DAM_AS_ONLY_AWARDS_KEY])
        _check_dam_as_only_offers(df_dict[DAM_AS_ONLY_OFFERS_KEY])

        # Also check the other datasets are still present
        check_60_day_dam_disclosure(df_dict)

        # The source names two nonspin products, "ONLINE NONSPIN" and "OFFLINE
        # NONSPIN". Reading only the first word of a name leaves their curves null.
        for key, products in [
            (DAM_GEN_RESOURCE_AS_OFFERS_KEY, ["ONLINE NONSPIN", "OFFLINE NONSPIN"]),
            (DAM_LOAD_RESOURCE_AS_OFFERS_KEY, ["ONLINE NONSPIN"]),
            (DAM_ESR_AS_OFFERS_KEY, ["ONLINE NONSPIN"]),
        ]:
            for product in products:
                self._check_nonspin_offer_curve(
                    df_dict[key],
                    f"{product} Offer Curve",
                    key,
                )

    def _check_nonspin_offer_curve(self, df, column_name, dataset_name):
        """Verify a NONSPIN offer curve column has valid data."""
        assert df[column_name].notna().any(), (
            f"{column_name} should have non-null values in {dataset_name}"
        )
        curve = df[column_name].dropna().iloc[0]
        assert isinstance(curve, list)
        assert len(curve) > 0
        assert len(curve[0]) == 2

    @pytest.mark.integration
    def test_get_sara(self):
        columns = [
            "Unit Name",
            "Generation Interconnection Project Code",
            "Unit Code",
            "County",
            "Fuel",
            "Zone",
            "In Service Year",
            "Installed Capacity Rating",
            "Summer Capacity (MW)",
            "New Planned Project Additions to Report",
        ]
        df = self.iso.get_sara(verbose=True)
        assert df.shape[0] > 0
        assert df.columns.tolist() == columns

    @pytest.mark.integration
    def test_spp_real_time_parse_retry_file_name(self):
        assert parse_timestamp_from_friendly_name(
            "SPPHLZNP6905_retry_20230608_1545_csv",
        ) == pd.Timestamp("2023-06-08 15:45:00-0500", tz="US/Central")

        assert parse_timestamp_from_friendly_name(
            "SPPHLZNP6905_20230608_1545_csv",
        ) == pd.Timestamp("2023-06-08 15:45:00-0500", tz="US/Central")

    def test_parse_timestamp_from_friendly_name_dst_end(self):
        # Files from both 1am hours on November 1, 2026. ERCOT adds xhr to the names
        # of files from the repeated hour.
        assert parse_timestamp_from_friendly_name(
            "SCEDSYSLAMBDANP6322_20261101_010023_csv",
        ) == pd.Timestamp("2026-11-01 06:00:23", tz="UTC")
        assert parse_timestamp_from_friendly_name(
            "SCEDSYSLAMBDANP6322_20261101_010023_xhr_csv",
        ) == pd.Timestamp("2026-11-01 07:00:23", tz="UTC")
        assert parse_timestamp_from_friendly_name(
            "SPPHLZNP6905_20261101_0115_csv",
        ) == pd.Timestamp("2026-11-01 06:15", tz="UTC")
        assert parse_timestamp_from_friendly_name(
            "SPPHLZNP6905_20261101_0115_xhr_csv",
        ) == pd.Timestamp("2026-11-01 07:15", tz="UTC")

    def test_get_documents_friendly_name_timestamps_dst_end(self):
        # Listing entries for SCED system lambda on November 1, 2026
        listing = {
            "ListDocsByRptTypeRes": {
                "DocumentList": [
                    {
                        "Document": {
                            "FriendlyName": "SCEDSYSLAMBDANP6322_20261101_010023_xhr_csv",
                            "ConstructedName": "cdr.00013114.0000000000000000.20261101.010026589.SCEDSYSLAMBDANP6322_20261101_010023_xhr_csv.zip",
                            "DocID": "1293324664",
                            "PublishDate": "2026-11-01T01:00:26-06:00",
                        },
                    },
                    {
                        "Document": {
                            "FriendlyName": "SCEDSYSLAMBDANP6322_20261101_010023_csv",
                            "ConstructedName": "cdr.00013114.0000000000000000.20261101.010026575.SCEDSYSLAMBDANP6322_20261101_010023_csv.zip",
                            "DocID": "1293309693",
                            "PublishDate": "2026-11-01T01:00:25-06:00",
                        },
                    },
                    {
                        "Document": {
                            "FriendlyName": "SCEDSYSLAMBDANP6322_20261101_005521_csv",
                            "ConstructedName": "cdr.00013114.0000000000000000.20261101.005523461.SCEDSYSLAMBDANP6322_20261101_005521_csv.zip",
                            "DocID": "1293308281",
                            "PublishDate": "2026-11-01T00:55:23-06:00",
                        },
                    },
                ],
            },
        }

        # A fetch a minute after the first 1am run posted
        with mock.patch.object(self.iso, "_get_json", return_value=listing):
            docs = self.iso._get_documents(
                report_type_id=SCED_SYSTEM_LAMBDA_RTID,
                friendly_name_timestamp_after=pd.Timestamp(
                    "2026-11-01 05:55:21",
                    tz="UTC",
                ),
                friendly_name_timestamp_before=pd.Timestamp(
                    "2026-11-01 06:01:30",
                    tz="UTC",
                ),
            )

        assert [doc.friendly_name for doc in docs] == [
            "SCEDSYSLAMBDANP6322_20261101_010023_csv",
        ]
        assert docs[0].publish_date == pd.Timestamp("2026-11-01 06:00:25", tz="UTC")

    """get_unplanned_resource_outages"""

    def _check_unplanned_resource_outages(self, df):
        assert df.shape[0] >= 0

        assert df.columns.tolist() == [
            "Current As Of",
            "Publish Time",
            "Actual Outage Start",
            "Planned End Date",
            "Actual End Date",
            "Resource Name",
            "Resource Unit Code",
            "Fuel Type",
            "Outage Type",
            "Nature Of Work",
            "Available MW Maximum",
            "Available MW During Outage",
            "Effective MW Reduction Due to Outage",
        ]

        time_cols = [
            "Current As Of",
            "Publish Time",
            "Actual Outage Start",
            "Planned End Date",
            "Actual End Date",
        ]

        for col in time_cols:
            assert df[col].dt.tz.zone == self.iso.default_timezone

    @pytest.mark.integration
    def test_get_unplanned_resource_outages_historical_date(self):
        five_days_ago = self.local_start_of_today() - pd.DateOffset(days=5)
        df = self.iso.get_unplanned_resource_outages(date=five_days_ago)

        self._check_unplanned_resource_outages(df)

        assert df["Current As Of"].dt.date.unique() == [
            (five_days_ago - pd.DateOffset(days=3)).date(),
        ]
        assert df["Publish Time"].dt.date.unique() == [five_days_ago.date()]

    @pytest.mark.integration
    def test_get_unplanned_resource_outages_historical_range(self):
        start = self.local_start_of_today() - pd.DateOffset(6)

        df_2_days = self.iso.get_unplanned_resource_outages(
            start=start,
            end=start + pd.DateOffset(2),
        )

        self._check_unplanned_resource_outages(df_2_days)

        assert df_2_days["Current As Of"].dt.date.nunique() == 2
        assert (
            df_2_days["Current As Of"].min().date()
            == (start - pd.DateOffset(days=3)).date()
        )
        assert (
            df_2_days["Current As Of"].max().date()
            == (start - pd.DateOffset(days=2)).date()
        )

        assert df_2_days["Publish Time"].dt.date.nunique() == 2
        assert df_2_days["Publish Time"].min().date() == start.date()
        assert (
            df_2_days["Publish Time"].max().date() == (start + pd.DateOffset(1)).date()
        )

    """test get_highest_price_as_offer_selected"""

    def _check_highest_price_as_offer_selected(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Market",
            "QSE",
            "DME",
            "Resource Name",
            "AS Type",
            "Block Indicator",
            "Offered Price",
            "Total Offered Quantity",
            "Offered Quantities",
        ]

    @pytest.mark.parametrize(
        "date, hours",
        [("2025-12-05", 24), ("2025-11-02", 25), ("2025-03-09", 23)],
    )
    def test_get_highest_price_as_offer_selected(self, date, hours):
        """ERCOT no longer lists this report, which ended on 2025-12-05. Its rows have
        no repeated hour flag, and number the fall-back day's hours 1 to 25."""
        hours_ending = [hour for hour in range(1, 26) if hour <= max(hours, 24)]
        if hours == 23:
            hours_ending.remove(3)
        report = pd.DataFrame(
            {
                "Delivery Date": pd.Timestamp(date).strftime("%m/%d/%Y"),
                "Hour Ending": np.repeat(hours_ending, 2),
                "QSE": "QTEST",
                "DME": "DTEST",
                "Resource Name with Highest-Priced Offer Selected in DAM and SASMs": "R1",
                "AS Type": "ECRS",
                "Block Indicator": "V",
                "Offered Price": 10.0,
                "Offered Quantity": [1.0, 2.0] * hours,
            },
        )

        with (
            mock.patch.object(self.iso, "_get_document", return_value=None),
            mock.patch.object(self.iso, "read_doc", return_value=report),
        ):
            df = self.iso.get_highest_price_as_offer_selected(date)

        self._check_highest_price_as_offer_selected(df)
        start = pd.Timestamp(date, tz=self.iso.default_timezone)
        assert df["Interval Start"].tolist() == list(
            pd.date_range(start, periods=hours, freq="h"),
        )
        assert (df["Offered Price"] == 10).all()
        assert (df["Total Offered Quantity"] == 3).all()
        assert df["Offered Quantities"].map(sorted).tolist() == [[1.0, 2.0]] * hours

    """get_highest_price_as_offer_selected_dam"""

    def _check_highest_price_as_offer_selected_dam(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "QSE",
            "DME",
            "Resource Name",
            "AS Type",
            "Block Indicator",
            "Offered Price",
            "Total Offered Quantity",
            "Offered Quantities",
        ]

        for col in ["Interval Start", "Interval End"]:
            assert df.dtypes[col] == "datetime64[ns, US/Central]"

        for col in [
            "QSE",
            "DME",
            "Resource Name",
            "AS Type",
            "Block Indicator",
            "Offered Quantities",
        ]:
            assert df.dtypes[col] == "object"

        for col in ["Offered Price", "Total Offered Quantity"]:
            assert df.dtypes[col] == "float64"

    def test_get_highest_price_as_offer_selected_dam(self):
        # Test the new DAM-specific method
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(
            f"test_get_highest_price_as_offer_selected_dam_{date}.yaml",
        ):
            df = self.iso.get_highest_price_as_offer_selected_dam(date)

        assert df["Interval Start"].min() == date
        assert df["Interval Start"].max() == date + pd.DateOffset(days=1, hours=-1)
        assert df["Interval Start"].nunique() == self._hours_in_day(date)

        self._check_highest_price_as_offer_selected_dam(df)

    """get_highest_price_as_offer_selected_sced"""

    def _check_highest_price_as_offer_selected_sced(self, df):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "QSE",
            "DME",
            "Resource Name",
            "AS Type",
            "Offered Price",
            "Total Offered Quantity",
            "Offered Quantities",
        ]

        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"

        for col in [
            "QSE",
            "DME",
            "Resource Name",
            "AS Type",
            "Offered Quantities",
        ]:
            assert df.dtypes[col] == "object"

        for col in ["Offered Price", "Total Offered Quantity"]:
            assert df.dtypes[col] == "float64"

    def test_get_highest_price_as_offer_selected_sced(self):
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(
            f"test_get_highest_price_as_offer_selected_sced_{date}.yaml",
        ):
            df = self.iso.get_highest_price_as_offer_selected_sced(date)

        # This is a SCED dataset so data points are not on 5 minute intervals
        assert df["SCED Timestamp"].nunique() >= 288
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

        self._check_highest_price_as_offer_selected_sced(df)

    """get_3_day_highest_price_bids_selected_sced"""

    def _check_3_day_highest_price_bids_selected_sced(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "QSE",
            "DME",
            "Load Resource",
            "Highest Price Dispatched by SCED",
            "Proxy Extension",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        for col in ["QSE", "DME", "Load Resource", "Proxy Extension"]:
            assert df.dtypes[col] == "object"
        assert df.dtypes["Highest Price Dispatched by SCED"] == "float64"
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=5)
        ).all()
        assert set(df["Proxy Extension"].unique()).issubset({"Yes", "No"})

    def test_get_3_day_highest_price_bids_selected_sced(self):
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(
            f"test_get_3_day_highest_price_bids_selected_sced_{date}.yaml",
        ):
            df = self.iso.get_3_day_highest_price_bids_selected_sced(date)

        self._check_3_day_highest_price_bids_selected_sced(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

    """get_3_day_highest_price_offered_sced"""

    def _check_3_day_highest_price_offered_sced(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "QSE",
            "DME",
            "Generation Resource",
            "LMP",
            "Proxy Extension",
            "Power Balance Penalty Flag",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        for col in [
            "QSE",
            "DME",
            "Generation Resource",
            "Proxy Extension",
            "Power Balance Penalty Flag",
        ]:
            assert df.dtypes[col] == "object"
        assert df.dtypes["LMP"] == "float64"
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=5)
        ).all()
        assert set(df["Proxy Extension"].unique()).issubset({"Yes", "No"})
        assert set(df["Power Balance Penalty Flag"].unique()).issubset({"Yes", "No"})

    def test_get_3_day_highest_price_offered_sced(self):
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(
            f"test_get_3_day_highest_price_offered_sced_{date}.yaml",
        ):
            df = self.iso.get_3_day_highest_price_offered_sced(date)

        self._check_3_day_highest_price_offered_sced(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

    """get_as_reports"""

    def test_get_as_reports_names_its_replacement(self):
        with pytest.raises(ValueError, match="use get_as_reports_dam"):
            self.iso.get_as_reports("2025-12-06")

    def test_get_as_reports_earlier_files_are_gone(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_as_reports("2025-12-05")

    """get_as_reports_dam"""

    def _check_as_reports_dam(self, df):
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Cleared"] == "float64"
        assert df.dtypes["Self Arranged"] == "float64"
        assert df.dtypes["Offer Curve"] == "object"

        # Check that AS Type contains expected products
        expected_products = {
            "REGUP",
            "REGDN",
            "NSPIN",
            "ECRSS",
            "ECRSM",
            "NSPNM",
            "RRSFFR",
            "RRSPFR",
            "RRSUFR",
        }

        actual_products = set(df["AS Type"])
        assert expected_products == actual_products

        # Check that offer curves are lists of [MW, Price] pairs
        offer_curves = df["Offer Curve"].dropna()
        if len(offer_curves) > 0:
            first_curve = offer_curves.iloc[0]
            assert isinstance(first_curve, list)
            if first_curve:
                assert all(isinstance(x, list) and len(x) == 2 for x in first_curve)

    def test_get_as_reports_dam(self):
        """Test get_as_reports_dam method - long format with AS Type column"""
        start = self._days_ago(4)

        with api_vcr.use_cassette(
            f"test_get_as_reports_dam_{start}.yaml",
        ):
            df = self.iso.get_as_reports_dam(start=start)

        self._check_as_reports_dam(df)

        assert df["Interval Start"].dt.date.unique() == start.date()

    """get_as_reports_sced"""

    def _check_as_reports_sced(self, df):
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Offer Curve"] == "object"

        # Check that AS Type contains expected products
        expected_products = {
            "REGUP",
            "REGDN",
            "NSPIN",
            "ECRSS",
            "ECRSM",
            "NSPNM",
            "RRSFFR",
            "RRSPFR",
            "RRSUFR",
        }
        actual_products = set(df["AS Type"])
        assert expected_products == actual_products

        # Check that offer curves are lists of [MW, Price] pairs
        first_curve = df["Offer Curve"].iloc[0]
        assert isinstance(first_curve, list)
        if first_curve:
            assert all(isinstance(x, list) and len(x) == 2 for x in first_curve)

    def test_get_as_reports_sced(self):
        """Test get_as_reports_sced method for SCED ancillary service offers"""
        # SCED AS reports started on December 5, 2025
        # The report posts two days later, some time after midnight
        test_date = self._days_ago(3)

        with api_vcr.use_cassette(
            f"test_get_as_reports_sced_{test_date}.yaml",
        ):
            df = self.iso.get_as_reports_sced(date=test_date)

        self._check_as_reports_sced(df)

        assert df["SCED Timestamp"].dt.date.unique() == test_date.date()

    def test_highest_price_as_offer_selected_sced_dst_end(self):
        """SCED runs whose timestamp occurs in only one 1 AM hour are placed with
        the SCED AS reports' flags. A timestamp shared by both hours is omitted."""
        raw = pd.DataFrame(
            {
                "SCED Timestamp": [
                    "11/01/2026 00:55:20",
                    "11/01/2026 01:00:23",
                    "11/01/2026 01:05:20",
                    "11/01/2026 01:05:21",
                    "11/01/2026 02:00:19",
                ],
                "QSE": "QSE1",
                "DME": "DME1",
                "Resource Name with Highest - Priced AS Offer Selected in SCED": "R1",
                "AS Type": "ECRS",
                "Offered Quantity": [1.0, 2.0, 3.0, 4.0, 5.0],
                "Offered Price": 10.0,
            },
        )
        flags = pd.DataFrame(
            {
                "SCED Timestamp": pd.to_datetime(
                    [
                        "2026-11-01 01:00:23",
                        "2026-11-01 01:00:23",
                        "2026-11-01 01:05:20",
                        "2026-11-01 01:05:21",
                    ],
                ),
                "Repeated Hour Flag": ["N", "Y", "Y", "N"],
            },
        )

        with (
            mock.patch.object(self.iso, "read_doc", return_value=raw),
            pytest.warns(UserWarning, match="Omitting 1 SCED"),
        ):
            df = self.iso._handle_highest_price_as_offer_selected_file(
                doc=None,
                market="sced",
                get_repeated_hour_flags=lambda: flags,
            )

        assert df["SCED Timestamp"].tolist() == [
            pd.Timestamp("2026-11-01 00:55:20", tz="-05:00"),
            pd.Timestamp("2026-11-01 01:05:21", tz="-05:00"),
            pd.Timestamp("2026-11-01 01:05:20", tz="-06:00"),
            pd.Timestamp("2026-11-01 02:00:19", tz="-06:00"),
        ]
        assert df["Total Offered Quantity"].tolist() == [1.0, 4.0, 3.0, 5.0]

    def test_handle_as_reports_sced_file_dst_end(self):
        """Runs in the two 1 AM hours on a DST end day stay separate, even when
        they share a wall-clock timestamp."""
        csv = (
            "SCED Timestamp,Repeated Hour Flag,MW Offered,REGUP Offer Price\n"
            "11/01/2026 00:55:20,N,10,1.5\n"
            "11/01/2026 01:00:23,N,10,2.5\n"
            "11/01/2026 01:00:23,N,20,3.5\n"
            "11/01/2026 01:05:21,N,10,4.5\n"
            "11/01/2026 01:00:23,Y,30,5.5\n"
            "11/01/2026 01:05:20,Y,30,6.5\n"
            "11/01/2026 02:00:19,N,40,7.5\n"
        )
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("2day_Agg_SCED_AS_Offers_REGUP-03-NOV-26.csv", csv)

        df = self.iso._handle_as_reports_sced_file(ZipFile(buffer))

        assert df.columns.tolist() == ["SCED Timestamp", "AS Type", "Offer Curve"]
        assert df["SCED Timestamp"].astype(str).tolist() == [
            "2026-11-01 00:55:20-05:00",
            "2026-11-01 01:00:23-05:00",
            "2026-11-01 01:05:21-05:00",
            "2026-11-01 01:00:23-06:00",
            "2026-11-01 01:05:20-06:00",
            "2026-11-01 02:00:19-06:00",
        ]
        assert df["Offer Curve"].tolist() == [
            [[10, 1.5]],
            [[10, 2.5], [20, 3.5]],
            [[10, 4.5]],
            [[30, 5.5]],
            [[30, 6.5]],
            [[40, 7.5]],
        ]

    """get_aggregate_*_2_day"""

    def _check_aggregate_gen_summary_2_day(self, df):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "Area",
            "Sum Base Point Non IRR",
            "Sum Base Point WGR",
            "Sum Base Point PVGR",
            "Sum Base Point Remaining Res",
            "Sum Gen Telem MW",
            "Sum Base Point ESR",
            "Sum Base Point ESR Charging",
            "Sum Base Point ESR Discharging",
        ]
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert set(df["Area"]) == {"Houston", "North", "South", "System", "West"}
        assert not df.duplicated(subset=["SCED Timestamp", "Area"]).any()
        assert len(df) > 0

    def _check_aggregate_load_summary_2_day(self, df):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "Area",
            "Sum Telem Gen MW",
            "Sum Telem DC Tie MW",
            "Agg Load Summary",
        ]
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert set(df["Area"]) == {"Houston", "North", "South", "System", "West"}
        assert not df.duplicated(subset=["SCED Timestamp", "Area"]).any()
        assert len(df) > 0

    def _check_aggregate_output_schedule_2_day(self, df):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "Area",
            "Sum LSL Output Schedule",
            "Sum HSL Output Schedule",
            "Sum Output Schedule",
        ]
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert set(df["Area"]) == {"Houston", "North", "South", "System", "West"}
        assert not df.duplicated(subset=["SCED Timestamp", "Area"]).any()
        assert len(df) > 0

    def test_get_aggregate_gen_summary_2_day(self):
        date = self._days_ago(4)

        with api_vcr.use_cassette(
            f"test_get_aggregate_gen_summary_2_day_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_gen_summary_2_day(date)

        self._check_aggregate_gen_summary_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]
        assert df["Sum Base Point ESR"].notna().any()

    def test_get_aggregate_load_summary_2_day(self):
        date = self._days_ago(4)

        with api_vcr.use_cassette(
            f"test_get_aggregate_load_summary_2_day_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_load_summary_2_day(date)

        self._check_aggregate_load_summary_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

    def test_get_aggregate_output_schedule_2_day(self):
        date = self._days_ago(4)

        with api_vcr.use_cassette(
            f"test_get_aggregate_output_schedule_2_day_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_output_schedule_2_day(date)

        self._check_aggregate_output_schedule_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

    """get_reported_outages"""

    @pytest.mark.integration
    def test_get_reported_outages(self):
        df = self.iso.get_reported_outages()

        assert df.columns.tolist() == [
            "Time",
            "Combined Unplanned",
            "Combined Planned",
            "Combined Total",
            "Dispatchable Unplanned",
            "Dispatchable Planned",
            "Dispatchable Total",
            "Renewable Unplanned",
            "Renewable Planned",
            "Renewable Total",
        ]

        # The day of the latest reading and the six days before it. The first reading of
        # a day is a minute after midnight.
        assert df["Time"].max() >= self.local_now() - pd.Timedelta(minutes=15)
        assert df["Time"].min() <= df["Time"].max().normalize() - pd.DateOffset(
            days=6,
            minutes=-5,
        )

        assert (
            df["Combined Total"] == (df["Combined Unplanned"] + df["Combined Planned"])
        ).all()

        assert (
            df["Dispatchable Total"]
            == (df["Dispatchable Unplanned"] + df["Dispatchable Planned"])
        ).all()

        assert (
            df["Renewable Total"]
            == (df["Renewable Unplanned"] + df["Renewable Planned"])
        ).all()

    """get_hourly_resource_outage_capacity"""

    @pytest.mark.integration
    def test_get_hourly_resource_outage_capacity(self):
        cols = [
            "Publish Time",
            "Time",
            "Interval Start",
            "Interval End",
            "Total Resource MW Zone South",
            "Total Resource MW Zone North",
            "Total Resource MW Zone West",
            "Total Resource MW Zone Houston",
            "Total Resource MW",
            "Total IRR MW Zone South",
            "Total IRR MW Zone North",
            "Total IRR MW Zone West",
            "Total IRR MW Zone Houston",
            "Total IRR MW",
            "Total New Equip Resource MW Zone South",
            "Total New Equip Resource MW Zone North",
            "Total New Equip Resource MW Zone West",
            "Total New Equip Resource MW Zone Houston",
            "Total New Equip Resource MW",
        ]

        # test specific hour
        date = pd.Timestamp.now(tz=self.iso.default_timezone) - pd.Timedelta(
            days=1,
        )
        df = self.iso.get_hourly_resource_outage_capacity(date)

        assert df.shape[0] >= 0
        assert df.columns.tolist() == cols

        # test date range
        end = date.floor("h")
        start = end - pd.Timedelta(
            hours=3,
        )
        df = self.iso.get_hourly_resource_outage_capacity(
            start=start,
            end=end,
            verbose=True,
        )

        assert df.shape[0] >= 0
        assert df.columns.tolist() == cols
        assert df["Publish Time"].nunique() == 3

    """get_planned_outage_capacity_7_day"""

    PLANNED_OUTAGE_CAPACITY_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "POL Non IRR Non PUN",
        "Approved POL Non IRR Non PUN",
        "Received POL Non IRR Non PUN",
        "POL IRR",
        "Approved POL IRR",
        "Received POL IRR",
        "POL ESR",
        "Approved POL ESR",
        "Received POL ESR",
    ]

    def _check_planned_outage_capacity(self, df):
        assert df.columns.tolist() == self.PLANNED_OUTAGE_CAPACITY_COLUMNS

        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Publish Time"] == "datetime64[s, US/Central]"

        assert not df.duplicated(
            subset=["Publish Time", "Interval Start"],
        ).any()

        assert df.equals(
            df.sort_values(["Interval Start", "Publish Time"]).reset_index(drop=True),
        )

    def test_get_planned_outage_capacity_7_day(self):
        end = (
            pd.Timestamp.now(tz=self.iso.default_timezone) - pd.Timedelta(days=1)
        ).floor("h")
        start = end - pd.Timedelta(hours=3)

        with api_vcr.use_cassette(
            f"test_get_planned_outage_capacity_7_day_{start}_{end}.yaml",
        ):
            df = self.iso.get_planned_outage_capacity_7_day(
                date=start,
                end=end,
                verbose=True,
            )

        self._check_planned_outage_capacity(df)

        assert df["Publish Time"].nunique() == 3
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    """get_planned_outage_capacity_future"""

    def test_get_planned_outage_capacity_future(self):
        start = self._days_ago(1)
        end = self.local_start_of_today()

        with api_vcr.use_cassette(
            f"test_get_planned_outage_capacity_future_{start}_{end}.yaml",
        ):
            df = self.iso.get_planned_outage_capacity_future(
                date=start,
                end=end,
                verbose=True,
            )

        self._check_planned_outage_capacity(df)

        assert df["Publish Time"].nunique() >= 1
        # Daily intervals are day-aligned. A fixed 24h delta does not hold across
        # DST transitions, so we check that each interval spans one calendar day.
        assert (df["Interval Start"] == df["Interval Start"].dt.normalize()).all()
        assert (
            df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
        ).all()
        assert (df["Interval Start"] > end).all()

    """get_wind_actual_and_forecast_hourly"""

    def _check_hourly_wind_report(self, df, geographic_data=False):
        assert (
            df.columns.tolist() == WIND_ACTUAL_AND_FORECAST_COLUMNS
            if not geographic_data
            else WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS
        )

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    @pytest.mark.integration
    def test_get_wind_actual_and_forecast_hourly_historical_date(self):
        date = self._days_ago(1)
        df = self.iso.get_wind_actual_and_forecast_hourly(date.date(), verbose=True)

        self._check_hourly_wind_report(df)

        assert df["Publish Time"].nunique() == self._hours_in_day(date)
        assert df["Publish Time"].min().hour == 0
        assert df["Publish Time"].max().hour == 23

    @pytest.mark.integration
    def test_get_wind_actual_and_forecast_hourly_historical_date_range(self):
        start = self._days_ago(3)
        end = start + pd.Timedelta(hours=2)
        df = self.iso.get_wind_actual_and_forecast_hourly(start, end, verbose=True)

        self._check_hourly_wind_report(df)

        assert df["Publish Time"].nunique() == 2
        assert df["Publish Time"].min().hour == 0
        assert df["Publish Time"].max().hour == 1

    """get_wind_actual_and_forecast_by_geographical_region_hourly"""

    def test_get_wind_actual_and_forecast_by_geographical_region_hourly_historical_date_range(
        self,
    ):
        start = self._days_ago(3)
        end = start + pd.Timedelta(hours=2)

        with api_vcr.use_cassette(
            f"test_get_wind_actual_and_forecast_by_geographical_region_hourly_historical_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_wind_actual_and_forecast_by_geographical_region_hourly(
                start,
                end,
                verbose=True,
            )

        self._check_hourly_wind_report(df, geographic_data=True)

        assert df["Publish Time"].nunique() == 2
        assert df["Publish Time"].min().hour == 0
        assert df["Publish Time"].max().hour == 1

    """get_solar_actual_and_forecast_hourly"""

    def test_get_solar_actual_and_forecast_hourly_historical_date_range(self):
        start = self._days_ago(3)
        end = start + pd.Timedelta(hours=2)

        with api_vcr.use_cassette(
            f"test_get_solar_actual_and_forecast_hourly_historical_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_solar_actual_and_forecast_hourly(start, end, verbose=True)

        self._check_hourly_solar_report(df)

        assert df["Publish Time"].nunique() == 2
        assert df["Publish Time"].min().hour == 0
        assert df["Publish Time"].max().hour == 1

    """get_solar_actual_and_forecast_by_geographical_region_hourly"""

    def _check_hourly_solar_report(self, df, geographic_data=False):
        assert (
            df.columns.tolist() == SOLAR_ACTUAL_AND_FORECAST_COLUMNS
            if not geographic_data
            else SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS
        )
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    @pytest.mark.integration
    def test_get_solar_actual_and_forecast_by_geographical_region_hourly_historical_date_range(
        self,
    ):
        start = self._days_ago(3)
        end = start + pd.Timedelta(hours=2)
        df = self.iso.get_solar_actual_and_forecast_by_geographical_region_hourly(
            start,
            end,
            verbose=True,
        )

        self._check_hourly_solar_report(df, geographic_data=True)

        assert df["Publish Time"].nunique() == 2
        assert df["Publish Time"].min().hour == 0
        assert df["Publish Time"].max().hour == 1

    """get_storage"""

    def test_get_storage_historical(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_historical()

    def test_get_storage_today(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_today()

    """get_price_corrections"""

    def _before_last_two_price_corrections(
        self,
        report_type_id: int,
        name: str,
    ) -> pd.Timestamp:
        """A time just before the two newest correction files. ERCOT lists months of
        corrections, and two files are enough to test reading and combining them."""
        documents = self.iso._get_documents(
            report_type_id=report_type_id,
            constructed_name_contains=name,
            extension="csv",
        )
        publish_dates = sorted(document.publish_date for document in documents)
        return publish_dates[-2:][0] - pd.Timedelta(seconds=1)

    def test_get_rtm_price_corrections(self):
        with api_vcr.use_cassette("test_get_rtm_price_corrections.yaml"):
            try:
                df = self.iso.get_rtm_price_corrections(
                    rtm_type="RTM_SPP",
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_SPP",
                    ),
                )
            except NoDataFoundException:
                pytest.skip("No RTM_SPP price correction files currently listed")

        cols = [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "SPP Original",
            "SPP Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

    def test_get_dam_price_corrections(self):
        with api_vcr.use_cassette("test_get_dam_price_corrections.yaml"):
            try:
                df = self.iso.get_dam_price_corrections(dam_type="DAM_SPP")
            except NoDataFoundException:
                pytest.skip("No DAM_SPP price correction files currently listed")

        cols = [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "SPP Original",
            "SPP Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

    def test_dam_electrical_bus_price_corrections(self):
        file = pd.DataFrame(
            {
                "DeliveryDate": ["11/16/2026"],
                "DeliveryHour": [23],
                "ElectricBusName": ["L_MOULTO8_2Y"],
                "LMPOriginal": [49.50],
                "LMPCorrected": [49.45],
                "PriceCorrectionTime": ["11/18/2026 10:00:00"],
                "DSTFlag": ["N"],
            },
        )

        with (
            mock.patch.object(self.iso, "_get_documents", return_value=[]),
            mock.patch.object(
                self.iso,
                "read_docs",
                return_value=self.iso.parse_doc(file),
            ),
        ):
            df = self.iso.get_dam_price_corrections(dam_type="DAM_EBLMP")

        assert df.columns.tolist() == [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "LMP Original",
            "LMP Corrected",
        ]
        row = df.iloc[0]
        assert row["Interval Start"] == pd.Timestamp(
            "2026-11-16 22:00",
            tz=self.iso.default_timezone,
        )
        assert row["Location"] == "L_MOULTO8_2Y"
        assert row["Location Type"] == "Electrical Bus"
        assert (row["LMP Original"], row["LMP Corrected"]) == (49.50, 49.45)

    @pytest.mark.parametrize(
        "rtm_type, file, expected_column",
        [
            (
                "RTM_SPLMP",
                {
                    "SCEDTimestamp": ["08/30/2026 09:25:18"],
                    "SettlementPoint": ["HB_NORTH"],
                    "LMPOriginal": [16.13],
                    "LMPCorrected": [15.66],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"],
                    "DSTFlag": ["N"],
                },
                "LMP Corrected",
            ),
            (
                "RTM_EBLMP",
                {
                    "SCEDTimestamp": ["08/30/2026 09:25:18"],
                    "ElectricalBus": ["0001"],
                    "CappedLMPOriginal": [15.90],
                    "UncappedLMPOriginal": [15.90],
                    "CappedLMPCorrected": [15.66],
                    "UncappedLMPCorrected": [16],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"],
                    "RepeatedHourFlag": ["N"],
                },
                "LMP Corrected",
            ),
            (
                "RTM_ShadowPrice",
                {
                    "SCEDTimestamp": ["08/30/2026 09:25:00"],
                    "ConstrID": [1],
                    "ConstrName": ["138_ALV_NAL_1"],
                    "ContingencyName": ["SMDOPHR5"],
                    "ShadowPriceOrig": [0.00],
                    "ShadowPriceCorrected": [2.62],
                    "LimitOrig": [392.9],
                    "LimitCorrected": [392.3],
                    "ValueOriginal": [373.3],
                    "ValueCorrected": [392.3],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"],
                    "DSTFlag": ["N"],
                },
                "Shadow Price Corrected",
            ),
            (
                "RTM_SOGPRICE",
                {
                    "DeliveryDate": ["08/30/2026"],
                    "DeliveryHour": [10],
                    "DeliveryInterval": [1],
                    "ResourceType": ["SODG"],
                    "ResourceName": ["19599_1_PV_A1"],
                    "MeterName": ["10443720004133031"],
                    "PriceOriginal": [15.66],
                    "PriceCorrected": [15.68],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"],
                    "DSTFlag": ["N"],
                },
                "Price Corrected",
            ),
        ],
    )
    def test_rtm_price_corrections_supports_each_file_type(
        self,
        rtm_type,
        file,
        expected_column,
    ):
        def read_doc(doc, parse=True, **kwargs):
            df = pd.DataFrame(file)
            return self.iso.parse_doc(df) if parse else df

        document = mock.Mock(publish_date=pd.Timestamp("2026-09-01", tz="US/Central"))
        settlement_points = pd.DataFrame({"RESOURCE_NODE": ["A4_DGR1_RN"]})
        with (
            mock.patch.object(self.iso, "_get_documents", return_value=[document]),
            mock.patch.object(self.iso, "read_doc", side_effect=read_doc),
            mock.patch.object(
                self.iso,
                "_get_settlement_point_mapping",
                return_value=settlement_points,
            ),
        ):
            df = self.iso.get_rtm_price_corrections(rtm_type=rtm_type)

        assert len(df) == 1
        assert expected_column in df.columns

    def test_get_mcpc_dam_price_corrections(self):
        """Test DAM AS Price Corrections (MCPC)."""
        with api_vcr.use_cassette("test_get_mcpc_dam_price_corrections.yaml"):
            try:
                df = self.iso.get_mcpc_dam_price_corrections()
            except NoDataFoundException:
                pytest.skip("No DAM_MCPC price correction files currently listed")

        cols = [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC Original",
            "MCPC Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_object_dtype(df["AS Type"])
        assert pd.api.types.is_float_dtype(df["MCPC Original"])
        assert pd.api.types.is_float_dtype(df["MCPC Corrected"])

    def test_get_mcpc_sced_price_corrections(self):
        """Test SCED AS Price Corrections (MCPC)."""
        with api_vcr.use_cassette("test_get_mcpc_sced_price_corrections.yaml"):
            try:
                df = self.iso.get_mcpc_sced_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_MCPC_SCED",
                    ),
                )
            except NoDataFoundException:
                pytest.skip("No RTM_MCPC_SCED price correction files currently listed")

        cols = [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC Original",
            "MCPC Corrected",
            "Uncapped MCPC Original",
            "Uncapped MCPC Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["SCED Timestamp"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_object_dtype(df["AS Type"])
        assert pd.api.types.is_float_dtype(df["MCPC Original"])
        assert pd.api.types.is_float_dtype(df["MCPC Corrected"])
        assert df.dtypes["Uncapped MCPC Original"] == "float64"
        assert df.dtypes["Uncapped MCPC Corrected"] == "float64"

        assert (df["Interval Start"] == df["SCED Timestamp"].dt.floor("5min")).all()
        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=5)
        ).all()
        assert not df.duplicated(
            subset=["SCED Timestamp", "AS Type", "Price Correction Time"],
        ).any()

    def test_mcpc_sced_price_corrections_file_layouts(self):
        """ERCOT lists corrections for a few months and there can be none, so this
        reads rows of its files from before and after September 1, 2026."""
        before = pd.DataFrame(
            {
                "SCEDTimestamp": ["07/13/2026 09:15:19"],
                "ASType": ["REGDN"],
                "MCPCOriginal": [0.05],
                "MCPCCorrected": [0.03],
                "PriceCorrectionTime": ["07/15/2026 16:00:00"],
                "RepeatedHourFlag": ["N"],
            },
        )
        after = pd.DataFrame(
            {
                "SCEDTimestamp": ["08/30/2026 09:15:19"],
                "ASType": ["REGDN"],
                "CappedMCPCOriginal": [0.05],
                "UncappedMCPCOriginal": [0.06],
                "CappedMCPCCorrected": [0.03],
                "UncappedMCPCCorrected": [0.04],
                "PriceCorrectionTime": ["09/01/2026 16:00:00"],
                "RepeatedHourFlag": ["N"],
            },
        )
        with mock.patch.object(self.iso, "read_doc", side_effect=[before, after]):
            df = self.iso._handle_mcpc_sced_price_corrections([None, None])

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-07-13 09:15", tz=self.iso.default_timezone),
            pd.Timestamp("2026-08-30 09:15", tz=self.iso.default_timezone),
        ]
        assert df["MCPC Original"].tolist() == [0.05, 0.05]
        assert df["MCPC Corrected"].tolist() == [0.03, 0.03]
        assert df["Uncapped MCPC Original"].isna().tolist() == [True, False]
        assert df["Uncapped MCPC Corrected"].iloc[1] == 0.04

    def test_get_mcpc_spp_real_time_price_corrections(self):
        """Test Real Time AS Price Corrections (MCPC) at settlement intervals."""
        with api_vcr.use_cassette("test_get_mcpc_spp_real_time_price_corrections.yaml"):
            try:
                df = self.iso.get_mcpc_spp_real_time_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_MCPC_SPP",
                    ),
                )
            except NoDataFoundException:
                pytest.skip(
                    "No RTM_MCPC_SPP price correction files currently listed",
                )

        cols = [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC Original",
            "MCPC Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_object_dtype(df["AS Type"])
        assert pd.api.types.is_float_dtype(df["MCPC Original"])
        assert pd.api.types.is_float_dtype(df["MCPC Corrected"])

        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=15)
        ).all()
        assert not df.duplicated(
            subset=["Interval Start", "AS Type", "Price Correction Time"],
        ).any()

    def test_get_shadow_price_real_time_price_corrections(self):
        """Test SCED Shadow Price Corrections."""
        with api_vcr.use_cassette(
            "test_get_shadow_price_real_time_price_corrections.yaml",
        ):
            try:
                df = self.iso.get_shadow_price_real_time_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_ShadowPrice",
                    ),
                )
            except NoDataFoundException:
                pytest.skip(
                    "No RTM_ShadowPrice price correction files currently listed",
                )

        cols = [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "Constraint ID",
            "Constraint Name",
            "Contingency Name",
            "Shadow Price Original",
            "Shadow Price Corrected",
            "Limit Original",
            "Limit Corrected",
            "Value Original",
            "Value Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["SCED Timestamp"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_integer_dtype(df["Constraint ID"])
        assert pd.api.types.is_object_dtype(df["Constraint Name"])
        assert pd.api.types.is_object_dtype(df["Contingency Name"])
        assert pd.api.types.is_float_dtype(df["Shadow Price Original"])
        assert pd.api.types.is_float_dtype(df["Shadow Price Corrected"])
        assert pd.api.types.is_float_dtype(df["Limit Original"])
        assert pd.api.types.is_float_dtype(df["Limit Corrected"])
        assert pd.api.types.is_float_dtype(df["Value Original"])
        assert pd.api.types.is_float_dtype(df["Value Corrected"])

        assert (df["Interval Start"] == df["SCED Timestamp"].dt.floor("5min")).all()
        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=5)
        ).all()
        assert not df.duplicated(
            subset=[
                "SCED Timestamp",
                "Constraint ID",
                "Contingency Name",
                "Price Correction Time",
            ],
        ).any()

    def test_get_sog_price_real_time_price_corrections(self):
        """Test Settlement Only Generator Price Corrections."""
        with api_vcr.use_cassette(
            "test_get_sog_price_real_time_price_corrections.yaml",
        ):
            try:
                df = self.iso.get_sog_price_real_time_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_SOGPRICE",
                    ),
                )
            except NoDataFoundException:
                pytest.skip(
                    "No RTM_SOGPRICE price correction files currently listed",
                )

        cols = [
            "Price Correction Time",
            "Interval Start",
            "Interval End",
            "Resource Type",
            "Resource Name",
            "Meter Name",
            "Price Original",
            "Price Corrected",
        ]

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_object_dtype(df["Resource Type"])
        assert pd.api.types.is_object_dtype(df["Resource Name"])
        assert pd.api.types.is_float_dtype(df["Price Original"])
        assert pd.api.types.is_float_dtype(df["Price Corrected"])

        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=15)
        ).all()
        assert not df.duplicated(
            subset=[
                "Interval Start",
                "Resource Name",
                "Meter Name",
                "Price Correction Time",
            ],
        ).any()

    def _check_lmp_price_corrections(self, df, electrical_bus: bool = False):
        cols = [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "LMP Original",
            "LMP Corrected",
        ]

        if electrical_bus:
            cols.extend(["Uncapped LMP Original", "Uncapped LMP Corrected"])

        assert df.shape[0] > 0
        assert df.columns.tolist() == cols

        assert pd.api.types.is_datetime64_any_dtype(df["Price Correction Time"])
        assert pd.api.types.is_datetime64_any_dtype(df["SCED Timestamp"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
        assert pd.api.types.is_float_dtype(df["LMP Original"])
        assert pd.api.types.is_float_dtype(df["LMP Corrected"])

        if electrical_bus:
            assert df.dtypes["Uncapped LMP Original"] == "float64"
            assert df.dtypes["Uncapped LMP Corrected"] == "float64"

        assert (df["Interval Start"] == df["SCED Timestamp"].dt.floor("5min")).all()
        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=5)
        ).all()
        # NB: no uniqueness assertion on (SCED Timestamp, Location,
        # Price Correction Time) — source files can carry multiple rows for
        # the same key and they are returned as-is.

    def test_get_lmp_by_settlement_point_price_corrections(self):
        """Test LMP Price Corrections by settlement point."""
        with api_vcr.use_cassette(
            "test_get_lmp_by_settlement_point_price_corrections.yaml",
        ):
            try:
                df = self.iso.get_lmp_by_settlement_point_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_SPLMP",
                    ),
                )
            except NoDataFoundException:
                pytest.skip(
                    "No RTM_SPLMP price correction files currently listed",
                )

        self._check_lmp_price_corrections(df)

        assert set(df["Location Type"].unique()) <= {
            "Trading Hub",
            "Load Zone",
            "Load Zone DC Tie",
            "Resource Node",
        }

    def test_get_lmp_by_bus_price_corrections(self):
        """Test LMP Price Corrections by electrical bus."""
        with api_vcr.use_cassette(
            "test_get_lmp_by_bus_price_corrections.yaml",
        ):
            try:
                df = self.iso.get_lmp_by_bus_price_corrections(
                    published_after=self._before_last_two_price_corrections(
                        RTM_PRICE_CORRECTIONS_RTID,
                        "RTM_EBLMP",
                    ),
                )
            except NoDataFoundException:
                pytest.skip(
                    "No RTM_EBLMP price correction files currently listed",
                )

        self._check_lmp_price_corrections(df, electrical_bus=True)

        assert (df["Location Type"] == "Electrical Bus").all()

    def test_price_corrections_published_after_filters_documents(self):
        """A far-future published_after excludes every listed document, so every
        getter raises NoDataFoundException without downloading any files."""
        published_after = pd.Timestamp("2100-01-01", tz=self.iso.default_timezone)

        fetchers = [
            lambda: self.iso.get_dam_price_corrections(
                dam_type="DAM_SPP",
                published_after=published_after,
            ),
            lambda: self.iso.get_rtm_price_corrections(
                rtm_type="RTM_SPP",
                published_after=published_after,
            ),
            lambda: self.iso.get_mcpc_dam_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_mcpc_sced_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_mcpc_spp_real_time_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_shadow_price_real_time_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_sog_price_real_time_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_lmp_by_settlement_point_price_corrections(
                published_after=published_after,
            ),
            lambda: self.iso.get_lmp_by_bus_price_corrections(
                published_after=published_after,
            ),
        ]

        with api_vcr.use_cassette(
            "test_price_corrections_published_after_filters_documents.yaml",
        ):
            for fetch in fetchers:
                with pytest.raises(NoDataFoundException):
                    fetch()

    """get_system_wide_actuals"""

    @pytest.mark.integration
    def test_get_system_wide_actual_load_for_date(self):
        yesterday = pd.Timestamp.now(
            tz=self.iso.default_timezone,
        ).date() - pd.Timedelta(
            days=1,
        )
        df = self.iso.get_system_wide_actual_load(yesterday)

        # 1 Hour of data
        assert df.shape[0] == 4
        assert df["Interval Start"].min() == pd.Timestamp(
            yesterday,
            tz=self.iso.default_timezone,
        )

        cols = ["Time", "Interval Start", "Interval End", "Demand"]
        assert df.columns.tolist() == cols

    @pytest.mark.integration
    def test_get_system_wide_actual_load_date_range(self):
        midnight = self._days_ago(1)
        start = midnight - pd.Timedelta(hours=2)
        end = midnight + pd.Timedelta(hours=2)

        df = self.iso.get_system_wide_actual_load(start=start, end=end, verbose=True)

        cols = ["Time", "Interval Start", "Interval End", "Demand"]

        assert df["Interval Start"].tolist() == list(
            pd.date_range(start, end, freq="15min", inclusive="left"),
        )
        assert df.columns.tolist() == cols

    @pytest.mark.integration
    def test_get_system_wide_actual_load_today(self):
        # The first hour is published at 1:05 AM
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_system_wide_actual_load("today")
            today = self.local_start_of_today()

        cols = ["Time", "Interval Start", "Interval End", "Demand"]

        assert df["Interval Start"].min() == today
        # 1 Hour of data
        assert df.shape[0] == 4
        assert df.columns.tolist() == cols

    """get_short_term_system_adequacy"""

    def _check_short_term_system_adequacy(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Capacity Generation Resource South",
            "Capacity Generation Resource North",
            "Capacity Generation Resource West",
            "Capacity Generation Resource Houston",
            "Capacity Load Resource South",
            "Capacity Load Resource North",
            "Capacity Load Resource West",
            "Capacity Load Resource Houston",
            "Offline Available MW South",
            "Offline Available MW North",
            "Offline Available MW West",
            "Offline Available MW Houston",
            "Available Capacity Generation",
            "Available Capacity Reserve",
            "Capacity Generation Resource Total",
            "Capacity Load Resource Total",
            "Offline Available MW Total",
            "Capacity Reg Up Total",
            "Capacity Reg Down Total",
            "Capacity RRS Total",
            "Capacity ECRS Total",
            "Capacity NSPIN Total",
            "Capacity Reg Up RRS Total",
            "Capacity Reg Up RRS ECRS Total",
            "Capacity Reg Up RRS ECRS NSPIN Total",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    @pytest.mark.integration
    def test_get_short_term_system_adequacy_historical_range(self):
        # Two hours, which the method splits into one request each
        start = self._days_ago(15)
        end = start + pd.Timedelta(hours=2)
        df = self.iso.get_short_term_system_adequacy(
            start=start,
            end=end,
        )

        assert df["Publish Time"].nunique() >= 2
        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == start + pd.DateOffset(days=7)

        self._check_short_term_system_adequacy(df)

    """get_temperature_forecast_by_weather_zone"""

    def _check_temperature_forecast_by_weather_zone(self, df):
        assert (
            df.columns.tolist()
            == [
                "Interval Start",
                "Interval End",
                "Publish Time",
            ]
            + self.weather_zone_columns
        )

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    temperature_forecast_start_offset = -pd.DateOffset(days=3)
    temperature_forecast_end_offset = pd.DateOffset(days=9)

    def _assert_temperature_forecast_start_window(
        self,
        df: pd.DataFrame,
        anchor: pd.Timestamp,
    ) -> None:
        expected_start = (
            self.local_start_of_day(anchor) + self.temperature_forecast_start_offset
        )
        assert (
            expected_start
            <= df["Interval Start"].min()
            <= expected_start + pd.Timedelta(hours=1)
        )

    def _assert_temperature_forecast_end_window(
        self,
        df: pd.DataFrame,
        anchor: pd.Timestamp,
    ) -> None:
        expected_end = (
            self.local_start_of_day(anchor) + self.temperature_forecast_end_offset
        )
        assert (
            expected_end
            <= df["Interval End"].max()
            <= expected_end + pd.Timedelta(hours=1)
        )

    def _assert_temperature_forecast_window(
        self,
        df: pd.DataFrame,
        anchor: pd.Timestamp,
    ) -> None:
        self._assert_temperature_forecast_start_window(df, anchor)
        self._assert_temperature_forecast_end_window(df, anchor)
        assert df["Interval End"].max() - df["Interval Start"].min() == pd.Timedelta(
            days=12,
        )

    @pytest.mark.integration
    def test_get_temperature_forecast_by_weather_zone_today(self):
        # Published at 5 AM
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_temperature_forecast_by_weather_zone("today")
            today = self.local_today()
        self._check_temperature_forecast_by_weather_zone(df)

        assert df["Publish Time"].dt.date.unique().tolist() == [today]
        self._assert_temperature_forecast_window(df, today)

    @pytest.mark.integration
    def test_get_temperature_forecast_by_weather_zone_historical_date(self):
        date = self.local_today() - pd.DateOffset(days=22)
        df = self.iso.get_temperature_forecast_by_weather_zone(date)

        assert df["Publish Time"].nunique() == 1
        self._assert_temperature_forecast_window(df, date)
        self._check_temperature_forecast_by_weather_zone(df)

    @pytest.mark.integration
    def test_get_temperature_forecast_by_weather_zone_historical_range(self):
        start = self.local_today() - pd.DateOffset(days=24)
        end = self.local_today() - pd.DateOffset(days=21)

        df = self.iso.get_temperature_forecast_by_weather_zone(
            start=start,
            end=end,
        )

        assert df["Publish Time"].nunique() == 3
        self._assert_temperature_forecast_start_window(df, start)
        self._assert_temperature_forecast_end_window(
            df,
            end - pd.DateOffset(days=1),
        )
        self._check_temperature_forecast_by_weather_zone(df)

    def test_get_temperature_forecast_by_weather_zone_dst_end_2025(self) -> None:
        dst_raw_data = pd.DataFrame(
            {
                "DeliveryDate": ["11/02/2025"] * 4,
                "HourEnding": ["01:00", "02:00", "03:00", "03:00"],
                "Coast": [63.3, 124.3, 60.9, 60.9],
                "East": [58.0, 113.0, 55.0, 55.0],
                "FarWest": [60.0, 114.0, 54.0, 54.0],
                "North": [57.0, 111.0, 54.0, 54.0],
                "NorthCentral": [60.0, 116.25, 56.25, 56.25],
                "SouthCentral": [63.5, 120.5, 58.0, 58.0],
                "Southern": [71.4, 140.6, 68.8, 68.8],
                "West": [59.0, 112.8, 54.2, 54.2],
                "DSTFlag": ["N", "N", "Y", "N"],
            },
        )

        doc = Document(
            url="https://example.com",
            publish_date=pd.Timestamp("2025-10-26 05:00:00", tz="US/Central"),
            constructed_name="test",
            friendly_name="test",
            friendly_name_timestamp=None,
        )

        with mock.patch.object(self.iso, "read_doc", return_value=dst_raw_data):
            df = self.iso._handle_temperature_forecast_by_weather_zone_docs([doc])

        self._check_temperature_forecast_by_weather_zone(df)

        repeated_hour_cdt = pd.Timestamp("2025-11-02 01:00:00-0500", tz="US/Central")
        repeated_hour_cst = pd.Timestamp("2025-11-02 01:00:00-0600", tz="US/Central")
        assert (df["Interval Start"] == repeated_hour_cdt).any()
        assert (df["Interval Start"] == repeated_hour_cst).any()

    """parse_doc"""

    def test_parse_doc_works_on_dst_data(self):
        data_string = """DeliveryDate,TimeEnding,Demand,DSTFlag
        03/13/2016,01:15,26362.1563,N
        03/13/2016,01:30,26123.679,N
        03/13/2016,01:45,25879.7454,N
        03/13/2016,03:00,25668.166,N
        """
        # Read the data into a DataFrame
        df = pd.read_csv(StringIO(data_string))

        df = self.iso.parse_doc(df)

        assert df["Interval Start"].min() == pd.Timestamp(
            "2016-03-13 01:00:00-0600",
            tz="US/Central",
        )
        assert df["Interval Start"].max() == pd.Timestamp(
            "2016-03-13 01:45:00-0600",
            tz="US/Central",
        )

        assert df["Interval End"].min() == pd.Timestamp(
            "2016-03-13 01:15:00-0600",
            tz="US/Central",
        )
        # Note the hour jump due to DST
        assert df["Interval End"].max() == pd.Timestamp(
            "2016-03-13 03:00:00-0500",
            tz="US/Central",
        )

    def test_parse_doc_works_on_dst_end(self):
        data_string = """DeliveryDate,TimeEnding,Demand,DSTFlag
        11/06/2016,01:15,28907.1315,N
        11/06/2016,01:30,28595.5918,N
        11/06/2016,01:45,28266.6354,N
        11/06/2016,01:00,28057.502,N
        11/06/2016,01:15,27707.4798,Y
        11/06/2016,01:30,27396.1973,Y
        11/06/2016,01:45,27157.3464,Y
        11/06/2016,02:00,26981.778,Y
        """

        df = pd.read_csv(StringIO(data_string))

        df = self.iso.parse_doc(df)

        assert df["Interval Start"].min() == pd.Timestamp(
            "2016-11-06 00:45:00-0500",
            tz="US/Central",
        )

        assert df["Interval Start"].max() == pd.Timestamp(
            "2016-11-06 01:45:00-0600",
            tz="US/Central",
        )

        assert df["Interval End"].min() == pd.Timestamp(
            "2016-11-06 01:00:00-0500",
            tz="US/Central",
        )

        assert df["Interval End"].max() == pd.Timestamp(
            "2016-11-06 02:00:00-0600",
            tz="US/Central",
        )

    @pytest.mark.parametrize("hour_ending_format", ["{}", "{:02d}:00"])
    def test_parse_doc_fall_back_day_numbered_to_25(self, hour_ending_format):
        """The 60-day DAM disclosures number the fall-back day's hours 1 to 25 with
        no repeated hour flag. Each hour gets its own interval, and the next day
        is not shifted."""
        rows = [
            ("11/01/2025", hour_ending, resource)
            for hour_ending in range(1, 25)
            for resource in ["A", "B"]
        ]
        rows += [
            ("11/02/2025", hour_ending, resource)
            for hour_ending in range(1, 26)
            for resource in ["A", "B"]
        ]
        rows += [("11/03/2025", 1, resource) for resource in ["A", "B"]]
        df = pd.DataFrame(
            [
                (date, hour_ending_format.format(hour_ending), resource)
                for date, hour_ending, resource in rows
            ],
            columns=["Delivery Date", "Hour Ending", "Resource Name"],
        )

        df = self.iso.parse_doc(df)

        interval_starts = df["Interval Start"].dt.tz_convert("UTC")
        assert interval_starts.value_counts().eq(2).all()
        assert interval_starts.drop_duplicates().tolist() == list(
            pd.date_range(
                "2025-11-01 05:00",
                "2025-11-03 06:00",
                freq="h",
                tz="UTC",
            ),
        )
        fall_back_day = df[
            df["Interval Start"].dt.date == pd.Timestamp("2025-11-02").date()
        ]
        assert fall_back_day["Interval Start"].drop_duplicates().iloc[
            [1, 2, -1]
        ].tolist() == [
            pd.Timestamp("2025-11-02 01:00:00-0500", tz="US/Central"),
            pd.Timestamp("2025-11-02 01:00:00-0600", tz="US/Central"),
            pd.Timestamp("2025-11-02 23:00:00-0600", tz="US/Central"),
        ]
        assert (
            (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta(hours=1)).all()
        )

    def test_60_day_dam_disclosure_fall_back_day(self):
        """The disclosure files have no repeated hour flag, and their fall-back day
        hours are numbered 1 to 25."""
        csv = "Delivery Date,Hour Ending,Resource Name\n" + "".join(
            f"11/02/2025,{hour_ending},A\n" for hour_ending in range(1, 26)
        )
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("60d_DAM_Gen_Resource_Data-01-JAN-26.csv", csv)

        data = self.iso._handle_60_day_dam_disclosure(
            ZipFile(buffer),
            files_prefix={DAM_GEN_RESOURCE_KEY: "60d_DAM_Gen_Resource_Data-"},
        )

        assert data[DAM_GEN_RESOURCE_KEY]["Interval Start"].dt.tz_convert(
            "UTC",
        ).tolist() == list(
            pd.date_range("2025-11-02 05:00", "2025-11-03 05:00", freq="h", tz="UTC"),
        )

    def test_parse_doc_delivery_interval_timedelta(self):
        """Regression test for #227: parse_doc must handle DeliveryInterval
        data without using timedelta64[h] (unsupported in pandas >=2.0)."""
        data_string = """DeliveryDate,DeliveryHour,DeliveryInterval,SettlementPointName,SettlementPointType,SettlementPointPrice,DSTFlag
01/15/2023,1,1,HB_HOUSTON,HU,25.50,N
01/15/2023,1,2,HB_HOUSTON,HU,26.00,N
01/15/2023,1,3,HB_HOUSTON,HU,24.75,N
01/15/2023,1,4,HB_HOUSTON,HU,25.25,N
01/15/2023,2,1,HB_HOUSTON,HU,23.00,N
"""
        df = pd.read_csv(StringIO(data_string))
        df = self.iso.parse_doc(df)

        assert "Interval Start" in df.columns
        assert len(df) == 5

        # First interval: hour 0 (HourBeginning = DeliveryHour - 1 = 0),
        # interval 1 -> 00:00 CT
        assert df["Interval Start"].iloc[0] == pd.Timestamp(
            "2023-01-15 00:00:00-0600",
            tz="US/Central",
        )
        # Second interval of hour 1: 00:15 CT
        assert df["Interval Start"].iloc[1] == pd.Timestamp(
            "2023-01-15 00:15:00-0600",
            tz="US/Central",
        )
        # First interval of hour 2: 01:00 CT
        assert df["Interval Start"].iloc[4] == pd.Timestamp(
            "2023-01-15 01:00:00-0600",
            tz="US/Central",
        )

    """get_lmp"""

    lmp_columns = [
        "Interval Start",
        "Interval End",
        "SCED Timestamp",
        "Market",
        "Location",
        "Location Type",
        "LMP",
    ]

    @pytest.mark.integration
    def test_get_lmp_electrical_bus(self):
        columns = self.lmp_columns + ["Uncapped LMP"]

        start = self._days_ago(1)
        end = start + pd.Timedelta(minutes=15)
        df = self.iso.get_lmp(
            location_type=ELECTRICAL_BUS_LOCATION_TYPE,
            start=start,
            end=end,
            verbose=True,
        )

        assert df["Interval Start"].nunique() == 3
        assert df.columns.tolist() == columns
        assert df["SCED Timestamp"].min() >= start
        assert df["SCED Timestamp"].max() <= end

    def test_get_lmp_settlement_point_uses_mapping(self):
        start = self._days_ago(1)
        with api_vcr.use_cassette("test_get_lmp_settlement_point_uses_mapping.yaml"):
            df = self.iso.get_lmp(
                start=start,
                end=start + pd.Timedelta(minutes=15),
                location_type="Settlement Point",
                verbose=True,
            )
        assert df.columns.tolist() == self.lmp_columns
        assert df["Interval Start"].nunique() == 3
        assert df["Location Type"].notna().all()
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

    """get_lmp_by_bus_dam"""

    expected_lmp_by_bus_dam_columns = [
        "Interval Start",
        "Interval End",
        "Market",
        "Location",
        "Location Type",
        "LMP",
    ]

    def _check_lmp_by_bus_dam(self, df):
        assert df.columns.tolist() == self.expected_lmp_by_bus_dam_columns
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert (df["Market"] == Markets.DAY_AHEAD_HOURLY.value).all()
        assert (df["Location Type"] == ELECTRICAL_BUS_LOCATION_TYPE).all()
        assert df.dtypes["LMP"] == "float64"
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    def test_get_lmp_by_bus_dam_today(self):
        with api_vcr.use_cassette("test_get_lmp_by_bus_dam_today.yaml"):
            df = self.iso.get_lmp_by_bus_dam("today", verbose=True)
        self._check_lmp_by_bus_dam(df)
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self._days_ago(-1)
        assert df.shape[0] > 0

    def test_get_lmp_by_bus_dam_date_range(self):
        start = self._days_ago(5)
        end = self._days_ago(3)
        with api_vcr.use_cassette("test_get_lmp_by_bus_dam_date_range.yaml"):
            df = self.iso.get_lmp_by_bus_dam(start, end=end, verbose=True)
        self._check_lmp_by_bus_dam(df)
        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    def test_read_docs_retries_when_the_connection_is_dropped(self):
        """ERCOT sometimes closes the shared connection between two documents."""
        archive = BytesIO()
        with ZipFile(archive, "w") as file:
            file.writestr("document.csv", "value\n1\n")
        content = archive.getvalue()
        requested = []

        class DropsTheSecondRequest(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                requested.append(self.path)
                if len(requested) == 2:
                    self.close_connection = True
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), DropsTheSecondRequest) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            docs = [
                mock.Mock(url=f"http://127.0.0.1:{server.server_port}/{name}")
                for name in ("first", "second")
            ]
            df = self.iso.read_docs(docs, parse=False)
            server.shutdown()

        assert requested == ["/first", "/second", "/second"]
        assert df["value"].tolist() == [1, 1]

    def test_read_docs_return_empty_df(self):
        df = self.iso.read_docs(docs=[], empty_df=pd.DataFrame(columns=["test"]))

        assert df.shape[0] == 0
        assert df.columns.tolist() == ["test"]

    @staticmethod
    def _check_ercot_spp(df, market, location_type):
        """Common checks for SPP data:
        - Columns
        - One Market
        - One Location Type
        """
        cols = [
            "Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "Market",
            "SPP",
        ]
        assert df.shape[0] >= 0
        assert df.columns.tolist() == cols
        markets = df["Market"].unique()
        assert len(markets) == 1
        assert markets[0] == market.value

        location_types = df["Location Type"].unique()
        assert len(location_types) == 1
        assert location_types[0] == location_type

    def _check_dam_system_lambda(self, df):
        cols = [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Market",
            "System Lambda",
        ]
        assert df.shape[0] >= 0
        assert df.columns.tolist() == cols

        assert df["System Lambda"].dtype == float

    def test_get_documents_raises_exception_when_no_docs(self):
        with pytest.raises(NoDataFoundException):
            self.iso.get_load_forecast("2010-01-01")

    def test_documents_are_listed_and_read_with_given_session(self):
        session = RecordingSession()
        with api_vcr.use_cassette(
            "test_documents_are_listed_and_read_with_given_session.yaml",
        ):
            document = self.iso._get_document(
                report_type_id=DAM_SYSTEM_LAMBDA_RTID,
                constructed_name_contains="csv.zip",
                session=session,
            )
            df = self.iso.read_doc(document, parse=False, session=session)

        assert len(session.requested_urls) == 2
        assert "IceDocListJsonWS?reportTypeId=13113" in session.requested_urls[0]
        assert session.requested_urls[1] == document.url
        assert "SystemLambda" in df.columns

    @pytest.mark.integration
    def test_get_indicative_lmp_by_settlement_point(self):
        end = self._days_ago(1)
        date = end - pd.Timedelta(minutes=30)
        with api_vcr.use_cassette(
            f"test_get_indicative_lmp_historical_{date}_{end}.yaml",
        ):
            df = self.iso.get_indicative_lmp_by_settlement_point(date, end)

            assert df.columns.tolist() == [
                "RTD Timestamp",
                "Interval Start",
                "Interval End",
                "Location",
                "Location Type",
                "LMP",
            ]

            assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
            assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
            assert df.dtypes["LMP"] == "float64"
            assert (
                (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=5)
            ).all()
            assert df["Interval Start"].min() == date
            # Each run covers the two hours from its start, and the last run starts five
            # minutes before the end
            assert df["Interval End"].max() == end + pd.Timedelta(minutes=115)

    def test_handle_indicative_lmp_by_settlement_point_dst_end(self):
        """ERCOT labels both fall-back hour boundaries 02:00 and tells them apart with
        IntervalRepeatedHourFlag. Rows are HB_NORTH from the 2026-11-01 01:55 runs.
        """
        data_string = """RTDTimestamp,RepeatedHourFlag,IntervalId,IntervalEnding,IntervalRepeatedHourFlag,SettlementPoint,SettlementPointType,LMP
11/01/2026 01:55:03,N,1,11/01/2026 02:00:00,N,HB_NORTH,HU,53.63
11/01/2026 01:55:03,N,2,11/01/2026 01:05:00,Y,HB_NORTH,HU,44.82
11/01/2026 01:55:03,N,12,11/01/2026 01:55:00,Y,HB_NORTH,HU,38.76
11/01/2026 01:55:03,N,13,11/01/2026 02:00:00,Y,HB_NORTH,HU,38.73
11/01/2026 01:55:03,N,14,11/01/2026 02:05:00,N,HB_NORTH,HU,33.12
11/01/2026 01:55:03,Y,1,11/01/2026 02:00:00,Y,HB_NORTH,HU,57.62
11/01/2026 01:55:03,Y,2,11/01/2026 02:05:00,N,HB_NORTH,HU,36.35
"""
        df = self.iso._handle_indicative_lmp_by_settlement_point(
            pd.read_csv(StringIO(data_string)),
        )

        assert (df["Interval End"] - df["Interval Start"] == pd.Timedelta("5min")).all()
        df = df.sort_values(["RTD Timestamp", "Interval Start"])
        result = list(
            zip(
                df["RTD Timestamp"].dt.tz_convert("UTC"),
                df["Interval Start"].dt.tz_convert("UTC"),
                df["LMP"],
            ),
        )
        first_run = pd.Timestamp("2026-11-01 06:55:03", tz="UTC")
        second_run = pd.Timestamp("2026-11-01 07:55:03", tz="UTC")
        assert result == [
            (first_run, pd.Timestamp("2026-11-01 06:55", tz="UTC"), 53.63),
            (first_run, pd.Timestamp("2026-11-01 07:00", tz="UTC"), 44.82),
            (first_run, pd.Timestamp("2026-11-01 07:50", tz="UTC"), 38.76),
            (first_run, pd.Timestamp("2026-11-01 07:55", tz="UTC"), 38.73),
            (first_run, pd.Timestamp("2026-11-01 08:00", tz="UTC"), 33.12),
            (second_run, pd.Timestamp("2026-11-01 07:55", tz="UTC"), 57.62),
            (second_run, pd.Timestamp("2026-11-01 08:00", tz="UTC"), 36.35),
        ]

    """get_dam_total_energy_purchased"""

    def _check_dam_total_energy_purchased(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "Total",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()
        assert df["Total"].dtype == float
        assert df["Location"].dtype == object

    def test_get_dam_total_energy_purchased_today(self):
        with api_vcr.use_cassette(
            "test_get_dam_total_energy_purchased_today.yaml",
        ):
            df = self.iso.get_dam_total_energy_purchased("today")

        self._check_dam_total_energy_purchased(df)

        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df[
            "Interval Start"
        ].max() == self.local_start_of_today() + pd.DateOffset(days=1, hours=-1)

    def test_get_dam_total_energy_purchased_historical_date_range(self):
        start = self.local_today() - pd.DateOffset(days=8)
        end = start + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_dam_total_energy_purchased_historical_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_dam_total_energy_purchased(start, end)

        self._check_dam_total_energy_purchased(df)

        assert df["Interval Start"].min() == self.local_start_of_day(start)
        assert df["Interval Start"].max() == self.local_start_of_day(
            end,
        ) - pd.DateOffset(
            hours=1,
        )

    """get_dam_total_energy_sold"""

    def _check_dam_total_energy_sold(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "Total",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()
        assert df["Total"].dtype == float
        assert df["Location"].dtype == object

    def test_get_dam_total_energy_sold_today(self):
        with api_vcr.use_cassette(
            "test_get_dam_total_energy_sold_today.yaml",
        ):
            df = self.iso.get_dam_total_energy_sold("today")

        self._check_dam_total_energy_sold(df)

        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df[
            "Interval Start"
        ].max() == self.local_start_of_today() + pd.DateOffset(days=1, hours=-1)

    def test_get_dam_total_energy_sold_historical_date_range(self):
        start = self.local_today() - pd.DateOffset(days=15)
        end = start + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_dam_total_energy_sold_historical_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_dam_total_energy_sold(start, end)

        self._check_dam_total_energy_sold(df)

        assert df["Interval Start"].min() == self.local_start_of_day(start)
        assert df["Interval Start"].max() == self.local_start_of_day(
            end,
        ) - pd.DateOffset(hours=1)

    """get_cop_adjustment_period_snapshot_60_day"""

    def _check_cop_adjustment_period_snapshot_60_day(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Resource Name",
            "QSE",
            "Status",
            "High Sustained Limit",
            "Low Sustained Limit",
            "High Emergency Limit",
            "Low Emergency Limit",
            "Reg Up",
            "Reg Down",
            "RRS",
            "RRSPFR",
            "RRSFFR",
            "RRSUFR",
            "NSPIN",
            "ECRS",
            "Minimum SOC",
            "Maximum SOC",
            "Hour Beginning Planned SOC",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        assert df["Resource Name"].dtype == object
        assert df["QSE"].dtype == object

        # Column not in newer data so it's added as null
        assert df["RRS"].isnull().all()

        # Columns not in older data but should be present in newer data
        for col in [
            "High Sustained Limit",
            "Low Sustained Limit",
            "High Emergency Limit",
            "Low Emergency Limit",
            "Reg Up",
            "Reg Down",
            "RRSPFR",
            "RRSFFR",
            "RRSUFR",
            "NSPIN",
            "ECRS",
        ]:
            assert df[col].notnull().all()

    def test_get_cop_adjustment_period_snapshot_60_day_raises_error(self):
        with pytest.raises(ValueError):
            self.iso.get_cop_adjustment_period_snapshot_60_day(
                start=self.local_today() - pd.DateOffset(days=59),
                end=self.local_today(),
            )

    def test_get_cop_adjustment_period_snapshot_60_day_historical_date_range(self):
        # Must be at least 60 days in the past
        start = self.local_today() - pd.DateOffset(days=63)
        end = start + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_cop_adjustment_period_snapshot_60_day_historical_date_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_cop_adjustment_period_snapshot_60_day(start, end)

        self._check_cop_adjustment_period_snapshot_60_day(df)

        assert df["Interval Start"].min() == self.local_start_of_day(start)
        assert df["Interval Start"].max() == self.local_start_of_day(
            end,
        ) - pd.DateOffset(hours=1)

    """get_hourly_load_post_settlements"""

    def _check_hourly_load_post_settlements(self, df):
        """Common checks for hourly load post settlements data."""
        expected_columns = [
            "Interval Start",
            "Interval End",
            "Coast",
            "East",
            "Far West",
            "North",
            "North Central",
            "South",
            "South Central",
            "West",
            "ERCOT",
        ]

        assert df.columns.tolist() == expected_columns
        assert df.shape[0] > 0
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        # Check timezone
        assert df["Interval Start"].dt.tz.zone == self.iso.default_timezone
        assert df["Interval End"].dt.tz.zone == self.iso.default_timezone

        # Check numeric columns are numeric
        numeric_columns = [
            col
            for col in expected_columns
            if col not in ["Interval Start", "Interval End"]
        ]
        for col in numeric_columns:
            if col in df.columns:
                assert pd.api.types.is_numeric_dtype(df[col])

    @pytest.mark.parametrize("date, end", [("2010-03-01", "2010-08-02")])
    def test_get_hourly_load_post_settlements_xls(self, date, end):
        """Test getting historical data from the 2004-2016 era."""
        with api_vcr.use_cassette(
            "test_get_hourly_load_post_settlements_historical_2004_2016.yaml",
        ):
            df = self.iso.get_hourly_load_post_settlements(date, end)
        self._check_hourly_load_post_settlements(df)

        assert df["Interval Start"].min() == pd.Timestamp(date, tz="US/Central")
        assert df["Interval End"].max() == pd.Timestamp(end, tz="US/Central")

    @pytest.mark.parametrize("date, end", [("2023-07-01", "2023-08-02")])
    def test_get_hourly_load_post_settlements_zip(self, date, end):
        """Test getting modern data from the 2017-2025 era."""
        with api_vcr.use_cassette(
            "test_get_hourly_load_post_settlements_modern_2017_2025.yaml",
        ):
            df = self.iso.get_hourly_load_post_settlements(date, end)
        self._check_hourly_load_post_settlements(df)

        assert df["Interval Start"].min() == pd.Timestamp(date, tz="US/Central")
        assert df["Interval End"].max() == pd.Timestamp(end, tz="US/Central")

    @staticmethod
    def _fake_post_settlements_year(year):
        """A full year of hourly post settlements data, like one ERCOT file."""
        interval_start = pd.date_range(
            pd.Timestamp(f"{year}-01-01", tz="US/Central"),
            pd.Timestamp(f"{year + 1}-01-01", tz="US/Central"),
            freq="h",
            inclusive="left",
        )
        df = pd.DataFrame(
            {
                "Interval Start": interval_start,
                "Interval End": interval_start + pd.Timedelta(hours=1),
            },
        )
        for col in [
            "Coast",
            "East",
            "Far West",
            "North",
            "North Central",
            "South",
            "South Central",
            "West",
            "ERCOT",
        ]:
            df[col] = 1.0
        return df

    @pytest.mark.parametrize(
        "date, end, expected_years",
        [
            ("2023-07-01", "2023-08-02", [2023]),
            ("2023-12-31", "2024-01-01", [2023]),
            ("2022-11-15", "2024-02-10", [2022, 2023, 2024]),
        ],
    )
    def test_get_hourly_load_post_settlements_filters_to_range(
        self,
        date,
        end,
        expected_years,
    ):
        with mock.patch.object(
            self.iso,
            "_download_post_settlements_load_file",
            side_effect=self._fake_post_settlements_year,
        ) as mock_download:
            df = self.iso.get_hourly_load_post_settlements(date, end)

        assert [c.args[0] for c in mock_download.call_args_list] == expected_years
        self._check_hourly_load_post_settlements(df)
        assert df["Interval Start"].min() == pd.Timestamp(date, tz="US/Central")
        assert df["Interval End"].max() == pd.Timestamp(end, tz="US/Central")
        assert df["Interval Start"].is_unique
        assert df["Interval Start"].is_monotonic_increasing

    def test_get_hourly_load_post_settlements_range_after_last_published_month(self):
        """ERCOT's file for the current year ends a month or so in the past."""
        published = self._fake_post_settlements_year(2026)
        published = published[
            published["Interval Start"] < pd.Timestamp("2026-12-01", tz="US/Central")
        ]
        with (
            mock.patch.object(
                self.iso,
                "_download_post_settlements_load_file",
                return_value=published,
            ),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_hourly_load_post_settlements("2026-12-26", "2026-12-27")

    def test_get_hourly_load_post_settlements_single_date_returns_whole_year(self):
        with mock.patch.object(
            self.iso,
            "_download_post_settlements_load_file",
            side_effect=self._fake_post_settlements_year,
        ) as mock_download:
            df = self.iso.get_hourly_load_post_settlements("2023-03-15")

        assert [c.args[0] for c in mock_download.call_args_list] == [2023]
        assert df["Interval Start"].min() == pd.Timestamp("2023-01-01", tz="US/Central")
        assert df["Interval End"].max() == pd.Timestamp("2024-01-01", tz="US/Central")
        assert len(df) == 8760

    @pytest.mark.parametrize("date", [("2026-01-01")])
    def test_get_hourly_load_post_settlements_corrupt_zip_central_directory(
        self,
        date,
    ):
        """The 2026 Native_Load zip has a central directory whose CRC and
        sizes disagree with the local file header, so reading it falls back
        to the local file header metadata."""
        with api_vcr.use_cassette(
            "test_get_hourly_load_post_settlements_corrupt_zip_central_directory.yaml",
        ):
            df = self.iso.get_hourly_load_post_settlements(date)
        self._check_hourly_load_post_settlements(df)

        assert df["Interval Start"].min() == pd.Timestamp(date, tz="US/Central")

    @staticmethod
    def _post_settlements_file(hour_ending, ercot_load):
        """Rows as they are in ERCOT's file, with every zone set to one."""
        zones = ["COAST", "EAST", "FWEST", "NORTH", "NCENT", "SOUTH", "SCENT", "WEST"]
        return pd.DataFrame(
            {
                "Hour Ending": hour_ending,
                **{zone: 1.0 for zone in zones},
                "ERCOT": ercot_load,
            },
        )

    def test_post_settlements_load_keeps_repeated_hour_in_file_order(self):
        file = self._post_settlements_file(
            ["11/02/2025 01:00", "11/02/2025 02:00"]
            + ["11/02/2025 02:00 DST", "11/02/2025 03:00"],
            [41659.1, 40309.2, 39670.1, 39103.5],
        )

        df = self.iso._process_post_settlements_load_data(file)

        assert df["Interval Start"].astype(str).tolist() == [
            "2025-11-02 00:00:00-05:00",
            "2025-11-02 01:00:00-05:00",
            "2025-11-02 01:00:00-06:00",
            "2025-11-02 02:00:00-06:00",
        ]
        assert df["ERCOT"].tolist() == [41659.1, 40309.2, 39670.1, 39103.5]

    def test_post_settlements_load_keeps_hour_stored_as_datetime(self):
        # The 2022 file has one Excel datetime among its text dates
        file = self._post_settlements_file(
            ["11/30/2022 24:00", pd.Timestamp("2022-12-01 01:00"), "12/01/2022 02:00"],
            [43364.6, 42314.0, 41853.5],
        )

        df = self.iso._process_post_settlements_load_data(file)

        assert df["Interval Start"].dt.hour.tolist() == [23, 0, 1]
        assert df["ERCOT"].tolist() == [43364.6, 42314.0, 41853.5]

    def test_post_settlements_load_year_without_file(self):
        page = mock.Mock(content=b'<a href="/files/Native_Load_2026.zip">2026</a>')
        with (
            mock.patch("gridstatus.ercot.requests.get", return_value=page),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_hourly_load_post_settlements("2027-01-01")

    @pytest.mark.parametrize(
        "method",
        [
            "get_dam_asdc_aggregated",
            "get_lmp_by_bus_dam",
            "get_mcpc_dam",
            "get_shadow_prices_dam",
        ],
    )
    @pytest.mark.parametrize(
        ("date", "end", "delivery_days"),
        [
            ("2026-12-26 06:00", "2026-12-26 09:00", [26]),
            ("2026-12-26 18:00", "2026-12-27 00:00", [26]),
            ("2026-12-26 18:00", "2026-12-27 02:00", [26, 27]),
            ("2026-12-26", "2026-12-28", [26, 27]),
        ],
    )
    def test_dam_range_reads_the_report_of_each_delivery_day(
        self,
        method,
        date,
        end,
        delivery_days,
    ):
        """Reports are published around 1 PM on the day before delivery, so a range
        that covers part of a day used to miss the report for that day."""
        listing = {
            "ListDocsByRptTypeRes": {
                "DocumentList": [
                    {
                        "Document": {
                            "DocID": str(delivery_day),
                            "FriendlyName": "report_csv",
                            "ConstructedName": "report_csv.zip",
                            "PublishDate": f"2026-12-{delivery_day - 1}T13:00:00-06:00",
                        },
                    }
                    for delivery_day in range(24, 30)
                ],
            },
        }

        class StopBeforeDownload(Exception):
            pass

        with (
            mock.patch.object(self.iso, "_get_json", return_value=listing),
            mock.patch.object(
                self.iso,
                "read_docs",
                side_effect=StopBeforeDownload,
            ) as read_docs,
            pytest.raises(StopBeforeDownload),
        ):
            getattr(self.iso, method)(date, end=end, error="raise")

        documents = read_docs.call_args.args[0]
        assert [document.publish_date.day + 1 for document in documents] == (
            delivery_days
        )

    """get_mcpc_dam"""

    def _check_get_mcpc_dam(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["MCPC"] == "float64"
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()
        # 5 AS types * 24 hours = 120 rows per day
        assert set(df["AS Type"].unique()) == {"ECRS", "NSPIN", "REGDN", "REGUP", "RRS"}

    def test_get_mcpc_dam_today(self):
        with api_vcr.use_cassette("test_get_mcpc_dam_today.yaml"):
            df = self.iso.get_mcpc_dam("today", verbose=True)
        self._check_get_mcpc_dam(df)
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self._days_ago(-1)

    def test_get_mcpc_dam_date_range(self):
        start = self._days_ago(5)
        end = self._days_ago(3)
        with api_vcr.use_cassette("test_get_mcpc_dam_date_range.yaml"):
            df = self.iso.get_mcpc_dam(start, end=end, verbose=True)
        self._check_get_mcpc_dam(df)
        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    """get_shadow_prices_dam"""

    expected_shadow_prices_dam_columns = [
        "Interval Start",
        "Interval End",
        "Constraint ID",
        "Constraint Name",
        "Contingency Name",
        "Limiting Facility",
        "Constraint Limit",
        "Constraint Value",
        "Violation Amount",
        "Shadow Price",
        "From Station",
        "To Station",
        "From Station kV",
        "To Station kV",
    ]

    def _check_shadow_prices_dam(self, df):
        assert df.columns.tolist() == self.expected_shadow_prices_dam_columns
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert (
            df.loc[
                df["Contingency Name"] == "BASE CASE",
                "Limiting Facility",
            ]
            .isna()
            .all()
        )
        for col in [
            "Constraint Name",
            "Contingency Name",
            "From Station",
            "To Station",
        ]:
            assert df[col].dropna().str.strip().equals(df[col].dropna())

    def test_get_shadow_prices_dam_today(self):
        with api_vcr.use_cassette("test_get_shadow_prices_dam_today.yaml"):
            df = self.iso.get_shadow_prices_dam("today", verbose=True)
        self._check_shadow_prices_dam(df)
        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self._days_ago(-1)
        assert df.shape[0] > 0

    def test_get_shadow_prices_dam_date_range(self):
        start = self._days_ago(5)
        end = self._days_ago(3)
        with api_vcr.use_cassette("test_get_shadow_prices_dam_date_range.yaml"):
            df = self.iso.get_shadow_prices_dam(start, end=end, verbose=True)
        self._check_shadow_prices_dam(df)
        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    """get_mcpc_sced"""

    def _check_get_mcpc_sced(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "AS Type",
            "MCPC",
            "Uncapped MCPC",
        ]
        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["MCPC"] == "float64"
        assert df.dtypes["Uncapped MCPC"] == "float64"

    def test_get_mcpc_sced_date_range(self):
        # Choose a date range that spans two days to test we handle day transitions
        date, end = self._half_hour_each_side_of_midnight()

        assert date.date() != end.date()

        with api_vcr.use_cassette(
            f"test_get_mcpc_sced_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_mcpc_sced(date, end)

        self._check_get_mcpc_sced(df)

        assert df["SCED Timestamp"].min().date() == date.date()
        assert df["SCED Timestamp"].max().date() == end.date()

        # 1 hour / 5 minutes/interval = 12 intervals
        assert df["SCED Timestamp"].dt.floor("5min").nunique() == 12

    """get_mcpc_real_time_15_min"""

    def _check_get_mcpc_real_time_15_min(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["MCPC"] == "float64"

    def test_get_mcpc_real_time_15_min_date_range(self):
        # Choose a date range that spans two days to test we handle day transitions
        date, end = self._half_hour_each_side_of_midnight()

        assert date.date() != end.date()

        with api_vcr.use_cassette(
            f"test_get_mcpc_real_time_15_min_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_mcpc_real_time_15_min(date, end)

        self._check_get_mcpc_real_time_15_min(df)

        assert df["Interval Start"].min().date() == date.date()
        assert df["Interval Start"].max().date() == end.date()

        # 1 hour / 15 minutes/interval = 4 intervals
        assert df["Interval Start"].nunique() == 4

    """get_as_demand_curves_dam_and_sced"""

    def _check_get_as_demand_curves_dam_and_sced(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "AS Type",
            "Demand Curve Point",
            "Quantity",
            "Price",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Publish Time"] == "datetime64[s, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Demand Curve Point"] == "int64"
        assert df.dtypes["Quantity"] == "int64"
        assert df.dtypes["Price"] == "float64"

    def test_get_as_demand_curves_dam_and_sced_date_range(self):
        date = self._days_ago(2)
        end = self._days_ago(1)

        with api_vcr.use_cassette(
            f"test_get_as_demand_curves_dam_and_sced_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_demand_curves_dam_and_sced(date, end)

        self._check_get_as_demand_curves_dam_and_sced(df)

        assert df["Interval Start"].min() == date
        # Data extends into the future one day
        assert df["Interval Start"].max() == (
            end + pd.DateOffset(days=1) - pd.Timedelta(hours=1)
        )

    """get_dam_asdc_aggregated"""

    # Per NP4-19-CD documentation, the dataset advertises REGDN, REGUP, RRSPF,
    # RRSFF, RRSUF, ECRSS, and ECRSM; in practice the published files also
    # include the pre-ECRS NSPIN and NSPNM products.
    allowed_dam_asdc_aggregated_as_types = {
        "REGDN",
        "REGUP",
        "RRSPF",
        "RRSFF",
        "RRSUF",
        "ECRSS",
        "ECRSM",
        "NSPIN",
        "NSPNM",
    }

    def _check_get_dam_asdc_aggregated(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "Price",
            "Quantity",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Price"] == "float64"
        assert df.dtypes["Quantity"] == "float64"
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()
        assert set(df["AS Type"].unique()).issubset(
            self.allowed_dam_asdc_aggregated_as_types,
        )

    def test_get_dam_asdc_aggregated_date_range(self):
        date = self._days_ago(2)
        end = self._days_ago(1)

        with api_vcr.use_cassette(
            f"test_get_dam_asdc_aggregated_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_dam_asdc_aggregated(date, end)

        self._check_get_dam_asdc_aggregated(df)

        assert df["Interval Start"].min() == date
        assert df["Interval End"].max() == end

    """get_as_deployment_factors_projected"""

    def _check_as_deployment_factors_projected(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "AS Deployment Factors",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["AS Deployment Factors"] == "float64"

    def test_get_as_deployment_factors_projected_date_range(self):
        date = self._days_ago(2)
        end = self._days_ago(1)

        with api_vcr.use_cassette(
            f"test_get_as_deployment_factors_projected_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_deployment_factors_projected(date, end)

        self._check_as_deployment_factors_projected(df)

        # Data is projected for the next day
        assert df["Interval Start"].min() == date + pd.DateOffset(days=1)
        assert df["Interval Start"].max() == end + pd.DateOffset(days=1) - pd.Timedelta(
            hours=1,
        )

    """get_as_deployment_factors_weekly_ruc"""

    def _get_ruc_report(self, kind, period, run, published):
        column = "RUCTimestamp" if kind == "deployment_factors" else "RUCTimeStamp"
        frame = pd.DataFrame(
            {
                column: [run, run],
                "DeliveryDate": ["11/01/2026"] * 2,
                "HourEnding": ["02:00", "02:00"],
                "RepeatedHourFlag": ["N", "Y"],
                "ASType": ["ECRS"] * 2,
            },
        )
        if kind == "deployment_factors":
            frame["ASDeploymentFactors"] = [0.1, 0.2]
        else:
            frame["DemandCurvePoint"] = [1, 1]
            frame["Quantity"] = [10, 20]
            frame["Price"] = [30, 40]
        doc = Document(
            "https://example.com/report",
            pd.Timestamp(published),
            "report",
            "report",
            None,
        )
        with (
            mock.patch.object(self.iso, "_get_documents", return_value=[doc]),
            mock.patch.object(self.iso, "read_doc", return_value=frame),
        ):
            result = getattr(self.iso, f"get_as_{kind}_{period}_ruc")(
                "2026-11-01",
                "2026-11-03",
            )
        assert result["Interval Start"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-11-01T06:00:00Z"),
            pd.Timestamp("2026-11-01T07:00:00Z"),
        ]
        return result

    # Hourly and daily RUC reports post within an hour of the run
    @pytest.mark.parametrize("kind", ["deployment_factors", "demand_curves"])
    @pytest.mark.parametrize("period", ["hourly", "daily"])
    @pytest.mark.parametrize(
        "run,published,expected",
        [
            (
                "2026-11-01 01:03:03",
                "2026-11-01T01:28:00-05:00",
                "2026-11-01T06:03:03Z",
            ),
            (
                "2026-11-01 01:03:03",
                "2026-11-01T01:28:00-06:00",
                "2026-11-01T07:03:03Z",
            ),
            (
                "2026-11-01 01:45:00",
                "2026-11-01T01:10:00-06:00",
                "2026-11-01T06:45:00Z",
            ),
            (
                "2026-11-02 01:03:03",
                "2026-11-02T01:28:00-06:00",
                "2026-11-02T07:03:03Z",
            ),
        ],
    )
    def test_ruc_run_timestamp_uses_document_context(
        self,
        kind,
        period,
        run,
        published,
        expected,
    ):
        result = self._get_ruc_report(kind, period, run, published)
        assert result["RUC Timestamp"].eq(pd.Timestamp(expected)).all()

    # Weekly RUC reports post about 1h45m after the run. The first case is the
    # real 2026-11-01 report; the second is the same run had it been the first 1am.
    @pytest.mark.parametrize("kind", ["deployment_factors", "demand_curves"])
    @pytest.mark.parametrize(
        "run,published,expected",
        [
            (
                "2026-11-01 01:06:01",
                "2026-11-01T02:53:03-06:00",
                "2026-11-01T07:06:01Z",
            ),
            (
                "2026-11-01 01:06:01",
                "2026-11-01T01:53:00-06:00",
                "2026-11-01T06:06:01Z",
            ),
            (
                "2026-10-31 01:06:01",
                "2026-10-31T02:54:45-05:00",
                "2026-10-31T06:06:01Z",
            ),
        ],
    )
    def test_weekly_ruc_run_timestamp_uses_publication_delay(
        self,
        kind,
        run,
        published,
        expected,
    ):
        result = self._get_ruc_report(kind, "weekly", run, published)
        assert result["RUC Timestamp"].eq(pd.Timestamp(expected)).all()

    def test_weekly_ruc_ambiguous_run_outside_publication_window(self):
        doc = Document(
            "https://example.com/report",
            pd.Timestamp("2026-11-01T01:20:00-06:00"),
            "report",
            "report",
            None,
        )
        frame = pd.DataFrame({"RUCTimestamp": ["2026-11-01 01:06:01"]})
        with mock.patch.object(self.iso, "read_doc", return_value=frame):
            with pytest.raises(ValueError, match="Cannot resolve RUC timestamp"):
                self.iso._read_ruc_docs(
                    [doc],
                    "RUCTimestamp",
                    minimum_publication_delay=WEEKLY_RUC_MINIMUM_PUBLICATION_DELAY,
                )

    @pytest.mark.parametrize(
        "published",
        ["2026-11-01T00:50:00-05:00", "2026-11-01T02:28:00-06:00"],
    )
    def test_ruc_ambiguous_run_outside_publication_window(self, published):
        doc = Document(
            "https://example.com/report",
            pd.Timestamp(published),
            "report",
            "report",
            None,
        )
        frame = pd.DataFrame({"RUCTimestamp": ["2026-11-01 01:03:03"]})
        with mock.patch.object(self.iso, "read_doc", return_value=frame):
            with pytest.raises(ValueError, match="Cannot resolve RUC timestamp"):
                self.iso._read_ruc_docs([doc], "RUCTimestamp")

    def test_ruc_repeated_runs_remain_distinct(self):
        docs = [
            Document(
                "https://example.com/report",
                pd.Timestamp(f"2026-11-01T01:28:00{offset}"),
                "report",
                "report",
                None,
            )
            for offset in ["-05:00", "-06:00"]
        ]
        frame = pd.DataFrame(
            {
                "RUCTimestamp": ["2026-11-01 01:03:03"],
                "DeliveryDate": ["11/01/2026"],
                "HourEnding": ["03:00"],
                "RepeatedHourFlag": ["N"],
                "ASType": ["ECRS"],
                "ASDeploymentFactors": [0.1],
            },
        )
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[frame.copy(), frame.copy()],
        ):
            result = self.iso._handle_as_deployment_factors_ruc(docs)
        assert result["RUC Timestamp"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-11-01T06:03:03Z"),
            pd.Timestamp("2026-11-01T07:03:03Z"),
        ]

    def _check_as_deployment_factors_ruc(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "RUC Timestamp",
            "AS Type",
            "AS Deployment Factors",
        ]

        for col in ["Interval Start", "Interval End", "RUC Timestamp"]:
            assert df.dtypes[col] == "datetime64[ns, US/Central]"

        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["AS Deployment Factors"] == "float64"

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    def test_get_as_deployment_factors_weekly_ruc_date_range(self):
        date = self.local_start_of_day(self.local_today() - pd.Timedelta(days=2))
        end = date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            "test_get_as_deployment_factors_weekly_ruc_date_range.yaml",
        ):
            df = self.iso.get_as_deployment_factors_weekly_ruc(date, end)

        self._check_as_deployment_factors_ruc(df)

        # Each daily run covers the six days after it
        assert df["RUC Timestamp"].nunique() == 2
        assert df["Interval Start"].min() == date + pd.DateOffset(days=1)
        assert df["Interval End"].max() == end + pd.DateOffset(days=6)
        assert df["Interval Start"].nunique() == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

    """get_as_deployment_factors_daily_ruc"""

    def test_get_as_deployment_factors_daily_ruc_date_range(self):
        # Data is published per DRUC run (once per day) for the next day
        date = self.local_start_of_day(self.local_today() - pd.Timedelta(days=2))
        end = date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            "test_get_as_deployment_factors_daily_ruc_date_range.yaml",
        ):
            df = self.iso.get_as_deployment_factors_daily_ruc(date, end)

        self._check_as_deployment_factors_ruc(df)

        assert df["RUC Timestamp"].nunique() == 2
        assert df["Interval Start"].min() == date + pd.DateOffset(days=1)
        assert df["Interval Start"].max() == end + pd.DateOffset(days=1) - pd.Timedelta(
            hours=1,
        )

        # Total of 2 days
        assert df["Interval Start"].nunique() == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

    """get_as_deployment_factors_hourly_ruc"""

    def test_get_as_deployment_factors_hourly_ruc_date_range(self):
        # Data is published per HRUC run (once per hour) for the rest of the current day
        midnight = self._days_ago(1)
        date = midnight - pd.Timedelta(hours=2)
        end = date + pd.Timedelta(hours=3)

        with api_vcr.use_cassette(
            "test_get_as_deployment_factors_hourly_ruc_date_range.yaml",
        ):
            df = self.iso.get_as_deployment_factors_hourly_ruc(date, end)

        self._check_as_deployment_factors_ruc(df)

        assert df["RUC Timestamp"].nunique() == 3
        assert df["Interval Start"].min() == date + pd.Timedelta(hours=1)
        assert df["Interval Start"].max() == midnight + pd.DateOffset(
            days=1,
            hours=-1,
        )

    """get_dam_total_as_sold"""

    def _check_get_dam_total_as_sold(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "Quantity",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Quantity"] == "float64"

    def test_get_dam_total_as_sold_date_range(self):
        date = self._days_ago(5)
        end = date + pd.DateOffset(days=1)

        with api_vcr.use_cassette(
            f"test_get_dam_total_as_sold_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_dam_total_as_sold(date, end)

        self._check_get_dam_total_as_sold(df)

        assert df["Interval Start"].min() == date
        assert df["Interval Start"].max() == (end - pd.Timedelta(hours=1))

    """get_as_demand_curves_hourly_ruc"""

    def _check_hourly_ruc_as_demand_curves(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "RUC Timestamp",
            "AS Type",
            "Demand Curve Point",
            "Quantity",
            "Price",
        ]

        for col in ["Interval Start", "Interval End", "RUC Timestamp"]:
            assert df.dtypes[col] == "datetime64[ns, US/Central]"

        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Demand Curve Point"] == "int64"
        assert df.dtypes["Quantity"] == "int64"
        assert df.dtypes["Price"] == "float64"

    def test_get_as_demand_curves_hourly_ruc_date_range(self):
        midnight = self._days_ago(1)
        date = midnight - pd.Timedelta(hours=1)
        end = date + pd.Timedelta(hours=3)

        with api_vcr.use_cassette(
            f"test_get_as_demand_curves_hourly_ruc_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_demand_curves_hourly_ruc(date, end)

        self._check_hourly_ruc_as_demand_curves(df)

        assert df["RUC Timestamp"].nunique() == 3
        assert df["Interval Start"].min() == date + pd.Timedelta(hours=1)
        assert df["Interval Start"].max() == midnight + pd.DateOffset(
            days=1,
            hours=-1,
        )

    """get_as_demand_curves_daily_ruc"""

    def _check_daily_ruc_as_demand_curves(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "RUC Timestamp",
            "AS Type",
            "Demand Curve Point",
            "Quantity",
            "Price",
        ]

        for col in ["Interval Start", "Interval End", "RUC Timestamp"]:
            assert df.dtypes[col] == "datetime64[ns, US/Central]"

        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Demand Curve Point"] == "int64"
        assert df.dtypes["Quantity"] == "int64"
        assert df.dtypes["Price"] == "float64"

    def test_get_as_demand_curves_daily_ruc_date_range(self):
        date = self._days_ago(2)
        end = self.local_start_of_today()

        with api_vcr.use_cassette(
            f"test_get_as_demand_curves_daily_ruc_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_demand_curves_daily_ruc(date, end)

        self._check_daily_ruc_as_demand_curves(df)

        assert df["RUC Timestamp"].nunique() == 2
        assert df["Interval Start"].min() == date + pd.DateOffset(days=1)
        assert df["Interval End"].max() == end + pd.DateOffset(days=1)

    """get_as_demand_curves_weekly_ruc"""

    def _check_weekly_ruc_as_demand_curves(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "RUC Timestamp",
            "AS Type",
            "Demand Curve Point",
            "Quantity",
            "Price",
        ]

        for col in ["Interval Start", "Interval End", "RUC Timestamp"]:
            assert df.dtypes[col] == "datetime64[ns, US/Central]"

        assert df.dtypes["AS Type"] == "object"
        assert df.dtypes["Demand Curve Point"] == "int64"
        assert df.dtypes["Quantity"] == "int64"
        assert df.dtypes["Price"] == "float64"

    def test_get_as_demand_curves_weekly_ruc_date_range(self):
        date = self.local_start_of_today() - pd.DateOffset(days=2)
        end = date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_as_demand_curves_weekly_ruc_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_demand_curves_weekly_ruc(date, end)

        self._check_weekly_ruc_as_demand_curves(df)

        # Each daily run covers the seven days after it
        assert df["RUC Timestamp"].nunique() == 2
        assert df["Interval Start"].min() == date + pd.DateOffset(days=1)
        assert df["Interval End"].max() == end + pd.DateOffset(days=7)
        assert df["Interval Start"].nunique() == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

    """get_indicative_mcpc_rtd"""

    def _check_get_indicative_mcpc_rtd(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "RTD Timestamp",
            "REGUP",
            "REGDN",
            "RRS",
            "ECRS",
            "NSPIN",
        ]
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"
        assert df.dtypes["RTD Timestamp"] == "datetime64[ns, US/Central]"

        for col in ["REGUP", "REGDN", "RRS", "ECRS", "NSPIN"]:
            assert df.dtypes[col] == "float64"

    def test_get_indicative_mcpc_rtd_date_range(self):
        # Use a date range that spans two days to test we handle day transitions
        date, end = self._half_hour_each_side_of_midnight()

        assert date.date() != end.date()

        with api_vcr.use_cassette(
            f"test_get_indicative_mcpc_rtd_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_indicative_mcpc_rtd(date, end)

        self._check_get_indicative_mcpc_rtd(df)

        assert df["Interval Start"].min().date() == date.date()
        assert df["Interval Start"].max().date() == end.date()

        # 1 hour / 5 minutes/interval = 12 RTD Timestamps
        assert df["RTD Timestamp"].nunique() == 12

    # Rows of the 2026-11-01 01:55 runs in ERCOT's format, with the prices stored
    # for those intervals. ERCOT no longer serves the raw files for that day.
    INDICATIVE_MCPC_DST_END_CSV = """RTDTimestamp,RepeatedHourFlag,IntervalID,IntervalEnding,IntervalEndingRepeatedHourFlag,REGUP,REGDN,RRS,ECRS,NSPIN
11/01/2026 01:55:03,N,1,11/01/2026 02:00,N,9.39,1.42,4.39,8.79,35.11
11/01/2026 01:55:03,N,2,11/01/2026 01:05,Y,9.77,1.04,8.3,12.52,26.27
11/01/2026 01:55:03,N,12,11/01/2026 01:55,Y,6.13,1.04,5.55,7.67,20.38
11/01/2026 01:55:03,N,13,11/01/2026 02:00,Y,6.13,1.04,5.54,7.65,20.33
11/01/2026 01:55:03,N,14,11/01/2026 02:05,N,7.05,2.6,2.06,4.1,16.39
11/01/2026 01:55:03,Y,1,11/01/2026 02:00,Y,10.04,1.04,9.53,15.68,38.92
11/01/2026 01:55:03,Y,2,11/01/2026 02:05,N,7.53,2.1,2.54,5.06,20.18
"""

    def test_handle_indicative_mcpc_rtd_dst_end(self):
        df = self.iso._handle_indicative_mcpc_rtd(
            pd.read_csv(StringIO(self.INDICATIVE_MCPC_DST_END_CSV)),
        )

        self._check_get_indicative_mcpc_rtd(df)
        assert (df["Interval End"] - df["Interval Start"] == pd.Timedelta("5min")).all()
        df = df.sort_values(["RTD Timestamp", "Interval Start"])
        result = list(
            zip(
                df["RTD Timestamp"].dt.tz_convert("UTC"),
                df["Interval Start"].dt.tz_convert("UTC"),
                df["REGUP"],
            ),
        )
        first_run = pd.Timestamp("2026-11-01 06:55:03", tz="UTC")
        second_run = pd.Timestamp("2026-11-01 07:55:03", tz="UTC")
        assert result == [
            (first_run, pd.Timestamp("2026-11-01 06:55", tz="UTC"), 9.39),
            (first_run, pd.Timestamp("2026-11-01 07:00", tz="UTC"), 9.77),
            (first_run, pd.Timestamp("2026-11-01 07:50", tz="UTC"), 6.13),
            (first_run, pd.Timestamp("2026-11-01 07:55", tz="UTC"), 6.13),
            (first_run, pd.Timestamp("2026-11-01 08:00", tz="UTC"), 7.05),
            (second_run, pd.Timestamp("2026-11-01 07:55", tz="UTC"), 10.04),
            (second_run, pd.Timestamp("2026-11-01 08:00", tz="UTC"), 7.53),
        ]

    def test_handle_indicative_mcpc_rtd_drops_rows_repeated_across_files(self):
        """Reports in the repeated hour can carry unchanged rows from earlier files."""
        raw = pd.read_csv(StringIO(self.INDICATIVE_MCPC_DST_END_CSV))
        df = self.iso._handle_indicative_mcpc_rtd(pd.concat([raw, raw.iloc[[5, 6]]]))

        assert len(df) == len(raw)
        assert not df.duplicated(["Interval Start", "RTD Timestamp"]).any()

    """get_as_total_capability"""

    def _check_get_as_total_capability(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "Publish Time",
            "Cap RegUp Total",
            "Cap RegDn Total",
            "Cap RRS Total",
            "Cap ECRS Total",
            "Cap NonSpin Total",
            "Cap RegUp RRS Total",
            "Cap RegUp RRS ECRS Total",
            "Cap RegUp RRS ECRS NonSpin Total",
        ]

        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"

        for col in [
            "Cap RegUp Total",
            "Cap RegDn Total",
            "Cap RRS Total",
            "Cap ECRS Total",
            "Cap NonSpin Total",
            "Cap RegUp RRS Total",
            "Cap RegUp RRS ECRS Total",
            "Cap RegUp RRS ECRS NonSpin Total",
        ]:
            assert df.dtypes[col] == "float64"

    def test_get_as_total_capability_date_range(self):
        # Choose a date range that spans two days to test we handle day transitions
        date, end = self._half_hour_each_side_of_midnight()

        assert date.date() != end.date()

        with api_vcr.use_cassette(
            f"test_get_as_total_capability_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_as_total_capability(date, end)

        self._check_get_as_total_capability(df)

        assert df["SCED Timestamp"].min().date() == date.date()
        assert df["SCED Timestamp"].max().date() == end.date()

        # Each file has one SCED interval: 1 hour / 5 minutes/interval = 12 intervals
        assert df["SCED Timestamp"].dt.floor("5min").nunique() == 12
        assert df["Publish Time"].nunique() >= 12

    """get_real_time_adders"""

    def _check_real_time_adders(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "System Lambda",
            "RTRDPA",
            "RTRDPARUS",
            "RTRDPARDS",
            "RTRDPARRS",
            "RTRDPAECRS",
            "RTRDPANSS",
            "RTRRUC",
            "RTRRMR",
            "RTDNCLR",
            "RTDERS",
            "RTDCTIEIMPORT",
            "RTDCTIEEXPORT",
            "RTBLTIMPORT",
            "RTBLTEXPORT",
            "RTOLLSL",
            "RTOLHSL",
            "RTDLL",
        ]

        assert df.dtypes["SCED Timestamp"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()

        for col in [
            "System Lambda",
            "RTRDPA",
            "RTRDPARUS",
            "RTRDPARDS",
            "RTRDPARRS",
            "RTRDPAECRS",
            "RTRDPANSS",
            "RTRRUC",
            "RTRRMR",
            "RTDNCLR",
            "RTDERS",
            "RTDCTIEIMPORT",
            "RTDCTIEEXPORT",
            "RTBLTIMPORT",
            "RTBLTEXPORT",
            "RTOLLSL",
            "RTOLHSL",
            "RTDLL",
        ]:
            assert df.dtypes[col] == "float64"

    def test_get_real_time_adders_date_range(self):
        # Choose a date range that spans two days to test we handle day transitions
        date, end = self._half_hour_each_side_of_midnight()

        assert date.date() != end.date()

        with api_vcr.use_cassette(
            f"test_get_real_time_adders_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_real_time_adders(date, end)

        self._check_real_time_adders(df)

        assert df["Interval Start"].min().date() == date.date()
        assert df["Interval Start"].max().date() == end.date()

        # 1 hour / 5 minutes/interval = 12 intervals
        assert df["Interval Start"].nunique() == 12

    def test_get_real_time_adders_and_reserves_names_its_replacement(self):
        with pytest.raises(NotSupported, match="Use get_real_time_adders"):
            self.iso.get_real_time_adders_and_reserves("today")

    """system_as_capacity_monitor"""

    def test_get_as_monitor_names_its_replacement(self):
        with pytest.raises(NotSupported, match="Use get_system_as_capacity_monitor"):
            self.iso.get_as_monitor()

    def _check_system_as_capacity_monitor(self, df: pd.DataFrame) -> None:
        assert df.shape[0] == 1
        assert df.columns.tolist() == SYSTEM_AS_CAPACITY_MONITOR_COLUMNS

        assert df.dtypes["Time"] == "datetime64[ns, US/Central]"

        for col in SYSTEM_AS_CAPACITY_MONITOR_COLUMNS[1:]:
            assert df.dtypes[col] in ["float64", "int64"], (
                f"{col} has dtype {df.dtypes[col]}"
            )

    def test_get_system_as_capacity_monitor_latest(self):
        with api_vcr.use_cassette(
            "test_get_system_as_capacity_monitor_latest.yaml",
        ):
            df = self.iso.get_system_as_capacity_monitor("latest")

        self._check_system_as_capacity_monitor(df)

    def test_parse_system_as_capacity_monitor(self):
        fixture_json = {
            "lastUpdated": "2025-12-05T12:30:00Z",
            "data": {
                "rrsCapacity": [
                    ["header", "header"],
                    ["rrcCapPfrGenEsr", 1000.5],
                    ["rrcCapLrWoClr", 500.25],
                    ["rrcCapLr", 200.0],
                    ["rrcCapFfr", 300.0],
                    ["rrcCapFfrEsr", 150.0],
                ],
                "regCapability": [
                    ["header", "header"],
                    ["regUpCap", 800.0],
                    ["regDownCap", 750.0],
                    ["regUpUndeployed", 100.0],
                    ["regDownUndeployed", 90.0],
                    ["regUpDeployed", 50.0],
                    ["regDownDeployed", 45.0],
                ],
                "rrsAwards": [
                    ["header", "header"],
                    ["rrAwdGen", 400.0],
                    ["rrAwdNonClr", 200.0],
                    ["rrAwdClr", 100.0],
                    ["rrAwdFfr", 150.0],
                ],
                "regAwards": [
                    ["header", "header"],
                    ["regUpAwd", 350.0],
                    ["regDownAwd", 340.0],
                ],
                "ecrsCapability": [
                    ["header", "header"],
                    ["ecrsCapGen", 600.0],
                    ["ecrsCapNclr", 200.0],
                    ["ecrsCapClr", 150.0],
                    ["ecrsCapQs", 100.0],
                    ["ecrsCapEsr", 80.0],
                    ["ecrsCapDeployedGenLr", 50.0],
                ],
                "clrCapacity": [
                    ["header", "header"],
                    ["capClrDecreaseBp", 400.0],
                    ["capClrIncreaseBp", 450.0],
                ],
                "genCapacity": [
                    ["header", "header"],
                    ["capWEoIncreaseBp", 1200.0],
                    ["capWEoDecreaseBp", 1100.0],
                    ["capWoEoIncreaseBp", 300.0],
                    ["capWoEoDecreaseBp", 280.0],
                ],
                "esrCapacity": [
                    ["header", "header"],
                    ["esrCapWEoIncreaseBp", 200.0],
                    ["esrCapWEoDecreaseBp", 180.0],
                    ["esrCapWoEoIncreaseBp", 50.0],
                    ["esrCapWoEoDecreaseBp", 45.0],
                ],
                "genBpCapacity": [
                    ["header", "header"],
                    ["capIncreaseGenBp", 2000.0],
                    ["capDecreaseGenBp", 1800.0],
                ],
                "summaryCapacity": [
                    ["header", "header"],
                    ["sumCapResRegUpRrs", 1500.0],
                    ["sumCapResRegUpRrsEcrs", 1800.0],
                    ["sumCapResRegUpRrsEcrsNsr", 2200.0],
                ],
                "ecrsAwards": [
                    ["header", "header"],
                    ["ecrsAwdGen", 250.0],
                    ["ecrsAwdNonClr", 100.0],
                    ["ecrsAwdClr", 80.0],
                    ["ecrsAwdQs", 50.0],
                    ["ecrsAwdEsr", 40.0],
                ],
                "prcData": [
                    ["header", "header"],
                    ["prc", 5000.0],
                ],
                "nspinCapability": [
                    ["header", "header"],
                    ["nsrCapOnGenWoEo", 400.0],
                    ["nsrCapOffResWOs", 300.0],
                    ["nsrCapUndeployedLr", 200.0],
                    ["nsrCapOffGen", 350.0],
                    ["nsrCapEsr", 100.0],
                ],
                "ordcData": [
                    ["header", "header"],
                    ["rtReserveOnline", 3500.0],
                    ["rtReserveOnOffline", 4500.0],
                ],
                "nspinAwards": [
                    ["header", "header"],
                    ["nsrAwdGenWEo", 150.0],
                    ["nsrAwdGenWOs", 100.0],
                    ["nsrAwdLr", 80.0],
                    ["nsrAwdOffGen", 120.0],
                    ["nsrAwdQs", 60.0],
                    ["nsrAwdAs", 40.0],
                ],
                "telemeteredData": [
                    ["header", "header"],
                    ["telemHslEmr", 500.0],
                    ["telemHslOut", 200.0],
                    ["telemHslOutl", 150.0],
                ],
            },
        }

        df = self.iso._parse_system_as_capacity_monitor(fixture_json)

        assert df.shape[0] == 1
        assert "Time" in df.columns
        assert df.dtypes["Time"] == "datetime64[ns, US/Central]"
        assert df["Time"].iloc[0] == pd.Timestamp(
            "2025-12-05 06:30:00",
            tz="US/Central",
        )

        assert df["RRS Capability PFR Gen and ESR"].iloc[0] == 1000.5
        assert df["Reg Capability Reg Up"].iloc[0] == 800.0
        assert df["ECRS Capability Gen"].iloc[0] == 600.0
        assert df["PRC"].iloc[0] == 5000.0
        assert df["ORDC Online"].iloc[0] == 3500.0

    """get_settlement_points_electrical_bus_mapping"""

    settlement_points_electrical_bus_mapping_cols = [
        "Publish Date",
        "Electrical Bus",
        "Node Name",
        "PSSE Bus Name",
        "Voltage Level",
        "Substation",
        "Settlement Load Zone",
        "Resource Node",
        "Hub Bus Name",
        "Hub",
        "PSSE Bus Number",
    ]

    def test_get_settlement_points_electrical_bus_mapping(self):
        with api_vcr.use_cassette(
            "test_get_settlement_points_electrical_bus_mapping.yaml",
        ):
            df = self.iso.get_settlement_points_electrical_bus_mapping(
                date=self._days_ago(1),
            )
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.settlement_points_electrical_bus_mapping_cols
        assert df["Publish Date"].notna().all()
        assert isinstance(df["Publish Date"].iloc[0], datetime.date)
        assert not isinstance(df["Publish Date"].iloc[0], pd.Timestamp)

    """get_ccp_resource_names"""

    ccp_resource_names_cols = [
        "Publish Date",
        "CCP Name",
        "Logical Resource Node Name",
    ]

    def test_get_ccp_resource_names(self):
        with api_vcr.use_cassette("test_get_ccp_resource_names.yaml"):
            df = self.iso.get_ccp_resource_names(date=self._days_ago(1))
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.ccp_resource_names_cols
        assert df["Publish Date"].notna().all()
        assert isinstance(df["Publish Date"].iloc[0], datetime.date)
        assert not isinstance(df["Publish Date"].iloc[0], pd.Timestamp)

    """get_noie_mapping"""

    noie_mapping_cols = [
        "Publish Date",
        "Physical Load",
        "NOIE",
        "Voltage",
        "Substation",
        "Electrical Bus",
    ]

    def test_get_noie_mapping(self):
        with api_vcr.use_cassette("test_get_noie_mapping.yaml"):
            df = self.iso.get_noie_mapping(date=self._days_ago(1))
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.noie_mapping_cols
        assert df["Publish Date"].notna().all()
        assert isinstance(df["Publish Date"].iloc[0], datetime.date)
        assert not isinstance(df["Publish Date"].iloc[0], pd.Timestamp)

    """get_resource_node_to_unit"""

    resource_node_to_unit_cols = [
        "Publish Date",
        "Resource Node",
        "Unit Substation",
        "Unit Name",
    ]

    def test_get_resource_node_to_unit(self):
        with api_vcr.use_cassette("test_get_resource_node_to_unit.yaml"):
            df = self.iso.get_resource_node_to_unit(date=self._days_ago(1))
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.resource_node_to_unit_cols
        assert df["Publish Date"].notna().all()
        assert isinstance(df["Publish Date"].iloc[0], datetime.date)
        assert not isinstance(df["Publish Date"].iloc[0], pd.Timestamp)

    """get_hub_name_dc_ties"""

    hub_name_dc_ties_cols = [
        "Publish Date",
        "Name",
    ]

    def test_get_hub_name_dc_ties(self):
        with api_vcr.use_cassette("test_get_hub_name_dc_ties.yaml"):
            df = self.iso.get_hub_name_dc_ties(date=self._days_ago(1))
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.hub_name_dc_ties_cols
        assert df["Publish Date"].notna().all()
        assert isinstance(df["Publish Date"].iloc[0], datetime.date)
        assert not isinstance(df["Publish Date"].iloc[0], pd.Timestamp)


def check_load_forecast_by_model(df: pd.DataFrame) -> None:
    """Check load forecast by model DataFrame structure and types."""
    assert df.columns.tolist() == LOAD_FORECAST_BY_MODEL_COLUMNS
    assert ((df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)).all()
    assert df["Model"].notna().all()
    # Model column should have multiple unique values
    assert df["Model"].nunique() > 1

    # Verify exact dtypes for all columns
    assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
    assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])
    assert pd.api.types.is_datetime64_any_dtype(df["Publish Time"])
    assert df["Model"].dtype == object
    assert df["Coast"].dtype == float
    assert df["East"].dtype == float
    assert df["Far West"].dtype == float
    assert df["North"].dtype == float
    assert df["North Central"].dtype == float
    assert df["South Central"].dtype == float
    assert df["Southern"].dtype == float
    assert df["West"].dtype == float
    assert df["System Total"].dtype == float
    assert df["In Use Flag"].dtype == bool


def check_load_forecast_by_weather_zone_5_min(df: pd.DataFrame) -> None:
    """Check the intra-hour load forecast by weather zone DataFrame."""
    assert df.columns.tolist() == LOAD_FORECAST_BY_MODEL_COLUMNS
    assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta(minutes=5)).all()
    assert set(df["Model"]) == {"A6", "E"}
    assert not df.duplicated(["Publish Time", "Interval Start", "Model"]).any()
    # ERCOT uses one model's forecast for each interval
    assert (
        df.groupby(["Publish Time", "Interval Start"])["In Use Flag"].sum().eq(1).all()
    )
    # Each forecast starts with the interval it posts in and covers two hours
    minutes_ahead = (df["Interval Start"] - df["Publish Time"]).dt.total_seconds() / 60
    assert minutes_ahead.between(-5, 120).all()
    assert df["Interval Start"].is_monotonic_increasing

    assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
    assert pd.api.types.is_datetime64_any_dtype(df["Publish Time"])
    assert df["In Use Flag"].dtype == bool
    for column in LOAD_FORECAST_BY_MODEL_COLUMNS[4:-1]:
        assert df[column].dtype == float


def get_shortened_zip_folder(url: str, verbose: bool = False) -> ZipFile:
    """Download a zip and keep the header and every twentieth row of its large files.
    The rows still span the whole day, and a day's files take several gigabytes of
    memory to process in full."""
    source = ZipFile(BytesIO(requests.get(url).content))
    buffer = BytesIO()
    with ZipFile(buffer, "w") as shortened:
        for member in source.infolist():
            with source.open(member) as file:
                is_large = member.file_size > 20_000_000
                lines = itertools.islice(file, 0, None, 20 if is_large else 1)
                shortened.writestr(member.filename, b"".join(lines))
    return ZipFile(buffer)


def check_60_day_sced_disclosure(df_dict: dict[str, pd.DataFrame]) -> None:
    load_resource = df_dict[SCED_LOAD_RESOURCE_KEY]
    gen_resource = df_dict[SCED_GEN_RESOURCE_KEY]
    smne = df_dict[SCED_SMNE_KEY]

    assert load_resource.columns.tolist() == SCED_LOAD_RESOURCE_COLUMNS
    assert gen_resource.columns.tolist() == SCED_GEN_RESOURCE_COLUMNS
    assert smne.columns.tolist() == SCED_SMNE_COLUMNS

    if SCED_ESR_KEY in df_dict:
        esr = df_dict[SCED_ESR_KEY]
        assert esr.columns.tolist() == SCED_ESR_COLUMNS
        assert len(esr) > 0
        assert esr["Resource Type"].unique().tolist() == ["ESR"]

    # AS Offer Updates and Resource AS Offers available starting 2025-12-05
    if SCED_AS_OFFER_UPDATES_IN_OP_HOUR_KEY in df_dict:
        as_offer_updates = df_dict[SCED_AS_OFFER_UPDATES_IN_OP_HOUR_KEY]
        assert (
            as_offer_updates.columns.tolist()
            == SCED_AS_OFFER_UPDATES_IN_OP_HOUR_COLUMNS
        )
        # Data may be empty for some dates
        if len(as_offer_updates) > 0:
            assert pd.api.types.is_datetime64_any_dtype(
                as_offer_updates["Interval Start"],
            )
            assert pd.api.types.is_datetime64_any_dtype(
                as_offer_updates["Interval End"],
            )

    if SCED_RESOURCE_AS_OFFERS_KEY in df_dict:
        resource_as_offers = df_dict[SCED_RESOURCE_AS_OFFERS_KEY]
        assert resource_as_offers.columns.tolist() == SCED_RESOURCE_AS_OFFERS_COLUMNS


def _make_sced_resource_as_offers_df(rows):
    """Build a DataFrame matching the raw SCED Resource AS Offers schema.

    Accepts dicts with explicit values. Missing PRICE/QUANTITY columns
    default to 0 (affected-period format) or can be set to np.nan by the
    caller (corrected-period format).
    """
    as_suffixes = ["URS", "DRS", "RRSPF", "RRSUF", "RRSFF", "NS", "ECRS"]
    n_blocks = 6
    all_cols = ["SCED Timestamp", "Resource Name"]
    for i in range(1, n_blocks + 1):
        for suffix in as_suffixes:
            all_cols.append(f"PRICE{i}_{suffix}")
        all_cols.append(f"QUANTITY_MW{i}")

    data = []
    for row in rows:
        record = {col: 0 for col in all_cols}
        record.update(row)
        data.append(record)
    return pd.DataFrame(data, columns=all_cols)


# fmt: off
# Actual rows from ERCOT 60-Day SCED Resource AS Offers, OD 2026-01-15
# (affected period: nulls converted to zeros)
_AEEC_ANTLP_3_ONRES_AFFECTED = {
    "SCED Timestamp": "2026-01-15 00:00:18",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 24.0, "QUANTITY_MW2": 9.8, "QUANTITY_MW3": 24.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 54.0,
    "PRICE1_URS": 7.50, "PRICE2_URS": 0.0, "PRICE3_URS": 0.0,
    "PRICE4_URS": 0.0, "PRICE5_URS": 0.0, "PRICE6_URS": 1423.91,
    "PRICE1_DRS": 0.0, "PRICE2_DRS": 0.0, "PRICE3_DRS": 0.0,
    "PRICE4_DRS": 0.0, "PRICE5_DRS": 0.0, "PRICE6_DRS": 0.0,
    "PRICE1_RRSPF": 0.0, "PRICE2_RRSPF": 8.0, "PRICE3_RRSPF": 0.0,
    "PRICE4_RRSPF": 0.0, "PRICE5_RRSPF": 0.0, "PRICE6_RRSPF": 974.41,
    "PRICE1_RRSUF": 0.0, "PRICE2_RRSUF": 0.0, "PRICE3_RRSUF": 0.0,
    "PRICE4_RRSUF": 0.0, "PRICE5_RRSUF": 0.0, "PRICE6_RRSUF": 974.41,
    "PRICE1_RRSFF": 0.0, "PRICE2_RRSFF": 0.0, "PRICE3_RRSFF": 0.0,
    "PRICE4_RRSFF": 0.0, "PRICE5_RRSFF": 0.0, "PRICE6_RRSFF": 974.41,
    "PRICE1_NS": 0.0, "PRICE2_NS": 0.0, "PRICE3_NS": 8.0,
    "PRICE4_NS": 0.0, "PRICE5_NS": 0.0, "PRICE6_NS": 172.32,
    "PRICE1_ECRS": 0.0, "PRICE2_ECRS": 0.0, "PRICE3_ECRS": 0.0,
    "PRICE4_ECRS": 0.0, "PRICE5_ECRS": 0.0, "PRICE6_ECRS": 974.41,
}
_AEEC_ANTLP_3_REGDN_AFFECTED = {
    "SCED Timestamp": "2026-01-15 00:00:18",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 24.0, "QUANTITY_MW2": 0.0, "QUANTITY_MW3": 0.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 54.0,
    "PRICE1_URS": 0.0, "PRICE2_URS": 0.0, "PRICE3_URS": 0.0,
    "PRICE4_URS": 0.0, "PRICE5_URS": 0.0, "PRICE6_URS": 0.0,
    "PRICE1_DRS": 10.0, "PRICE2_DRS": 0.0, "PRICE3_DRS": 0.0,
    "PRICE4_DRS": 0.0, "PRICE5_DRS": 0.0, "PRICE6_DRS": 1999.99,
    "PRICE1_RRSPF": 0.0, "PRICE2_RRSPF": 0.0, "PRICE3_RRSPF": 0.0,
    "PRICE4_RRSPF": 0.0, "PRICE5_RRSPF": 0.0, "PRICE6_RRSPF": 0.0,
    "PRICE1_RRSUF": 0.0, "PRICE2_RRSUF": 0.0, "PRICE3_RRSUF": 0.0,
    "PRICE4_RRSUF": 0.0, "PRICE5_RRSUF": 0.0, "PRICE6_RRSUF": 0.0,
    "PRICE1_RRSFF": 0.0, "PRICE2_RRSFF": 0.0, "PRICE3_RRSFF": 0.0,
    "PRICE4_RRSFF": 0.0, "PRICE5_RRSFF": 0.0, "PRICE6_RRSFF": 0.0,
    "PRICE1_NS": 0.0, "PRICE2_NS": 0.0, "PRICE3_NS": 0.0,
    "PRICE4_NS": 0.0, "PRICE5_NS": 0.0, "PRICE6_NS": 0.0,
    "PRICE1_ECRS": 0.0, "PRICE2_ECRS": 0.0, "PRICE3_ECRS": 0.0,
    "PRICE4_ECRS": 0.0, "PRICE5_ECRS": 0.0, "PRICE6_ECRS": 0.0,
}
_AEEC_ANTLP_3_OFFNS_AFFECTED = {
    "SCED Timestamp": "2026-01-15 00:00:18",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 54.0, "QUANTITY_MW2": 0.0, "QUANTITY_MW3": 0.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 54.0,
    "PRICE1_URS": 0.0, "PRICE2_URS": 0.0, "PRICE3_URS": 0.0,
    "PRICE4_URS": 0.0, "PRICE5_URS": 0.0, "PRICE6_URS": 0.0,
    "PRICE1_DRS": 0.0, "PRICE2_DRS": 0.0, "PRICE3_DRS": 0.0,
    "PRICE4_DRS": 0.0, "PRICE5_DRS": 0.0, "PRICE6_DRS": 0.0,
    "PRICE1_RRSPF": 0.0, "PRICE2_RRSPF": 0.0, "PRICE3_RRSPF": 0.0,
    "PRICE4_RRSPF": 0.0, "PRICE5_RRSPF": 0.0, "PRICE6_RRSPF": 0.0,
    "PRICE1_RRSUF": 0.0, "PRICE2_RRSUF": 0.0, "PRICE3_RRSUF": 0.0,
    "PRICE4_RRSUF": 0.0, "PRICE5_RRSUF": 0.0, "PRICE6_RRSUF": 0.0,
    "PRICE1_RRSFF": 0.0, "PRICE2_RRSFF": 0.0, "PRICE3_RRSFF": 0.0,
    "PRICE4_RRSFF": 0.0, "PRICE5_RRSFF": 0.0, "PRICE6_RRSFF": 0.0,
    "PRICE1_NS": 8.0, "PRICE2_NS": 0.0, "PRICE3_NS": 0.0,
    "PRICE4_NS": 0.0, "PRICE5_NS": 0.0, "PRICE6_NS": 172.32,
    "PRICE1_ECRS": 0.0, "PRICE2_ECRS": 0.0, "PRICE3_ECRS": 0.0,
    "PRICE4_ECRS": 0.0, "PRICE5_ECRS": 0.0, "PRICE6_ECRS": 0.0,
}

# Same resource from OD 2026-02-03 (corrected period: proper nulls)
_N = np.nan
_AEEC_ANTLP_3_ONRES_CORRECTED = {
    "SCED Timestamp": "2026-02-03 00:00:23",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 16.0, "QUANTITY_MW2": 6.2, "QUANTITY_MW3": 16.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 36.0,
    "PRICE1_URS": 7.50, "PRICE2_URS": _N, "PRICE3_URS": _N,
    "PRICE4_URS": _N, "PRICE5_URS": _N, "PRICE6_URS": 1420.8,
    "PRICE1_DRS": _N, "PRICE2_DRS": _N, "PRICE3_DRS": _N,
    "PRICE4_DRS": _N, "PRICE5_DRS": _N, "PRICE6_DRS": _N,
    "PRICE1_RRSPF": _N, "PRICE2_RRSPF": 8.0, "PRICE3_RRSPF": _N,
    "PRICE4_RRSPF": _N, "PRICE5_RRSPF": _N, "PRICE6_RRSPF": 742.99,
    "PRICE1_RRSUF": _N, "PRICE2_RRSUF": _N, "PRICE3_RRSUF": _N,
    "PRICE4_RRSUF": _N, "PRICE5_RRSUF": _N, "PRICE6_RRSUF": 742.99,
    "PRICE1_RRSFF": _N, "PRICE2_RRSFF": _N, "PRICE3_RRSFF": _N,
    "PRICE4_RRSFF": _N, "PRICE5_RRSFF": _N, "PRICE6_RRSFF": 742.99,
    "PRICE1_NS": _N, "PRICE2_NS": _N, "PRICE3_NS": 8.0,
    "PRICE4_NS": _N, "PRICE5_NS": _N, "PRICE6_NS": 183.16,
    "PRICE1_ECRS": _N, "PRICE2_ECRS": _N, "PRICE3_ECRS": _N,
    "PRICE4_ECRS": _N, "PRICE5_ECRS": _N, "PRICE6_ECRS": 742.99,
}
_AEEC_ANTLP_3_REGDN_CORRECTED = {
    "SCED Timestamp": "2026-02-03 00:00:23",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 16.0, "QUANTITY_MW2": 0.0, "QUANTITY_MW3": 0.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 36.0,
    "PRICE1_URS": _N, "PRICE2_URS": _N, "PRICE3_URS": _N,
    "PRICE4_URS": _N, "PRICE5_URS": _N, "PRICE6_URS": _N,
    "PRICE1_DRS": 10.0, "PRICE2_DRS": _N, "PRICE3_DRS": _N,
    "PRICE4_DRS": _N, "PRICE5_DRS": _N, "PRICE6_DRS": 1999.99,
    "PRICE1_RRSPF": _N, "PRICE2_RRSPF": _N, "PRICE3_RRSPF": _N,
    "PRICE4_RRSPF": _N, "PRICE5_RRSPF": _N, "PRICE6_RRSPF": _N,
    "PRICE1_RRSUF": _N, "PRICE2_RRSUF": _N, "PRICE3_RRSUF": _N,
    "PRICE4_RRSUF": _N, "PRICE5_RRSUF": _N, "PRICE6_RRSUF": _N,
    "PRICE1_RRSFF": _N, "PRICE2_RRSFF": _N, "PRICE3_RRSFF": _N,
    "PRICE4_RRSFF": _N, "PRICE5_RRSFF": _N, "PRICE6_RRSFF": _N,
    "PRICE1_NS": _N, "PRICE2_NS": _N, "PRICE3_NS": _N,
    "PRICE4_NS": _N, "PRICE5_NS": _N, "PRICE6_NS": _N,
    "PRICE1_ECRS": _N, "PRICE2_ECRS": _N, "PRICE3_ECRS": _N,
    "PRICE4_ECRS": _N, "PRICE5_ECRS": _N, "PRICE6_ECRS": _N,
}
_AEEC_ANTLP_3_OFFNS_CORRECTED = {
    "SCED Timestamp": "2026-02-03 00:00:23",
    "Resource Name": "AEEC_ANTLP_3",
    "QUANTITY_MW1": 36.0, "QUANTITY_MW2": 0.0, "QUANTITY_MW3": 0.0,
    "QUANTITY_MW4": 0.0, "QUANTITY_MW5": 0.0, "QUANTITY_MW6": 36.0,
    "PRICE1_URS": _N, "PRICE2_URS": _N, "PRICE3_URS": _N,
    "PRICE4_URS": _N, "PRICE5_URS": _N, "PRICE6_URS": _N,
    "PRICE1_DRS": _N, "PRICE2_DRS": _N, "PRICE3_DRS": _N,
    "PRICE4_DRS": _N, "PRICE5_DRS": _N, "PRICE6_DRS": _N,
    "PRICE1_RRSPF": _N, "PRICE2_RRSPF": _N, "PRICE3_RRSPF": _N,
    "PRICE4_RRSPF": _N, "PRICE5_RRSPF": _N, "PRICE6_RRSPF": _N,
    "PRICE1_RRSUF": _N, "PRICE2_RRSUF": _N, "PRICE3_RRSUF": _N,
    "PRICE4_RRSUF": _N, "PRICE5_RRSUF": _N, "PRICE6_RRSUF": _N,
    "PRICE1_RRSFF": _N, "PRICE2_RRSFF": _N, "PRICE3_RRSFF": _N,
    "PRICE4_RRSFF": _N, "PRICE5_RRSFF": _N, "PRICE6_RRSFF": _N,
    "PRICE1_NS": 8.0, "PRICE2_NS": _N, "PRICE3_NS": _N,
    "PRICE4_NS": _N, "PRICE5_NS": _N, "PRICE6_NS": 183.16,
    "PRICE1_ECRS": _N, "PRICE2_ECRS": _N, "PRICE3_ECRS": _N,
    "PRICE4_ECRS": _N, "PRICE5_ECRS": _N, "PRICE6_ECRS": _N,
}
# fmt: on


class TestProcessScedResourceAsOffers:
    """Tests for process_sced_resource_as_offers curve type detection.

    ERCOT notice M-B040326-01: corrected files use NaN instead of zero
    for empty AS Sub-Type Offer Prices. These tests use actual rows from
    AEEC_ANTLP_3 on OD 2026-01-15 (affected) and OD 2026-02-03 (corrected)
    to verify curve type classification works with both formats.
    """

    def test_online_with_zeros(self):
        """Affected AEEC_ANTLP_3 ONRES row: zeros in inactive AS types."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_AFFECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Online"

    def test_online_with_nans(self):
        """Corrected AEEC_ANTLP_3 ONRES row: NaN in inactive AS types."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Online"

    def test_regulation_down_with_zeros(self):
        """Affected AEEC_ANTLP_3 REGDN row: zeros in all non-DRS columns."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_REGDN_AFFECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Regulation Down"

    def test_regulation_down_with_nans(self):
        """Corrected AEEC_ANTLP_3 REGDN row: NaN in all non-DRS columns."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_REGDN_CORRECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Regulation Down"

    def test_offline_with_zeros(self):
        """Affected AEEC_ANTLP_3 OFFNS row: zeros in all non-NS columns."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_OFFNS_AFFECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Offline"

    def test_offline_with_nans(self):
        """Corrected AEEC_ANTLP_3 OFFNS row: NaN in all non-NS columns."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_OFFNS_CORRECTED])
        result = process_sced_resource_as_offers(df)
        assert result["Curve Type"].iloc[0] == "Offline"

    def test_three_rows_per_resource_with_nans(self):
        """Corrected AEEC_ANTLP_3: all 3 rows classified correctly."""
        df = _make_sced_resource_as_offers_df(
            [
                _AEEC_ANTLP_3_ONRES_CORRECTED,
                _AEEC_ANTLP_3_REGDN_CORRECTED,
                _AEEC_ANTLP_3_OFFNS_CORRECTED,
            ],
        )
        result = process_sced_resource_as_offers(df)
        assert list(result["Curve Type"]) == [
            "Online",
            "Regulation Down",
            "Offline",
        ]

    def test_corrected_curves_exclude_nan_blocks(self):
        """Corrected ONRES row: only blocks with real prices appear in curves."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED])
        result = process_sced_resource_as_offers(df)

        # URS has prices in blocks 1 (7.50) and 6 (1420.8)
        urs_curve = result["URS Offer Curve"].iloc[0]
        assert urs_curve == [[16.0, 7.5], [36.0, 1420.8]]

        # RRSPF has prices in blocks 2 (8.0) and 6 (742.99)
        rrspf_curve = result["RRSPFR Offer Curve"].iloc[0]
        assert rrspf_curve == [[6.2, 8.0], [36.0, 742.99]]

        # DRS is entirely NaN — should be None
        assert result["DRS Offer Curve"].iloc[0] is None

    def test_output_columns(self):
        """Verify processed output has the standard column set."""
        df = _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED])
        result = process_sced_resource_as_offers(df)
        assert result.columns.tolist() == SCED_RESOURCE_AS_OFFERS_COLUMNS


def _to_new_suffixes(df):
    """Rename AS-price columns to ERCOT's post-March-2026 suffixes."""
    old_to_new = {
        "_URS": "_REGUP",
        "_DRS": "_REGDN",
        "_RRSPF": "_RRSPFR",
        "_RRSUF": "_RRSUFR",
        "_RRSFF": "_RRSFFR",
        "_NS": "_NSPIN",
    }

    def rename(col):
        for old, new in old_to_new.items():
            if col.endswith(old):
                return col[: -len(old)] + new
        return col

    return df.rename(columns=rename)


class TestProcessScedResourceAsOffersNewSuffixes:
    """ERCOT renamed the AS-price column suffixes in late March 2026
    (_URS->_REGUP, _DRS->_REGDN, _NS->_NSPIN, _RRSPF->_RRSPFR, etc.). The
    parser renames them back, so the new layout produces the same result as the
    old one. Before the fix every offer type collapsed to "Online", producing
    duplicate (SCED Timestamp, Resource Name, Curve Type) keys.
    """

    _ROWS = [
        _AEEC_ANTLP_3_ONRES_CORRECTED,
        _AEEC_ANTLP_3_REGDN_CORRECTED,
        _AEEC_ANTLP_3_OFFNS_CORRECTED,
    ]

    def test_curve_types_match_old_layout(self):
        """Renamed columns classify into the same three curve types."""
        df = _to_new_suffixes(_make_sced_resource_as_offers_df(self._ROWS))
        result = process_sced_resource_as_offers(df)
        assert list(result["Curve Type"]) == ["Online", "Regulation Down", "Offline"]

    def test_no_duplicate_primary_keys(self):
        """The three offer rows at one timestamp resolve to distinct keys."""
        df = _to_new_suffixes(_make_sced_resource_as_offers_df(self._ROWS))
        result = process_sced_resource_as_offers(df)
        pk = ["SCED Timestamp", "Resource Name", "Curve Type"]
        assert not result.duplicated(subset=pk).any()

    def test_curves_and_columns_match_old_layout(self):
        """Renamed columns produce identical output to the old layout."""
        old = process_sced_resource_as_offers(
            _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED]),
        )
        new = process_sced_resource_as_offers(
            _to_new_suffixes(
                _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED]),
            ),
        )
        assert new.columns.tolist() == SCED_RESOURCE_AS_OFFERS_COLUMNS
        for col in [c for c in new.columns if c.endswith("Offer Curve")]:
            assert old[col].iloc[0] == new[col].iloc[0], col


def _with_offer_type(rows):
    """Build a raw AS offers DataFrame carrying the Offer Type column that
    files starting with Operating Day June 25, 2026 include."""
    df = _to_new_suffixes(_make_sced_resource_as_offers_df(rows))
    df["Offer Type"] = [row["Offer Type"] for row in rows]
    return df


class TestProcessScedResourceAsOffersOfferTypeColumn:
    """Files starting with Operating Day June 25, 2026 carry an explicit
    Offer Type column (ONRES/OFFNS/REGDN) which maps directly to the curve
    type. They also contain ECRS-only rows under both ONRES and OFFNS, which
    the price-column inference cannot classify, and pad every resource out to
    all three offer types with rows holding no price or quantity values.
    """

    def test_offer_type_maps_to_curve_type(self):
        df = _with_offer_type(
            [
                {**_AEEC_ANTLP_3_ONRES_CORRECTED, "Offer Type": "ONRES"},
                {**_AEEC_ANTLP_3_REGDN_CORRECTED, "Offer Type": "REGDN"},
                {**_AEEC_ANTLP_3_OFFNS_CORRECTED, "Offer Type": "OFFNS"},
            ],
        )
        result = process_sced_resource_as_offers(df)
        assert list(result["Curve Type"]) == [
            "Online",
            "Regulation Down",
            "Offline",
        ]

    # The new-format files use NaN for empty price and quantity cells, like the
    # corrected-period files (ERCOT notice M-B040326-01).
    _NAN_CELLS = {
        **{
            f"PRICE{i}_{suffix}": _N
            for i in range(1, 7)
            for suffix in ["URS", "DRS", "RRSPF", "RRSUF", "RRSFF", "NS", "ECRS"]
        },
        **{f"QUANTITY_MW{i}": _N for i in range(1, 7)},
    }

    def test_ecrs_only_rows_classified_by_offer_type(self):
        """ECRS-only rows appear under both ONRES and OFFNS; only the Offer
        Type column can tell them apart (inference raised on them)."""
        ecrs_only = {
            **self._NAN_CELLS,
            "SCED Timestamp": "2026-06-25 15:50:22",
            "Resource Name": "7RNCHSLR_UNIT1",
            "QUANTITY_MW1": 10.0,
            "PRICE1_ECRS": 5.0,
        }
        df = _with_offer_type(
            [
                {**ecrs_only, "Offer Type": "ONRES"},
                {**ecrs_only, "Offer Type": "OFFNS"},
            ],
        )
        result = process_sced_resource_as_offers(df)
        assert list(result["Curve Type"]) == ["Online", "Offline"]
        assert result["ECRS Offer Curve"].iloc[0] == [[10.0, 5.0]]

    def test_empty_padding_rows_dropped(self):
        """Rows with no price or quantity values are dropped."""
        empty = {
            **self._NAN_CELLS,
            "SCED Timestamp": "2026-06-25 15:50:22",
            "Resource Name": "7RNCHSLR_UNIT1",
        }
        df = _with_offer_type(
            [
                {**_AEEC_ANTLP_3_ONRES_CORRECTED, "Offer Type": "ONRES"},
                {**empty, "Offer Type": "REGDN"},
                {**empty, "Offer Type": "OFFNS"},
            ],
        )
        result = process_sced_resource_as_offers(df)
        assert len(result) == 1
        assert result["Curve Type"].iloc[0] == "Online"

    def test_unknown_offer_type_raises(self):
        df = _with_offer_type(
            [{**_AEEC_ANTLP_3_ONRES_CORRECTED, "Offer Type": "ONECRS"}],
        )
        with pytest.raises(ValueError, match="Unknown offer type"):
            process_sced_resource_as_offers(df)

    def test_output_columns(self):
        """Offer Type is dropped from the processed output."""
        df = _with_offer_type(
            [{**_AEEC_ANTLP_3_ONRES_CORRECTED, "Offer Type": "ONRES"}],
        )
        result = process_sced_resource_as_offers(df)
        assert result.columns.tolist() == SCED_RESOURCE_AS_OFFERS_COLUMNS

    def test_curves_match_inference_path(self):
        """The same row produces identical curves through both paths."""
        inferred = process_sced_resource_as_offers(
            _make_sced_resource_as_offers_df([_AEEC_ANTLP_3_ONRES_CORRECTED]),
        )
        mapped = process_sced_resource_as_offers(
            _with_offer_type(
                [{**_AEEC_ANTLP_3_ONRES_CORRECTED, "Offer Type": "ONRES"}],
            ),
        )
        assert mapped["Curve Type"].iloc[0] == inferred["Curve Type"].iloc[0]
        for col in [c for c in mapped.columns if c.endswith("Offer Curve")]:
            assert inferred[col].iloc[0] == mapped[col].iloc[0], col


def check_60_day_dam_disclosure(df_dict):
    assert df_dict is not None

    dam_gen_resource = df_dict[DAM_GEN_RESOURCE_KEY]
    dam_gen_resource_as_offers = df_dict[DAM_GEN_RESOURCE_AS_OFFERS_KEY]
    dam_load_resource = df_dict[DAM_LOAD_RESOURCE_KEY]
    dam_load_resource_as_offers = df_dict[DAM_LOAD_RESOURCE_AS_OFFERS_KEY]
    dam_energy_only_offer_awards = df_dict[DAM_ENERGY_ONLY_OFFER_AWARDS_KEY]
    dam_energy_only_offers = df_dict[DAM_ENERGY_ONLY_OFFERS_KEY]
    dam_ptp_obligation_bid_awards = df_dict[DAM_PTP_OBLIGATION_BID_AWARDS_KEY]
    dam_ptp_obligation_bids = df_dict[DAM_PTP_OBLIGATION_BIDS_KEY]
    dam_energy_bid_awards = df_dict[DAM_ENERGY_BID_AWARDS_KEY]
    dam_energy_bids = df_dict[DAM_ENERGY_BIDS_KEY]
    dam_ptp_obligation_option = df_dict[DAM_PTP_OBLIGATION_OPTION_KEY]
    dam_ptp_obligation_option_awards = df_dict[DAM_PTP_OBLIGATION_OPTION_AWARDS_KEY]

    assert dam_gen_resource.columns.tolist() == DAM_GEN_RESOURCE_COLUMNS
    assert dam_gen_resource_as_offers.columns.tolist() == DAM_RESOURCE_AS_OFFERS_COLUMNS
    assert dam_load_resource.columns.tolist() == DAM_LOAD_RESOURCE_COLUMNS

    assert (
        dam_load_resource_as_offers.columns.tolist() == DAM_RESOURCE_AS_OFFERS_COLUMNS
    )

    assert (
        dam_energy_only_offer_awards.columns.tolist()
        == DAM_ENERGY_ONLY_OFFER_AWARDS_COLUMNS
    )

    assert dam_energy_only_offers.columns.tolist() == DAM_ENERGY_ONLY_OFFERS_COLUMNS

    assert (
        dam_ptp_obligation_bid_awards.columns.tolist()
        == DAM_PTP_OBLIGATION_BID_AWARDS_COLUMNS
    )

    assert dam_ptp_obligation_bids.columns.tolist() == DAM_PTP_OBLIGATION_BIDS_COLUMNS

    assert dam_energy_bid_awards.columns.tolist() == DAM_ENERGY_BID_AWARDS_COLUMNS
    assert dam_energy_bids.columns.tolist() == DAM_ENERGY_BIDS_COLUMNS

    assert (
        dam_ptp_obligation_option.columns.tolist() == DAM_PTP_OBLIGATION_OPTION_COLUMNS
    )

    assert (
        dam_ptp_obligation_option_awards.columns.tolist()
        == DAM_PTP_OBLIGATION_OPTION_AWARDS_COLUMNS
    )

    assert not dam_gen_resource_as_offers.duplicated(
        subset=["Interval Start", "Interval End", "QSE", "DME", "Resource Name"],
    ).any()

    assert not dam_load_resource_as_offers.duplicated(
        subset=["Interval Start", "Interval End", "QSE", "DME", "Resource Name"],
    ).any()


_AS_ONLY_PK = ["Interval Start", "QSE", "AS Type", "Offer ID"]


def _check_dam_as_only_awards(df):
    assert df.columns.tolist() == DAM_AS_ONLY_AWARDS_COLUMNS
    assert len(df) > 0

    # Hour Ending - 1 hour => exactly 1-hour intervals
    assert ((df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)).all()

    # Primary-key components non-null and unique
    for pk_col in _AS_ONLY_PK:
        assert df[pk_col].notna().all(), f"{pk_col} has nulls"
    assert not df.duplicated(subset=_AS_ONLY_PK).any()

    # All quantity/price columns parse as numeric
    for col in [
        "Quantity1 Award",
        "Quantity2 Award",
        "Quantity3 Award",
        "Quantity4 Award",
        "Quantity5 Award",
        "Total Award",
        "MCPC",
    ]:
        assert pd.api.types.is_numeric_dtype(df[col]), f"{col} is not numeric"

    # Total Award should equal the sum of Quantity1..5 Award per row
    quantity_cols = [f"Quantity{i} Award" for i in range(1, 6)]
    assert np.allclose(
        df[quantity_cols].sum(axis=1).astype(float),
        df["Total Award"].astype(float),
    )


def _check_dam_as_only_offers(df):
    assert df.columns.tolist() == DAM_AS_ONLY_OFFERS_COLUMNS
    assert len(df) > 0

    assert ((df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)).all()

    for pk_col in _AS_ONLY_PK:
        assert df[pk_col].notna().all(), f"{pk_col} has nulls"
    assert not df.duplicated(subset=_AS_ONLY_PK).any()

    # Every non-null Offer Curve must be a non-empty list of [mw, price] pairs
    non_null = df["Offer Curve"].dropna()
    assert len(non_null) > 0
    for curve in non_null:
        assert isinstance(curve, list) and len(curve) > 0
        for point in curve:
            assert len(point) == 2
            mw, price = point
            assert isinstance(mw, (int, float))
            assert isinstance(price, (int, float))


def _list_to_pg_string(lst):
    """Convert a list-of-lists like [[1.0, 2.0], [3.0, 4.0]] to PG array string."""
    return str(lst).replace("[", "{").replace("]", "}").replace(" ", "")


class TestExtractCurveFormats:
    """Equivalence tests between list and pg_array output formats."""

    def _make_auto_detect_df(self, n_rows=100, n_blocks=5, curve_name="TestCurve"):
        """Create a synthetic DataFrame with auto-detect column naming."""

        rng = np.random.default_rng(42)
        data = {}
        for i in range(1, n_blocks + 1):
            data[f"{curve_name}-MW{i}"] = rng.uniform(10, 500, n_rows)
            data[f"{curve_name}-Price{i}"] = rng.uniform(5, 100, n_rows)
        return pd.DataFrame(data)

    def _make_explicit_cols_df(self, n_rows=100, n_blocks=6):
        """Create a synthetic DataFrame with explicit column naming (SCED-style)."""

        rng = np.random.default_rng(42)
        data = {}
        for i in range(1, n_blocks + 1):
            data[f"QUANTITY_MW{i}"] = rng.uniform(10, 500, n_rows)
            data[f"PRICE{i}_URS"] = rng.uniform(5, 100, n_rows)
        return pd.DataFrame(data)

    def test_extract_curve_list_vs_pg_array_auto_detect(self):
        """Test that pg_array output matches list output (auto-detect)."""
        df = self._make_auto_detect_df()
        list_result = extract_curve(
            df,
            curve_name="TestCurve",
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = extract_curve(
            df,
            curve_name="TestCurve",
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )

        assert len(list_result) == len(pg_result)
        for i in range(len(list_result)):
            assert _list_to_pg_string(list_result.iloc[i]) == pg_result.iloc[i]

    def test_extract_curve_list_vs_pg_array_explicit_cols(self):
        """Test that pg_array output matches list output (explicit columns)."""
        df = self._make_explicit_cols_df()
        mw_cols = [f"QUANTITY_MW{i}" for i in range(1, 7)]
        price_cols = [f"PRICE{i}_URS" for i in range(1, 7)]

        list_result = extract_curve(
            df,
            mw_cols=mw_cols,
            price_cols=price_cols,
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = extract_curve(
            df,
            mw_cols=mw_cols,
            price_cols=price_cols,
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )

        assert len(list_result) == len(pg_result)
        for i in range(len(list_result)):
            assert _list_to_pg_string(list_result.iloc[i]) == pg_result.iloc[i]

    def test_extract_curve_pg_array_edge_cases(self):
        """Test edge cases: all-NaN rows, partial NaN rows, single-block curves."""

        # All-NaN row
        df_nan = pd.DataFrame(
            {
                "C-MW1": [np.nan, 100.0],
                "C-MW2": [np.nan, 200.0],
                "C-Price1": [np.nan, 10.0],
                "C-Price2": [np.nan, 20.0],
            },
        )
        list_result = extract_curve(
            df_nan,
            curve_name="C",
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = extract_curve(
            df_nan,
            curve_name="C",
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )

        # All-NaN row should produce None for both formats
        assert list_result.iloc[0] is None
        assert pg_result.iloc[0] is None

        # Valid row should match
        assert _list_to_pg_string(list_result.iloc[1]) == pg_result.iloc[1]

        # Partial NaN - only first block valid
        df_partial = pd.DataFrame(
            {
                "C-MW1": [100.0],
                "C-MW2": [np.nan],
                "C-Price1": [10.0],
                "C-Price2": [np.nan],
            },
        )
        list_result = extract_curve(
            df_partial,
            curve_name="C",
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = extract_curve(
            df_partial,
            curve_name="C",
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )
        assert _list_to_pg_string(list_result.iloc[0]) == pg_result.iloc[0]

        # Single-block curve
        df_single = pd.DataFrame({"C-MW1": [50.0, 75.0], "C-Price1": [25.0, 30.0]})
        list_result = extract_curve(
            df_single,
            curve_name="C",
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = extract_curve(
            df_single,
            curve_name="C",
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )
        for i in range(len(list_result)):
            assert _list_to_pg_string(list_result.iloc[i]) == pg_result.iloc[i]

    def _make_as_offer_curves_df(self):
        """Create synthetic input for process_as_offer_curves."""
        n_blocks = 3
        services = ["RRSPFR", "REGUP"]
        rows = []
        for resource in ["RES_A", "RES_B"]:
            row = {
                "Interval Start": pd.Timestamp("2025-01-01 00:00"),
                "Interval End": pd.Timestamp("2025-01-01 01:00"),
                "Resource Name": resource,
                "QSE": "QSE1",
                "DME": "DME1",
                "Multi-Hour Block Flag": "N",
            }
            for i in range(1, n_blocks + 1):
                row[f"BLOCK INDICATOR{i}"] = "ON"
                row[f"QUANTITY MW{i}"] = 100.0 * i
                for svc in services:
                    row[f"PRICE{i} {svc}"] = 10.0 * i + (0.5 if svc == "REGUP" else 0)
            rows.append(row)
        return pd.DataFrame(rows)

    def test_process_as_offer_curves_list_vs_pg_array(self):
        """Curves from list format match pg_array_as_string when converted."""
        df = self._make_as_offer_curves_df()
        list_result = process_as_offer_curves(
            df.copy(),
            output_format=CurveOutputFormat.LIST,
        )
        pg_result = process_as_offer_curves(
            df.copy(),
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )

        assert list(list_result.columns) == list(pg_result.columns)
        assert len(list_result) == len(pg_result)

        # Non-curve columns should match
        non_curve_cols = [
            c for c in list_result.columns if not c.endswith("Offer Curve")
        ]
        for col in non_curve_cols:
            assert list(list_result[col]) == list(pg_result[col])

        # Curve columns: convert list to pg string and compare
        curve_cols = [c for c in list_result.columns if c.endswith("Offer Curve")]
        for col in curve_cols:
            for i in range(len(list_result)):
                list_val = list_result[col].iloc[i]
                pg_val = pg_result[col].iloc[i]
                if list_val is pd.NA:
                    assert pg_val is pd.NA
                else:
                    assert _list_to_pg_string(list_val) == pg_val

    def test_curve_output_format_string_compat(self):
        """Test that raw string args still work with CurveOutputFormat comparisons."""
        assert CurveOutputFormat.LIST == "list"
        assert CurveOutputFormat.PG_ARRAY_AS_STRING == "pg_array_as_string"
        assert "list" == CurveOutputFormat.LIST
        assert "pg_array_as_string" == CurveOutputFormat.PG_ARRAY_AS_STRING


# Actual rows for B_DAVIS_CC1_1 on OD 2026-10-01 HE16 from
# 60d_DAM_Generation_Resource_ASOffers. Block 3 (60 MW) has prices only for ECRS
# and ONLINE NONSPIN, so REGUP was not offered at that block.
_B_DAVIS_CC1_1_DAM_AS_OFFERS_CSV = (
    '"Delivery Date","Hour Ending","QSE","DME","Generation Resource Name",'
    '"Multi-Hour Block Flag",'
    + ",".join(
        f'"BLOCK INDICATOR{block}",'
        + ",".join(
            f'"PRICE{block} {service}"'
            for service in [
                "RRSPFR",
                "RRSFFR",
                "RRSUFR",
                "ECRS",
                "OFFEC",
                "ONLINE NONSPIN",
                "REGUP",
                "REGDOWN",
                "OFFLINE NONSPIN",
            ]
        )
        + f',"QUANTITY MW{block}"'
        for block in range(1, 6)
    )
    + "\n"
    '"10/01/2026","16","QCPSE","YCPS","B_DAVIS_CC1_1","N","V","","","",".1","",'
    '".5","52","","","30","V","","","",".51","","2","57","","","30","V","","","",'
    '"61","","60","","","","60","","","","","","","","","","","","","","","","",'
    '"","","","","",""\n'
    '"10/01/2026","16","QCPSE","YCPS","B_DAVIS_CC1_1","N","V","","","","","","",'
    '"","20","","20","V","","","","","","","","25","","20","","","","","","","",'
    '"","","","","","","","","","","","","","","","","","","","","",""\n'
)


def _make_b_davis_dam_as_offers_df():
    df = pd.read_csv(StringIO(_B_DAVIS_CC1_1_DAM_AS_OFFERS_CSV))
    df.insert(0, "Interval Start", pd.Timestamp("2026-10-01 15:00", tz="US/Central"))
    df.insert(1, "Interval End", pd.Timestamp("2026-10-01 16:00", tz="US/Central"))
    return df.drop(columns=["Delivery Date", "Hour Ending"]).rename(
        columns={"Generation Resource Name": "Resource Name"},
    )


class TestProcessAsOfferCurvesBlankPrices:
    """A DAM AS offer block's MW quantity is shared by every service in the row, and
    a blank price means the service was not offered at that block. The block keeps
    its position with a null price, so position i is block i in every service's
    curve from the row."""

    def test_blank_price_blocks_keep_their_position_with_a_null_price(self):
        result = process_as_offer_curves(_make_b_davis_dam_as_offers_df())
        row = result.iloc[0]

        assert row["REGUP Offer Curve"] == [[52.0, 30.0], [57.0, 30.0], [None, 60.0]]
        assert row["ECRS Offer Curve"] == [[0.1, 30.0], [0.51, 30.0], [61.0, 60.0]]
        assert row["ONLINE NONSPIN Offer Curve"] == [
            [0.5, 30.0],
            [2.0, 30.0],
            [60.0, 60.0],
        ]
        assert row["REGDOWN Offer Curve"] == [[20.0, 20.0], [25.0, 20.0]]
        assert row["RRSPFR Offer Curve"] is pd.NA
        assert row["OFFLINE NONSPIN Offer Curve"] is pd.NA

    def test_blank_price_blocks_keep_their_position_with_a_null_price_pg_array(self):
        result = process_as_offer_curves(
            _make_b_davis_dam_as_offers_df(),
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        )
        assert (
            result["REGUP Offer Curve"].iloc[0]
            == "{{52.0,30.0},{57.0,30.0},{NULL,60.0}}"
        )

    def test_zero_price_is_kept(self):
        df = _make_b_davis_dam_as_offers_df()
        df.loc[1, "PRICE1 REGDOWN"] = 0.0
        result = process_as_offer_curves(df)
        assert result["REGDOWN Offer Curve"].iloc[0] == [[0.0, 20.0], [25.0, 20.0]]


class TestCategorizeStrings:
    """Tests for _categorize_strings() helper."""

    def test_categorize_strings_converts_object_columns(self):
        """Non-curve object columns are converted to category dtype."""
        df = pd.DataFrame(
            {
                "Resource Name": ["RES_A", "RES_B", "RES_A"],
                "QSE": ["QSE1", "QSE2", "QSE1"],
                "HSL": [100.0, 200.0, 150.0],
                "SCED1 Offer Curve": [[[1, 2]], [[3, 4]], [[5, 6]]],
                "URS Offer Curve": ["{{1,2}}", "{{3,4}}", "{{5,6}}"],
                "Block Indicators": [["A"], ["B"], ["C"]],
            },
        )
        result = _categorize_strings(df)

        # String columns should be category
        assert result["Resource Name"].dtype.name == "category"
        assert result["QSE"].dtype.name == "category"

        # Numeric column unchanged
        assert result["HSL"].dtype == "float64"

        # Curve columns should remain object
        assert result["SCED1 Offer Curve"].dtype == "object"
        assert result["URS Offer Curve"].dtype == "object"

        # Block Indicators should remain object
        assert result["Block Indicators"].dtype == "object"

    def test_categorize_strings_no_object_columns(self):
        """DataFrame with no object columns is returned unchanged."""
        df = pd.DataFrame({"A": [1, 2, 3], "B": [4.0, 5.0, 6.0]})
        result = _categorize_strings(df)
        assert result["A"].dtype == "int64"
        assert result["B"].dtype == "float64"

    def test_categorize_strings_preserves_values(self):
        """Category conversion preserves actual string values."""
        df = pd.DataFrame({"Resource Name": ["RES_A", "RES_B", "RES_A"]})
        result = _categorize_strings(df)
        assert list(result["Resource Name"]) == ["RES_A", "RES_B", "RES_A"]


class TestCappedUncappedSCEDColumns:
    """On 2026-08-27, when NPRR1290 and NPRR1323 were implemented, ERCOT renamed
    the price column in SCED System Lambda (NP6-322-CD), LMPs by Electrical Bus
    (NP6-787-CD) and Real-Time MCPC by SCED Interval (NP6-332-CD) with a
    "Capped" prefix and added an "Uncapped" counterpart. The capped value is the
    series gridstatus has always published, so it keeps the original name and the
    uncapped value is exposed as a new column. Files published before the cutover
    carry only the legacy name and get a null uncapped value.
    """

    iso = Ercot()

    _TIMESTAMPS = ["08/27/2026 22:45:23", "08/27/2026 22:50:23"]

    def _system_lambda_source(self, capped: bool) -> pd.DataFrame:
        df = pd.DataFrame(
            {
                "SCEDTimeStamp": self._TIMESTAMPS,
                "RepeatedHourFlag": ["N", "N"],
                "SystemLambda": [83.89810, 79.89353],
            },
        )

        if capped:
            df = df.rename(columns={"SystemLambda": "CappedSystemLambda"})
            df["UncappedSystemLambda"] = [120.5, 79.89353]

        return df

    def _lmp_by_bus_source(self, capped: bool) -> pd.DataFrame:
        df = pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "RepeatedHourFlag": ["N", "N"],
                "ElectricalBus": ["0001", "0001"],
                "LMP": [84.14, 80.90],
            },
        )

        if capped:
            df = df.rename(columns={"LMP": "CappedLMP"})
            df["UncappedLMP"] = [120.5, 80.90]

        return df

    def _mcpc_sced_source(self, capped: bool) -> pd.DataFrame:
        df = pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "RepeatedHourFlag": ["N", "N"],
                "ASType": ["ECRS", "ECRS"],
                "MCPC": [14.98, 13.97],
            },
        )

        if capped:
            df = df.rename(columns={"MCPC": "CappedMCPC"})
            df["UncappedMCPC"] = [120.5, 13.97]

        return df

    def _settlement_point_source(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "RepeatedHourFlag": ["N", "N"],
                "SettlementPoint": ["A4_DGR1_RN", "A4_DGR1_RN"],
                "SettlementPointType": ["RN", "RN"],
                "LMP": [84.08, 80.12],
            },
        )

    """system lambda"""

    def test_system_lambda_capped_maps_to_existing_column(self):
        result = self.iso._handle_sced_system_lambda_df(
            self._system_lambda_source(capped=True),
        )

        assert result.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "System Lambda",
            "Uncapped System Lambda",
        ]
        assert result["System Lambda"].tolist() == [83.89810, 79.89353]
        assert result["Uncapped System Lambda"].tolist() == [120.5, 79.89353]

    def test_system_lambda_pre_cutover_files_still_parse(self):
        """Files without the capped rename produce a null uncapped value."""
        old = self.iso._handle_sced_system_lambda_df(
            self._system_lambda_source(capped=False),
        )
        new = self.iso._handle_sced_system_lambda_df(
            self._system_lambda_source(capped=True),
        )

        assert old.columns.tolist() == new.columns.tolist()
        assert old["Uncapped System Lambda"].isna().all()
        assert old["System Lambda"].tolist() == new["System Lambda"].tolist()
        assert old.dtypes["Uncapped System Lambda"] == "float64"

    """lmp by bus"""

    def test_lmp_by_bus_capped_maps_to_existing_column(self):
        result = self.iso._handle_lmp_df(
            self._lmp_by_bus_source(capped=True),
            location_type=ELECTRICAL_BUS_LOCATION_TYPE,
        )

        assert result.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "Market",
            "Location",
            "Location Type",
            "LMP",
            "Uncapped LMP",
        ]
        assert result["LMP"].tolist() == [84.14, 80.90]
        assert result["Uncapped LMP"].tolist() == [120.5, 80.90]

    def test_lmp_by_bus_pre_cutover_files_still_parse(self):
        old = self.iso._handle_lmp_df(
            self._lmp_by_bus_source(capped=False),
            location_type=ELECTRICAL_BUS_LOCATION_TYPE,
        )
        new = self.iso._handle_lmp_df(
            self._lmp_by_bus_source(capped=True),
            location_type=ELECTRICAL_BUS_LOCATION_TYPE,
        )

        assert old.columns.tolist() == new.columns.tolist()
        assert old["Uncapped LMP"].isna().all()
        assert old["LMP"].tolist() == new["LMP"].tolist()

    def test_lmp_by_settlement_point_columns_unchanged(self):
        """Only the electrical bus report changed. The settlement point report
        must not gain a permanently null uncapped column."""
        result = self.iso._handle_lmp_df(self._settlement_point_source())

        assert result.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "Market",
            "Location",
            "Location Type",
            "LMP",
        ]

    """mcpc sced"""

    def test_mcpc_sced_capped_maps_to_existing_column(self):
        result = self.iso._handle_mcpc_sced(self._mcpc_sced_source(capped=True))

        assert result.columns.tolist() == [
            "SCED Timestamp",
            "AS Type",
            "MCPC",
            "Uncapped MCPC",
        ]
        assert result["MCPC"].tolist() == [14.98, 13.97]
        assert result["Uncapped MCPC"].tolist() == [120.5, 13.97]

    def test_mcpc_sced_pre_cutover_files_still_parse(self):
        old = self.iso._handle_mcpc_sced(self._mcpc_sced_source(capped=False))
        new = self.iso._handle_mcpc_sced(self._mcpc_sced_source(capped=True))

        assert old.columns.tolist() == new.columns.tolist()
        assert old["Uncapped MCPC"].isna().all()
        assert old["MCPC"].tolist() == new["MCPC"].tolist()


class TestCappedUncappedPriceCorrectionColumns:
    """On 2026-09-01 the two price correction reports keyed by SCED run,
    RTM_MCPC_SCED and RTM_EBLMP, followed the 2026-08-27 SCED report change:
    the original and corrected price columns gained a "Capped" prefix and
    "Uncapped" counterparts. The bus report also renamed ElectricBusName to
    ElectricalBus and DSTFlag to RepeatedHourFlag. The capped value keeps the
    existing column name and the uncapped value is a new column, null for files
    published before the cutover. A single fetch can span the cutover, so files
    in both layouts must concatenate cleanly.
    """

    iso = Ercot()

    _TIMESTAMPS = ["08/30/2026 09:15:19", "08/30/2026 09:20:18"]

    def _documents(self, count: int) -> list[Document]:
        return [
            Document(
                url=f"https://example.com/{index}",
                publish_date=pd.Timestamp("2026-07-24", tz="US/Central")
                + pd.Timedelta(days=index),
                constructed_name="",
                friendly_name="",
                friendly_name_timestamp=pd.NaT,
            )
            for index in range(count)
        ]

    def _mcpc_sced_source(self, capped: bool) -> pd.DataFrame:
        if capped:
            return pd.DataFrame(
                {
                    "SCEDTimestamp": self._TIMESTAMPS,
                    "ASType": ["REGDN", "REGDN"],
                    "CappedMCPCOriginal": [0.05, 0.07],
                    "UncappedMCPCOriginal": [120.5, 0.07],
                    "CappedMCPCCorrected": [0.03, 0.04],
                    "UncappedMCPCCorrected": [130.5, 0.04],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"] * 2,
                    "RepeatedHourFlag": ["N", "N"],
                },
            )

        return pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "ASType": ["REGDN", "REGDN"],
                "MCPCOriginal": [0.05, 0.07],
                "MCPCCorrected": [0.03, 0.04],
                "PriceCorrectionTime": ["07/24/2026 16:00:00"] * 2,
                "RepeatedHourFlag": ["N", "N"],
            },
        )

    def _lmp_by_bus_source(self, capped: bool) -> pd.DataFrame:
        if capped:
            return pd.DataFrame(
                {
                    "SCEDTimestamp": self._TIMESTAMPS,
                    "ElectricalBus": ["0001", "0001"],
                    "CappedLMPOriginal": [15.9, 15.8],
                    "UncappedLMPOriginal": [15.9, 15.8],
                    "CappedLMPCorrected": [15.66, 15.7],
                    "UncappedLMPCorrected": [16.0, 15.7],
                    "PriceCorrectionTime": ["09/01/2026 16:00:00"] * 2,
                    "RepeatedHourFlag": ["N", "N"],
                },
            )

        return pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "ElectricBusName": ["0001", "0001"],
                "LMPOriginal": [146.08, 146.1],
                "LMPCorrected": [145.99, 146.0],
                "PriceCorrectionTime": ["07/24/2026 16:00:00"] * 2,
                "DSTFlag": ["N", "N"],
            },
        )

    def _settlement_point_source(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "SCEDTimestamp": self._TIMESTAMPS,
                "SettlementPoint": ["A4_DGR1_RN", "A4_DGR1_RN"],
                "LMPOriginal": [84.08, 80.12],
                "LMPCorrected": [84.0, 80.0],
                "PriceCorrectionTime": ["09/01/2026 16:00:00"] * 2,
                "DSTFlag": ["N", "N"],
            },
        )

    """mcpc sced"""

    def test_mcpc_sced_capped_maps_to_existing_column(self):
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[self._mcpc_sced_source(capped=True)],
        ):
            result = self.iso._handle_mcpc_sced_price_corrections(
                self._documents(1),
            )

        assert result.columns.tolist() == [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC Original",
            "MCPC Corrected",
            "Uncapped MCPC Original",
            "Uncapped MCPC Corrected",
        ]
        assert result["MCPC Original"].tolist() == [0.05, 0.07]
        assert result["MCPC Corrected"].tolist() == [0.03, 0.04]
        assert result["Uncapped MCPC Original"].tolist() == [120.5, 0.07]
        assert result["Uncapped MCPC Corrected"].tolist() == [130.5, 0.04]

    def test_mcpc_sced_files_spanning_cutover_concatenate(self):
        """A pre-cutover file and a post-cutover file in one fetch produce one
        frame with the legacy columns filled for every row and the uncapped
        columns null only for the pre-cutover rows."""
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[
                self._mcpc_sced_source(capped=False),
                self._mcpc_sced_source(capped=True),
            ],
        ):
            result = self.iso._handle_mcpc_sced_price_corrections(
                self._documents(2),
            )

        assert len(result) == 4
        assert result["MCPC Original"].tolist() == [0.05, 0.07, 0.05, 0.07]
        assert result["MCPC Corrected"].tolist() == [0.03, 0.04, 0.03, 0.04]
        assert result["Uncapped MCPC Original"].isna().tolist() == [
            True,
            True,
            False,
            False,
        ]
        assert result["Uncapped MCPC Corrected"].isna().tolist() == [
            True,
            True,
            False,
            False,
        ]
        assert result.dtypes["Uncapped MCPC Original"] == "float64"
        assert result.dtypes["Uncapped MCPC Corrected"] == "float64"

    """lmp by bus"""

    def test_lmp_by_bus_capped_maps_to_existing_column(self):
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[self._lmp_by_bus_source(capped=True)],
        ):
            result = self.iso._handle_lmp_price_corrections(
                self._documents(1),
                location_type=ELECTRICAL_BUS_LOCATION_TYPE,
            )

        assert result.columns.tolist() == [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "LMP Original",
            "LMP Corrected",
            "Uncapped LMP Original",
            "Uncapped LMP Corrected",
        ]
        assert result["Location"].tolist() == ["0001", "0001"]
        assert (result["Location Type"] == ELECTRICAL_BUS_LOCATION_TYPE).all()
        assert result["LMP Original"].tolist() == [15.9, 15.8]
        assert result["LMP Corrected"].tolist() == [15.66, 15.7]
        assert result["Uncapped LMP Original"].tolist() == [15.9, 15.8]
        assert result["Uncapped LMP Corrected"].tolist() == [16.0, 15.7]

    def test_lmp_by_bus_files_spanning_cutover_concatenate(self):
        """The bus report renamed three columns at once (ElectricBusName,
        DSTFlag, and the price pair). Concatenating a file from each side of
        the cutover must not leave duplicate or split columns behind."""
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[
                self._lmp_by_bus_source(capped=False),
                self._lmp_by_bus_source(capped=True),
            ],
        ):
            result = self.iso._handle_lmp_price_corrections(
                self._documents(2),
                location_type=ELECTRICAL_BUS_LOCATION_TYPE,
            )

        assert len(result) == 4
        assert result["Location"].tolist() == ["0001"] * 4
        assert result["LMP Original"].tolist() == [146.08, 146.1, 15.9, 15.8]
        assert result["LMP Corrected"].tolist() == [145.99, 146.0, 15.66, 15.7]
        assert result["Uncapped LMP Original"].isna().tolist() == [
            True,
            True,
            False,
            False,
        ]
        assert result["Uncapped LMP Corrected"].tolist()[2:] == [16.0, 15.7]
        assert result["SCED Timestamp"].notna().all()
        assert result.dtypes["Uncapped LMP Original"] == "float64"
        assert result.dtypes["Uncapped LMP Corrected"] == "float64"

    def test_lmp_by_settlement_point_columns_unchanged(self):
        """Only the electrical bus report changed. The settlement point report
        must not gain permanently null uncapped columns."""
        with mock.patch.object(
            self.iso,
            "read_doc",
            side_effect=[self._settlement_point_source()],
        ):
            result = self.iso._handle_lmp_price_corrections(self._documents(1))

        assert result.columns.tolist() == [
            "Price Correction Time",
            "SCED Timestamp",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "LMP Original",
            "LMP Corrected",
        ]


class TestErcotGISMergedHeaders:
    """Offline contracts for GIS columns whose merged headers parse as unnamed.

    The GIS report renders some column labels as merged cells spanning the
    sub-header rows below the header row, so pandas names those columns
    "Unnamed: N". These tests build synthetic workbooks with that layout —
    including a layout-drift variant with shifted column positions — and
    assert the labels are recovered from the fragment text (not by position)
    and canonicalized instead of dropped. Every recovered column carries a
    distinct sentinel value so a cross-wired or positional rename cannot pass.
    """

    # None marks a merged-label column; fragments below fill them in order:
    # Change Indicators, Site Control approval date, Financial Security, QSA.
    LARGE_GEN_HEADER = [
        "INR",
        "Project Name",
        "GIM Study Phase",
        "Interconnecting Entity",
        "POI Location",
        "County",
        "CDR Reporting Zone",
        "Projected COD",
        "Fuel",
        "Technology",
        "Capacity (MW)",
        None,
        None,
        "Screening Study Started",
        "Screening Study Complete",
        "FIS Requested",
        "FIS Approved",
        "Economic Study Required",
        "IA Signed",
        None,
        "Air Permit",
        "GHG Permit",
        "Water Availability",
        "Meets Planning",
        "Meets All Planning",
        None,
        "Construction Start",
        "Construction End",
        "Approved for Energization",
        "Approved for Synchronization",
        "Comment",
    ]

    MERGED_FRAGMENT_SETS = [
        ["Change indicators: Proj Name, MW", "Size, COD, SFS/NtP", ""],
        ["Approval Date for", "Submission of Proof of", "Site Control"],
        ["Financial Security", "and Notice to", "Proceed Provided"],
        ["Meets Planning Guide", "QSA (Section 5.9)", "Prerequisites"],
    ]

    CANONICAL_BY_FRAGMENT_SET = [
        "Change Indicators",
        "Approval Date for Submission of Proof of Site Control",
        "Financial Security and Notice to Proceed Provided",
        "Meets Planning Guide QSA (Section 5.9) Prerequisites",
    ]

    SMALL_GEN_HEADER = [
        "INR",
        "Project Name",
        "Model Ready Date",
        "Interconnecting Entity",
        "POI Location",
        "County",
        "CDR Reporting Zone",
        "Projected COD",
        "Fuel",
        "Technology",
        "Capacity (MW)",
        "Change indicators: Proj Name, MW",
        "IA Signed",
        "Financial Security ",  # trailing space as published
        "Approved for Energization",
        "Approved for Synchronization",
        "Comment",
    ]

    def _large_gen_row(self, header, inr, finsec, ia_signed):
        """One data row; each merged-label column gets a distinct sentinel."""
        merged_positions = [i for i, h in enumerate(header) if h is None]
        row = [None] * len(header)
        row[header.index("INR")] = inr
        row[header.index("Project Name")] = f"Project {inr}"
        row[header.index("GIM Study Phase")] = "SS Completed, FIS Completed, IA"
        row[header.index("County")] = "Nolan"
        row[header.index("CDR Reporting Zone")] = "WEST"
        row[header.index("Projected COD")] = "2028-06-30"
        row[header.index("Fuel")] = "WIN"
        row[header.index("Technology")] = "WT"
        row[header.index("Capacity (MW)")] = 100.0
        row[header.index("Screening Study Started")] = "2020-01-15"
        row[header.index("IA Signed")] = ia_signed
        row[merged_positions[0]] = f"CI-{inr}"
        row[merged_positions[1]] = f"SC-{inr}"
        row[merged_positions[2]] = finsec
        row[merged_positions[3]] = f"QSA-{inr}"
        return row

    def _write_gis_workbook(self, path, large_gen_header=None):
        """Write a minimal GIS workbook with all four project sheets."""
        header = large_gen_header or self.LARGE_GEN_HEADER
        merged_positions = [i for i, h in enumerate(header) if h is None]
        lead = [[None] * len(header) for _ in range(3)]
        fragment_rows = []
        for i in range(3):
            row = [None] * len(header)
            for position, fragments in zip(
                merged_positions,
                self.MERGED_FRAGMENT_SETS,
            ):
                row[position] = fragments[i] or None
            fragment_rows.append(row)
        large_rows = (
            lead
            + [header]
            + fragment_rows
            + [
                self._large_gen_row(header, "24INR0001", "Yes", "2025-03-01"),
                self._large_gen_row(header, "24INR0002", None, "2025-03-01"),
                self._large_gen_row(header, "24INR0003", "Yes", None),
            ]
        )

        small_rows = [
            [None] * len(self.SMALL_GEN_HEADER),
            self.SMALL_GEN_HEADER,
            [
                "24INR9001",
                "Small Project",
                "2024-05-01",
                "Some LLC",
                "POI 138kV",
                "Webb",
                "SOUTH",
                "2027-01-15",
                "SOL",
                "PV",
                9.9,
                "CI-24INR9001",
                "2024-08-01",
                "Yes",
                None,
                None,
                None,
            ],
        ]

        inactive_header = [
            "INR",
            "Project Name",
            "County",
            "Size Category",
            "MW **",
            "Fuel",
            "Inactive Date",
        ]
        inactive_rows = [
            inactive_header,
            ["21INR0400", "Gone Wind", "Ector", "Large", 150.0, "WIN", "2024-02-01"],
        ]
        cancelled_header = [
            "INR",
            "Project Name",
            "County",
            "Size Category",
            "MW **",
            "Fuel",
            "Cancel Date",
        ]
        cancelled_rows = [
            cancelled_header,
            ["20INR0300", "Axed Solar", "Bexar", "Large", 200.0, "SOL", "2023-09-15"],
        ]

        with pd.ExcelWriter(path) as writer:
            for sheet_name, rows in (
                ("Project Details - Large Gen", large_rows),
                ("Project Details - Small Gen", small_rows),
                ("Inactive Projects", inactive_rows),
                ("Cancellation Update", cancelled_rows),
            ):
                pd.DataFrame(rows).to_excel(
                    writer,
                    sheet_name=sheet_name,
                    header=False,
                    index=False,
                )

    def _assert_large_gen_recovered(self, queue):
        """Every recovered column holds its own sentinel for every project."""
        by_inr = queue.set_index("INR")
        for inr in ("24INR0001", "24INR0002", "24INR0003"):
            assert by_inr.loc[inr, "Change Indicators"] == f"CI-{inr}"
            assert (
                by_inr.loc[
                    inr,
                    "Approval Date for Submission of Proof of Site Control",
                ]
                == f"SC-{inr}"
            )
            assert (
                by_inr.loc[inr, "Meets Planning Guide QSA (Section 5.9) Prerequisites"]
                == f"QSA-{inr}"
            )
        finsec = by_inr["Financial Security and Notice to Proceed Provided"]
        assert finsec["24INR0001"] == "Yes"
        assert pd.isna(finsec["24INR0002"])
        assert finsec["24INR0003"] == "Yes"
        assert not [c for c in queue.columns if str(c).startswith("Unnamed")]

    def test_parse_large_gen_recovers_merged_headers(self, tmp_path):
        path = tmp_path / "gis.xlsx"
        self._write_gis_workbook(path)

        queue = Ercot()._parse_large_gen(pd.ExcelFile(path))

        self._assert_large_gen_recovered(queue)

    def test_parse_large_gen_recovery_survives_layout_drift(self, tmp_path):
        """Recovery keys off the fragment text, not hardcoded column positions.

        Insert an extra named column early in the sheet so every merged-label
        column shifts one position to the right; the right data must still
        land under the right canonical names.
        """
        drifted = self.LARGE_GEN_HEADER.copy()
        drifted.insert(2, "Queue Cycle")
        path = tmp_path / "gis.xlsx"
        self._write_gis_workbook(path, large_gen_header=drifted)

        queue = Ercot()._parse_large_gen(pd.ExcelFile(path))

        self._assert_large_gen_recovered(queue)

    def test_parse_small_gen_canonicalizes_headers(self, tmp_path):
        path = tmp_path / "gis.xlsx"
        self._write_gis_workbook(path)

        queue = Ercot()._parse_small_gen(pd.ExcelFile(path))

        by_inr = queue.set_index("INR")
        finsec = by_inr["Financial Security and Notice to Proceed Provided"]
        assert finsec["24INR9001"] == "Yes"
        assert by_inr.loc["24INR9001", "Change Indicators"] == "CI-24INR9001"
        assert "Financial Security " not in queue.columns
        assert "Change indicators: Proj Name, MW" not in queue.columns

    def test_unrecognized_unnamed_column_is_left_alone(self):
        queue = pd.DataFrame(
            {
                "INR": [None, "24INR0001"],
                "Unnamed: 5": ["Mystery Label", "value"],
            },
        )

        recovered = Ercot._recover_merged_gis_headers(queue)

        assert "Unnamed: 5" in recovered.columns

    def test_named_column_with_matching_prefix_is_not_renamed(self):
        """Prefix matching is reserved for fragment-recovered labels; a future
        named column that merely starts with a known phrase keeps its name."""
        queue = pd.DataFrame(
            {
                "INR": ["24INR0001"],
                "Financial Security Posted Date": ["2025-06-30"],
            },
        )

        recovered = Ercot._recover_merged_gis_headers(queue)

        assert "Financial Security Posted Date" in recovered.columns
        assert (
            "Financial Security and Notice to Proceed Provided" not in recovered.columns
        )

    def test_recovery_skips_rename_when_canonical_name_already_taken(self):
        """Header drift cannot produce duplicate columns: if a sheet already
        names a column canonically, the fragment-recovered duplicate keeps its
        unnamed header (and is dropped downstream, the pre-existing behavior)."""
        queue = pd.DataFrame(
            {
                "INR": [None, None, None, "24INR0001"],
                "Financial Security and Notice to Proceed Provided": [
                    None,
                    None,
                    None,
                    "Yes",
                ],
                "Unnamed: 7": [
                    "Financial Security",
                    "and Notice to",
                    "Proceed Provided",
                    "No",
                ],
            },
        )

        recovered = Ercot._recover_merged_gis_headers(queue)

        assert not recovered.columns.duplicated().any()
        assert "Unnamed: 7" in recovered.columns
        finsec = recovered["Financial Security and Notice to Proceed Provided"]
        assert finsec.iloc[-1] == "Yes"

    def test_get_interconnection_queue_includes_recovered_columns(self, tmp_path):
        path = tmp_path / "gis.xlsx"
        self._write_gis_workbook(path)
        iso = Ercot()

        with mock.patch.object(
            Ercot,
            "get_raw_interconnection_queue",
            return_value=path.open("rb"),
        ):
            queue = iso.get_interconnection_queue()

        by_inr = queue.set_index("Queue ID")
        assert (
            by_inr.loc[
                "24INR0001",
                "Financial Security and Notice to Proceed Provided",
            ]
            == "Yes"
        )
        assert (
            by_inr.loc[
                "24INR0001",
                "Approval Date for Submission of Proof of Site Control",
            ]
            == "SC-24INR0001"
        )
        assert by_inr.loc["24INR0001", "Change Indicators"] == "CI-24INR0001"
        # All four sheets survive the concat
        assert set(by_inr.index) >= {
            "24INR0001",
            "24INR9001",
            "21INR0400",
            "20INR0300",
        }

    @pytest.mark.integration
    def test_get_interconnection_queue_recovers_columns_live(self):
        """The recovered columns carry real data from the live GIS report, so
        a silent recovery failure cannot hide behind the all-None backfill."""
        queue = Ercot().get_interconnection_queue()

        large = queue[queue["Size Category"] == "Large"]
        assert large["Financial Security and Notice to Proceed Provided"].notna().any()
        assert (
            large["Approval Date for Submission of Proof of Site Control"].notna().any()
        )


def highest_price_sced_source_rows(timestamps):
    return pd.DataFrame(
        {
            "SCED Timestamp": timestamps,
            "QSE": "QTEST",
            "DME": "DTEST",
            "Resource Name with Highest - Priced AS Offer Selected in SCED": "TEST_ESR1",
            "AS Type": "ECRS",
            "Offered Price": [float(i + 10) for i in range(len(timestamps))],
            "Offered Quantity": [float(i + 1) for i in range(len(timestamps))],
        },
    )


def no_sced_repeated_hour_flags(iso):
    """Leave 1 AM rows on fall-back days ambiguous, as when the SCED AS reports
    are not available."""
    return mock.patch.object(
        iso,
        "_get_sced_repeated_hour_flags",
        return_value=pd.DataFrame(columns=["SCED Timestamp", "Repeated Hour Flag"]),
    )


@pytest.mark.parametrize("day", ["2026-11-01", "2027-11-07"])
def test_highest_price_sced_omits_ambiguous_rows_before_aggregation(day):
    # November 1 source order: both hours are sorted together. 01:00:23 is
    # shared by both runs; 01:05:20 and 01:05:21 differ but lack fold labels.
    data = highest_price_sced_source_rows(
        [
            f"{day} {time}"
            for time in [
                "00:55:21",
                "00:55:21",
                "01:00:23",
                "01:00:23",
                "01:05:20",
                "01:05:21",
                "02:00:23",
            ]
        ],
    )
    data.loc[1, "Offered Price"] = data.loc[0, "Offered Price"]
    iso = Ercot()
    with (
        mock.patch.object(iso, "_get_document", return_value=None),
        no_sced_repeated_hour_flags(iso),
        mock.patch.object(iso, "read_doc", return_value=data),
        pytest.warns(UserWarning, match=f"Omitting 4 .* on {day}.*single 1 AM hour"),
    ):
        result = iso.get_highest_price_as_offer_selected_sced(day)

    assert result["SCED Timestamp"].dt.tz_convert("UTC").tolist() == [
        pd.Timestamp(f"{day} 05:55:21Z"),
        pd.Timestamp(f"{day} 08:00:23Z"),
    ]
    assert result["Offered Price"].tolist() == [10.0, 16.0]
    assert result["Total Offered Quantity"].tolist() == [3.0, 7.0]
    assert result["Offered Quantities"].tolist() == [[1.0, 2.0], [7.0]]


@pytest.mark.parametrize(
    "times,expected_utc",
    [
        (
            ["2026-11-02 01:00:23", "2026-11-02 02:00:23"],
            ["2026-11-02 07:00:23Z", "2026-11-02 08:00:23Z"],
        ),
        (
            ["2026-03-08 01:55:20", "2026-03-08 03:00:23"],
            ["2026-03-08 07:55:20Z", "2026-03-08 08:00:23Z"],
        ),
    ],
)
def test_highest_price_sced_unambiguous_rows_unchanged(times, expected_utc):
    iso = Ercot()
    with mock.patch.object(
        iso,
        "read_doc",
        return_value=highest_price_sced_source_rows(times),
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = iso._handle_highest_price_as_offer_selected_file(None, "sced")
    assert not caught
    assert result["SCED Timestamp"].tolist() == pd.to_datetime(expected_utc).tolist()
    assert result["Offered Price"].tolist() == [10.0, 11.0]
    assert result["Total Offered Quantity"].tolist() == [1.0, 2.0]
    assert result["Offered Quantities"].tolist() == [[1.0], [2.0]]


def test_highest_price_sced_all_ambiguous_returns_empty_schema():
    iso = Ercot()
    with (
        mock.patch.object(iso, "_get_document", return_value=None),
        no_sced_repeated_hour_flags(iso),
        mock.patch.object(
            iso,
            "read_doc",
            return_value=highest_price_sced_source_rows(["2026-11-01 01:00:23"]),
        ),
        pytest.warns(UserWarning, match="Omitting 1 SCED"),
    ):
        result = iso.get_highest_price_as_offer_selected_sced("2026-11-01")
    assert result.empty
    assert result.columns.tolist() == [
        "SCED Timestamp",
        "QSE",
        "DME",
        "Resource Name",
        "AS Type",
        "Offered Price",
        "Total Offered Quantity",
        "Offered Quantities",
    ]
    assert str(result["SCED Timestamp"].dtype) == "datetime64[ns, US/Central]"
