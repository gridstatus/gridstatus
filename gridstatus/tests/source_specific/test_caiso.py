import fcntl
import io
import math
import tempfile
import time
from itertools import pairwise
from pathlib import Path

# The tests replace time.sleep, so keep the real one.
from time import sleep as real_sleep
from typing import Any
from unittest.mock import Mock
from zipfile import ZipFile

import numpy as np
import pandas as pd
import pytest
import requests
import time_machine
import urllib3

from gridstatus import CAISO, Markets, utils
from gridstatus.base import NoDataFoundException, NotSupported
from gridstatus.caiso import caiso, daily_energy_storage
from gridstatus.caiso.caiso import (
    _caiso_handle_start_end,
    _collapse_group_to_array,
    _oasis_error_message,
    _read_price_corrections_csv,
)
from gridstatus.caiso.caiso_constants import (
    OASIS_DATASET_CONFIG,
    REAL_TIME_DISPATCH_MARKET_RUN_ID,
    get_dataframe_config_for_renewables_report,
)
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.decorators import with_markets
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

caiso_vcr = setup_vcr(
    source="caiso",
    record_mode=RECORD_MODE,
)

# OASIS accepts one request every 5 seconds from each IP address and answers HTTP 429
# to the rest. The library reads a 429 as "no data".
OASIS_HOST = "oasis.caiso.com"
SECONDS_BETWEEN_OASIS_REQUESTS = 5.2
LAST_OASIS_REQUEST_FILE = Path(tempfile.gettempdir()) / "gridstatus_last_oasis_request"


def _real_time() -> float:
    """The real time, also in a test that sets the clock to another day."""
    # Reading the escape hatch before any test has set the clock crashes Python
    if time_machine.escape_hatch.is_travelling():
        return time_machine.escape_hatch.time.time()
    return time.time()


def _wait_for_oasis_turn() -> None:
    """Wait until OASIS accepts another request, across all test workers."""
    with LAST_OASIS_REQUEST_FILE.open("a+") as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        file.seek(0)
        last_request_time = float(file.read() or 0)
        wait = last_request_time + SECONDS_BETWEEN_OASIS_REQUESTS - _real_time()
        if wait > 0:
            real_sleep(wait)
        file.truncate(0)
        file.write(str(_real_time()))


@pytest.fixture(autouse=True)
def pace_oasis_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    """Space out real OASIS requests in place of the library's own sleeps. Requests
    replayed from a cassette do not wait."""
    monkeypatch.setattr(caiso.time, "sleep", lambda seconds: None)
    connection_class = urllib3.connection.HTTPConnection
    put_request = connection_class.putrequest

    def put_paced_request(connection: Any, *args: Any, **kwargs: Any) -> None:
        # OASIS does not count a redirect, which reuses the connection
        is_new_connection = not hasattr(connection, "has_waited_for_oasis_turn")
        if (
            connection.host == OASIS_HOST
            and connection.port == 443
            and is_new_connection
        ):
            _wait_for_oasis_turn()
            connection.has_waited_for_oasis_turn = True
        put_request(connection, *args, **kwargs)

    monkeypatch.setattr(connection_class, "putrequest", put_paced_request)


# OASIS serves about 39 months of prices and renewables forecasts. A mid-January day
# in the previous year stays in that window and never has a daylight saving change.
HISTORICAL_DAY = pd.Timestamp(year=pd.Timestamp.now().year - 1, month=1, day=15)
HISTORICAL_START = HISTORICAL_DAY.strftime("%Y-%m-%d")
HISTORICAL_END = (HISTORICAL_DAY + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
HISTORICAL_TWO_DAY_END = (HISTORICAL_DAY + pd.Timedelta(days=2)).strftime("%Y-%m-%d")


class TestCAISO(BaseTestISO):
    iso = CAISO()

    @pytest.mark.parametrize(
        ("method", "arguments"),
        [
            ("get_aggregated_generation_outages", {}),
            ("get_as_prices", {}),
            ("get_as_prices_real_time_15_min", {}),
            ("get_as_procurement", {}),
            ("get_caiso_renewables_report", {}),
            ("get_curtailed_non_operational_generator_report", {}),
            ("get_curtailment", {}),
            ("get_curtailment_legacy", {}),
            ("get_edam_wind_solar_forecast", {}),
            ("get_fuel_mix", {}),
            ("get_gas_prices", {}),
            ("get_ghg_allowance", {}),
            ("get_intertie_constraint_shadow_prices_real_time_5_min", {}),
            ("get_interval_nomogram_branch_shadow_prices_real_time_5_min", {}),
            ("get_ir_rc_prices", {}),
            ("get_ir_rc_requirements_awards_2da", {}),
            ("get_ir_rc_requirements_awards_3da", {}),
            ("get_ir_rc_requirements_awards_dam", {}),
            ("get_lmp", {"market": Markets.DAY_AHEAD_HOURLY}),
            ("get_lmp", {"market": Markets.REAL_TIME_15_MIN}),
            ("get_lmp", {"market": Markets.REAL_TIME_5_MIN}),
            ("get_lmp_day_ahead_hourly", {}),
            ("get_lmp_hasp_15_min", {}),
            ("get_lmp_real_time_15_min", {}),
            ("get_lmp_real_time_5_min", {}),
            ("get_lmp_scheduling_point_tie_day_ahead_hourly", {}),
            ("get_lmp_scheduling_point_tie_real_time_15_min", {}),
            ("get_lmp_scheduling_point_tie_real_time_5_min", {}),
            ("get_load", {}),
            ("get_load_forecast", {}),
            ("get_load_forecast_15_min", {}),
            ("get_load_forecast_5_min", {}),
            ("get_load_forecast_day_ahead", {}),
            ("get_load_forecast_seven_day_ahead", {}),
            ("get_load_forecast_two_day_ahead", {}),
            ("get_load_hourly", {}),
            ("get_nomogram_branch_shadow_price_forecast_15_min", {}),
            ("get_nomogram_branch_shadow_prices_day_ahead_hourly", {}),
            ("get_nomogram_branch_shadow_prices_hasp_hourly", {}),
            ("get_price_corrections", {}),
            ("get_renewables_forecast_dam", {}),
            ("get_renewables_forecast_hasp", {}),
            ("get_renewables_forecast_rtd", {}),
            ("get_renewables_forecast_rtpd", {}),
            ("get_renewables_hourly", {}),
            ("get_seven_day_resource_adequacy_outlook", {}),
            ("get_storage", {}),
            ("get_system_load_and_resource_schedules_day_ahead", {}),
            ("get_system_load_and_resource_schedules_hasp", {}),
            ("get_system_load_and_resource_schedules_real_time_5_min", {}),
            ("get_system_load_and_resource_schedules_ruc", {}),
            ("get_tie_flows_real_time", {}),
            ("get_tie_flows_real_time_15_min", {}),
        ],
    )
    def test_latest_not_supported(self, method, arguments):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest", **arguments)

    def travel_to_yesterday(self, hours: int = 23, minutes: int = 56):
        """Always go to the end of yesterday. CAISO's current file has times but no
        date, and is the real one, so the clock must be later than any time in it."""
        return super().travel_to_yesterday(hours=23, minutes=56)

    trading_hub_locations = CAISO().trading_hub_locations

    """get_aggregated_generation_outages"""

    AGGREGATED_GENERATION_OUTAGES_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Trading Hub",
        "Aggregated",
        "Hydro",
        "Not Available",
        "Renewable",
        "Thermal",
    ]

    def _check_aggregated_generation_outages(self, df: pd.DataFrame) -> None:
        assert df.columns.tolist() == self.AGGREGATED_GENERATION_OUTAGES_COLUMNS
        assert df.shape[0] > 0
        assert set(df["Trading Hub"].unique()) == {
            "NP15",
            "PACE",
            "PACW",
            "SP15",
            "ZP26",
        }
        interval_minutes = (
            df["Interval End"] - df["Interval Start"]
        ).dt.total_seconds() / 60
        assert (interval_minutes == 60).all()
        assert not df.duplicated(
            subset=[
                "Interval Start",
                "Publish Time",
                "Trading Hub",
            ],
        ).any()
        assert df["Aggregated"].notna().all()
        breakdown_hubs = {"NP15", "PACE", "PACW", "SP15"}
        breakdown = df[df["Trading Hub"].isin(breakdown_hubs)]
        component_sum = breakdown[
            ["Hydro", "Not Available", "Renewable", "Thermal"]
        ].sum(axis=1, min_count=1)
        assert (breakdown["Aggregated"] == component_sum).all()
        assert df.loc[df["Trading Hub"] == "ZP26", "Aggregated"].notna().all()
        assert df.loc[df["Trading Hub"] == "ZP26", "Thermal"].isna().all()
        for column in [
            "Aggregated",
            "Hydro",
            "Not Available",
            "Renewable",
            "Thermal",
        ]:
            assert pd.api.types.is_numeric_dtype(df[column])

    @pytest.mark.parametrize(
        "start, end",
        [("2026-06-08", "2026-06-10")],
    )
    def test_get_aggregated_generation_outages_date_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_aggregated_generation_outages_{start}_{end}.yaml",
        ):
            df = self.iso.get_aggregated_generation_outages(
                date=start,
                end=end,
            )
            self._check_aggregated_generation_outages(df)
            assert df["Publish Time"].unique().tolist() == [
                self.local_start_of_day(start),
                self.local_start_of_day(start) + pd.Timedelta(days=1),
            ]
            assert df["Interval Start"].min() == self.local_start_of_day(start)
            assert df["Interval End"].max() == self.local_start_of_day(
                end,
            ) + pd.Timedelta(days=29)

    """get_as"""

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_as_prices(self, date):
        with caiso_vcr.use_cassette(f"test_get_as_prices_{date}.yaml"):
            df = self.iso.get_as_prices(date)

            assert df.shape[0] > 0

            assert df.columns.tolist() == [
                "Time",
                "Interval Start",
                "Interval End",
                "Region",
                "Market",
                "Non-Spinning Reserves",
                "Regulation Down",
                "Regulation Mileage Down",
                "Regulation Mileage Up",
                "Regulation Up",
                "Spinning Reserves",
            ]

    AS_PRICES_REAL_TIME_15_MIN_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Region",
        "Non-Spinning Reserves",
        "Regulation Down",
        "Regulation Mileage Down",
        "Regulation Mileage Up",
        "Regulation Up",
        "Spinning Reserves",
    ]

    def _check_as_prices_real_time_15_min(self, df: pd.DataFrame) -> None:
        assert df.shape[0] > 0
        assert df.columns.tolist() == self.AS_PRICES_REAL_TIME_15_MIN_COLUMNS

        interval_minutes = (
            df["Interval End"] - df["Interval Start"]
        ).dt.total_seconds() / 60
        assert (interval_minutes == 15).all()

        assert not df.duplicated(
            subset=["Interval Start", "Region"],
        ).any()

    @pytest.mark.parametrize(
        "start, end",
        [("2026-08-24 00:00", "2026-08-24 02:00")],
    )
    def test_get_as_prices_real_time_15_min_date_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_as_prices_real_time_15_min_{start}_{end}.yaml",
        ):
            df = self.iso.get_as_prices_real_time_15_min(date=start, end=end)
            self._check_as_prices_real_time_15_min(df)

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_as_procurement(self, date):
        with caiso_vcr.use_cassette(f"test_get_as_procurement_{date}.yaml"):
            for market in ["DAM", "RTM"]:
                df = self.iso.get_as_procurement(date, market=market)
                self._check_as_data(df, market)

    """get_price_corrections"""

    PRICE_CORRECTIONS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Trade Date",
        "Hour Ending",
        "Interval",
        "Market",
        "Affected Area",
        "Correction Method",
        "Correction Count",
        "Energy Type",
        "Correction Reason",
        "Report Generated",
    ]

    # PRC_CORR_GRP serves one trade date per request, so the range exercises the
    # per-day fetch and concatenation.
    @pytest.mark.parametrize("start, end", [("2026-10-05", "2026-10-07")])
    def test_get_price_corrections(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_price_corrections_{start}_{end}.yaml",
        ):
            df = self.iso.get_price_corrections(date=start, end=end)

            assert df.columns.tolist() == self.PRICE_CORRECTIONS_COLUMNS
            assert df.shape[0] > 0

            # Market comes from the PRC_CORR_GRP MARKET column.
            assert set(df["Market"].unique()) <= {"DAM", "RTD", "RTPD", "HASP", "RUC"}

            # Trade Date and Report Generated are Pacific-localized timestamps.
            assert str(df["Trade Date"].dt.tz) == "US/Pacific"
            assert str(df["Report Generated"].dt.tz) == "US/Pacific"

            # The report is keyed by trade date, so every correction falls in the
            # requested range (end exclusive).
            assert df["Trade Date"].min() >= pd.Timestamp(start, tz="US/Pacific")
            assert df["Trade Date"].max() < pd.Timestamp(end, tz="US/Pacific")

            # Placeholder "no corrections" rows are dropped, and a correction is
            # never generated before its trade date.
            assert "No records found for report." not in set(df["Correction Reason"])
            assert (df["Report Generated"] >= df["Trade Date"]).all()

            # Every interval falls within its trade date and has its market's
            # interval length.
            assert (df["Interval Start"] >= df["Trade Date"]).all()
            assert (
                df["Interval Start"] < df["Trade Date"] + pd.DateOffset(days=1)
            ).all()
            interval_minutes = (
                df["Interval End"] - df["Interval Start"]
            ).dt.total_seconds() / 60
            expected_minutes = df["Market"].map(
                {"DAM": 60, "RUC": 60, "HASP": 15, "RTPD": 15, "RTD": 5},
            )
            assert (interval_minutes == expected_minutes).all()

            # One row per correction of an interval.
            assert not df.duplicated(
                subset=[
                    "Interval Start",
                    "Market",
                    "Affected Area",
                    "Correction Method",
                    "Energy Type",
                    "Report Generated",
                ],
            ).any()

            # On 2026-10-06 OASIS repeats two RTD Interval Replacement rows with a
            # blank reason.
            replacements = df[
                (df["Trade Date"] == pd.Timestamp("2026-10-06", tz="US/Pacific"))
                & (df["Correction Method"] == "Interval Replacement")
            ]
            assert len(replacements) == 4
            assert replacements["Correction Reason"].notna().all()

    def test_get_price_corrections_day_ahead_repricing(self):
        # CAISO repriced day-ahead congestion for 2026-10-20 on 2026-11-03 at
        # 10:43 PST (shown as 18:43:03 in OASIS, which reports UTC).
        with caiso_vcr.use_cassette(
            "test_get_price_corrections_day_ahead_repricing_2026-10-20.yaml",
        ):
            df = self.iso.get_price_corrections(date="2026-10-20")

        day_ahead = df[df["Market"] == "DAM"]
        assert day_ahead["Hour Ending"].tolist() == [
            *range(1, 8),
            *range(9, 18),
            19,
            24,
        ]
        assert (
            day_ahead["Report Generated"]
            == pd.Timestamp("2026-11-03 10:43:03", tz="US/Pacific")
        ).all()
        hour_ending_7 = day_ahead[day_ahead["Hour Ending"] == 7].iloc[0]
        assert hour_ending_7["Interval Start"] == pd.Timestamp(
            "2026-10-20 06:00",
            tz="US/Pacific",
        )
        assert hour_ending_7["Interval End"] == pd.Timestamp(
            "2026-10-20 07:00",
            tz="US/Pacific",
        )

    def test_get_price_corrections_raises_when_empty(self, caplog, monkeypatch):
        # Future trade dates have no issued corrections, so the method raises
        # rather than returning an empty frame, letting callers distinguish
        # "no corrections" explicitly. Two attempts are enough to cover the retry.
        monkeypatch.setattr(caiso, "PRICE_CORRECTION_ATTEMPTS", 2)
        with caiso_vcr.use_cassette(
            "test_get_price_corrections_empty_2030-07-01.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_price_corrections(date="2030-07-01")

        assert "OASIS error" in caplog.text

    @pytest.mark.parametrize(
        "file_name,contents,rows",
        [
            # A data file whose bytes happen to contain ".xml" is still data
            ("20261223_PRC_HASP_LMP.csv", b"NODE,MW\nA.xml,1.5\nB,2.5\n", 2),
            # OASIS answers a request it has no data for with an XML document
            ("INVALID_REQUEST.xml", b"<m:ERR_CODE>1000</m:ERR_CODE>", None),
        ],
    )
    def test_oasis_error_document_is_told_by_its_file_name(
        self,
        monkeypatch,
        file_name,
        contents,
        rows,
    ):
        archive = io.BytesIO()
        with ZipFile(archive, "w") as report:
            report.writestr(file_name, contents)
        response = Mock(
            status_code=200,
            content=archive.getvalue(),
            headers={"Content-Disposition": "attachment; filename=report.zip;"},
        )
        monkeypatch.setattr(requests, "get", Mock(return_value=response))

        df = self.iso._get_oasis(
            config={"path": "SingleZip", "queryname": "PRC_HASP_LMP"},
            start=pd.Timestamp("2026-12-23", tz=self.iso.default_timezone),
            end=pd.Timestamp("2026-12-24", tz=self.iso.default_timezone),
            sleep=0,
        )

        if rows is None:
            assert df is None
        else:
            assert len(df) == rows

    def test_oasis_error_message(self):
        # As OASIS served a PRC_CORR_GRP request for a summary still being built.
        contents = (
            b'<?xml version="1.0" encoding="UTF-8"?>\n'
            b'<m:OASISReport xmlns:m="http://www.caiso.com/soa/OASISReport_v1.xsd">\n'
            b"<m:MessagePayload>\n<m:RTO>\n<m:name>CAISO</m:name>\n<m:ERROR>\n"
            b"<m:ERR_CODE>1015</m:ERR_CODE>\n"
            b"<m:ERR_DESC>GroupZip DownLoad is in Processing, Please Submit request "
            b"after Sometime</m:ERR_DESC>\n"
            b"</m:ERROR>\n</m:RTO>\n</m:MessagePayload>\n</m:OASISReport>"
        )

        assert _oasis_error_message(contents) == (
            "OASIS error 1015: GroupZip DownLoad is in Processing, Please Submit "
            "request after Sometime"
        )

    def test_parse_price_corrections_multiline_reason(self):
        # Trade date 2026-10-13 as served by OASIS: the Interval Replacement row
        # lists two reasons separated by an unquoted newline.
        contents = (
            b"TRADE_DATE,HOUR_ENDING,INTERVAL,MARKET,AFFECTED_AREA,"
            b"CORRECTION_METHOD,CORRECTION_COUNT,ENERGY_TYPECODE,"
            b"CORRECTION_REASON,REPORT_GENERATED,GROUP\n"
            b"2026-10-13,24,11,RTD,SYSTEM,Interval Replacement,,,Reason A.\n"
            b"Reason B.,2026-10-23 18:49:57.0,108\n"
            b"2026-10-13,24,11,RTD,SYSTEM,Price Fill (Non-FRP),,,,"
            b"2026-10-21 20:52:42.0,109\n"
        )

        df = self.iso._parse_price_corrections(
            _read_price_corrections_csv(contents),
        )

        assert df.columns.tolist() == self.PRICE_CORRECTIONS_COLUMNS
        assert (df["Trade Date"] == pd.Timestamp("2026-10-13", tz="US/Pacific")).all()
        replacement = df[df["Correction Method"] == "Interval Replacement"].iloc[0]
        assert replacement["Correction Reason"] == "Reason A.; Reason B."
        # REPORT_GENERATED is UTC.
        assert replacement["Report Generated"] == pd.Timestamp(
            "2026-10-23 18:49:57",
            tz="UTC",
        )
        assert replacement["Interval Start"] == pd.Timestamp(
            "2026-10-13 23:50",
            tz="US/Pacific",
        )

    def test_parse_price_corrections_daylight_saving_hours(self):
        # OASIS hour endings follow wall-clock time: on the fall-back day the
        # repeated 01:00 hour is hour ending 25, and on the spring-forward day
        # hour ending 3 is skipped.
        contents = (
            b"TRADE_DATE,HOUR_ENDING,INTERVAL,MARKET,AFFECTED_AREA,"
            b"CORRECTION_METHOD,CORRECTION_COUNT,ENERGY_TYPECODE,"
            b"CORRECTION_REASON,REPORT_GENERATED,GROUP\n"
            b"2025-11-02,2,1,DAM,LOCAL,Selective Recalculation,1,EN,Reason.,"
            b"2025-11-10 18:00:00.0,1\n"
            b"2025-11-02,25,1,DAM,LOCAL,Selective Recalculation,1,EN,Reason.,"
            b"2025-11-10 18:00:00.0,2\n"
            b"2025-11-02,3,1,DAM,LOCAL,Selective Recalculation,1,EN,Reason.,"
            b"2025-11-10 18:00:00.0,3\n"
            b"2026-03-08,2,12,RTD,LOCAL,Selective Recalculation,1,EN,Reason.,"
            b"2026-03-16 18:00:00.0,4\n"
            b"2026-03-08,4,1,RTD,LOCAL,Selective Recalculation,1,EN,Reason.,"
            b"2026-03-16 18:00:00.0,5\n"
        )

        df = self.iso._parse_price_corrections(
            _read_price_corrections_csv(contents),
        )

        interval_start_utc = (
            df.set_index(["Trade Date", "Hour Ending", "Interval"])["Interval Start"]
            .dt.tz_convert("UTC")
            .to_dict()
        )
        fall_back = pd.Timestamp("2025-11-02", tz="US/Pacific")
        spring_forward = pd.Timestamp("2026-03-08", tz="US/Pacific")
        assert interval_start_utc == {
            (fall_back, 2, 1): pd.Timestamp("2025-11-02 08:00", tz="UTC"),
            (fall_back, 25, 1): pd.Timestamp("2025-11-02 09:00", tz="UTC"),
            (fall_back, 3, 1): pd.Timestamp("2025-11-02 10:00", tz="UTC"),
            (spring_forward, 2, 12): pd.Timestamp("2026-03-08 09:55", tz="UTC"),
            (spring_forward, 4, 1): pd.Timestamp("2026-03-08 10:00", tz="UTC"),
        }

    """get_ir_rc_prices"""

    IR_RC_PRICES_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Location",
        "Product",
        "MCP",
        "Capacity",
        "Congestion",
        "Loss",
    ]

    def _check_ir_rc_prices(self, df: pd.DataFrame) -> None:
        assert df.columns.tolist() == self.IR_RC_PRICES_COLUMNS
        assert df.shape[0] > 0
        assert set(df["Product"].unique()) == {"IRU", "IRD", "RCU", "RCD"}
        interval_minutes = (
            df["Interval End"] - df["Interval Start"]
        ).dt.total_seconds() / 60
        assert (interval_minutes == 60).all()
        assert not df.duplicated(
            subset=["Interval Start", "Location", "Product"],
        ).any()
        ir_loss_null = df.loc[df["Product"].isin(["IRU", "IRD"]), "Loss"].isna().all()
        assert ir_loss_null

    @pytest.mark.parametrize(
        "start, end",
        [("2026-05-01", "2026-05-03")],
    )
    def test_get_ir_rc_prices_date_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_ir_rc_prices_{start}_{end}.yaml",
        ):
            df = self.iso.get_ir_rc_prices(date=start, end=end)
            self._check_ir_rc_prices(df)
            assert df["Interval Start"].min() == self.local_start_of_day(start)
            assert df["Interval Start"].max() == self.local_start_of_day(
                end,
            ) - pd.Timedelta(hours=1)

    """get_ir_rc_requirements_awards"""

    IR_RC_REQUIREMENTS_AWARDS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "BAA",
        "Product",
        "Type",
        "MW",
    ]

    def _check_ir_rc_requirements_awards(self, df: pd.DataFrame) -> None:
        assert df.columns.tolist() == self.IR_RC_REQUIREMENTS_AWARDS_COLUMNS
        assert df.shape[0] > 0
        assert set(df["Product"].unique()).issubset({"IRU", "IRD", "RCU", "RCD"})
        assert set(df["Type"].unique()) == {"Requirement", "Award"}
        interval_minutes = (
            df["Interval End"] - df["Interval Start"]
        ).dt.total_seconds() / 60
        assert (interval_minutes == 60).all()
        assert not df.duplicated(
            subset=["Interval Start", "BAA", "Product", "Type"],
        ).any()
        assert pd.api.types.is_numeric_dtype(df["MW"])

    @pytest.mark.parametrize("date", ["2026-05-01"])
    def test_get_ir_rc_requirements_awards_2da(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_ir_rc_requirements_awards_2da_{date}.yaml",
        ):
            df = self.iso.get_ir_rc_requirements_awards_2da(date=date)
            self._check_ir_rc_requirements_awards(df)
            assert set(df["Product"].unique()) == {"IRU", "IRD"}
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval Start"].max() == self.local_start_of_day(
                date,
            ) + pd.Timedelta(hours=23)

    @pytest.mark.parametrize("date", ["2026-05-01"])
    def test_get_ir_rc_requirements_awards_3da(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_ir_rc_requirements_awards_3da_{date}.yaml",
        ):
            df = self.iso.get_ir_rc_requirements_awards_3da(date=date)
            self._check_ir_rc_requirements_awards(df)
            assert set(df["Product"].unique()) == {"IRU", "IRD"}
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval Start"].max() == self.local_start_of_day(
                date,
            ) + pd.Timedelta(hours=23)

    @pytest.mark.parametrize(
        "start, end",
        [("2026-05-01", "2026-05-02")],
    )
    def test_get_ir_rc_requirements_awards_dam_date_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_ir_rc_requirements_awards_dam_{start}_{end}.yaml",
        ):
            df = self.iso.get_ir_rc_requirements_awards_dam(
                date=start,
                end=end,
            )
            self._check_ir_rc_requirements_awards(df)
            assert set(df["Product"].unique()) == {"IRU", "IRD", "RCU", "RCD"}
            assert df["Interval Start"].min() == self.local_start_of_day(start)
            assert df["Interval Start"].max() == self.local_start_of_day(
                end,
            ) - pd.Timedelta(hours=1)

    """get_fuel_mix"""

    # NOTE: these dates are across the DST transition which caused a bug in the past
    @pytest.mark.parametrize(
        "date",
        [
            (
                pd.Timestamp("2023-11-05 09:55:00+0000", tz="UTC"),
                pd.Timestamp("2023-11-05 20:49:26.038069+0000", tz="UTC"),
            ),
        ],
    )
    def test_fuel_mix_across_dst_transition(self, date):
        with caiso_vcr.use_cassette(
            f"test_fuel_mix_dst_transition_{date[0].strftime('%Y-%m-%d')}.yaml",
            match_on=["method", "scheme", "host", "port", "path"],
        ):
            df = self.iso.get_fuel_mix(date=date)
            self._check_fuel_mix(df)

    """get_load_forecast"""

    def _check_load_forecast(
        self,
        df: pd.DataFrame,
        expected_interval_minutes: int | None = None,
    ):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "TAC Area Name",
            "Load Forecast",
        ]

        if expected_interval_minutes:
            interval_minutes = (
                df["Interval End"] - df["Interval Start"]
            ).dt.total_seconds() / 60
            assert (interval_minutes == expected_interval_minutes).all()

        assert df["Publish Time"].max() < self.local_now()

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=3),
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=2),
            ),
        ],
    )
    def test_get_load_forecast_15_min_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_load_forecast_15_min_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_15_min(date, end=end)
            self._check_load_forecast(df, expected_interval_minutes=15)

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=3),
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=2),
            ),
        ],
    )
    def test_get_load_forecast_5_min_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_load_forecast_5_min_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_5_min(date, end=end)
            self._check_load_forecast(df, expected_interval_minutes=5)

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=3),
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=2),
            ),
        ],
    )
    def test_get_load_forecast_day_ahead_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_load_forecast_day_ahead_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_day_ahead(date, end=end)
            self._check_load_forecast(df, expected_interval_minutes=60)

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=3),
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=2),
            ),
        ],
    )
    def test_get_load_forecast_two_day_ahead_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_load_forecast_two_day_ahead_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_two_day_ahead(date, end=end)
            self._check_load_forecast(df, expected_interval_minutes=60)

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=3),
                pd.Timestamp.today(tz=iso.default_timezone).normalize()
                - pd.DateOffset(days=2),
            ),
        ],
    )
    def test_get_load_forecast_seven_day_ahead_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_load_forecast_seven_day_ahead_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_seven_day_ahead(date, end=end)
            self._check_load_forecast(df, expected_interval_minutes=60)

    """get_seven_day_resource_adequacy_outlook"""

    def _seven_day_resource_adequacy_outlook_columns(self) -> list[str]:
        return [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Demand",
            "Net Demand",
            "Day Ahead Demand Forecast",
            "Day Ahead Net Demand Forecast",
            "Resource Adequacy Capacity Forecast",
            "Net Resource Adequacy Capacity Forecast",
            "Reserve Requirement",
            "Reserve Requirement Forecast",
            "Resource Adequacy Credits",
        ]

    @pytest.mark.parametrize("date", ["2026-03-11"])
    def test_get_seven_day_resource_adequacy_outlook_historical(self, date: str):
        with caiso_vcr.use_cassette(
            f"test_get_seven_day_resource_adequacy_outlook_{date}.yaml",
            match_on=["method", "scheme", "host", "port", "path"],
        ):
            df = self.iso.get_seven_day_resource_adequacy_outlook(date)
        assert df.shape[0] > 0
        assert (
            df.columns.tolist() == self._seven_day_resource_adequacy_outlook_columns()
        )
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()
        assert df["Publish Time"].nunique() == 1
        expected_pub = pd.Timestamp(date, tz=self.iso.default_timezone).normalize()
        assert (df["Publish Time"] == expected_pub).all()
        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize("start, end", [("2026-03-11", "2026-03-13")])
    def test_get_seven_day_resource_adequacy_outlook_date_range(
        self,
        start: str,
        end: str,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_seven_day_resource_adequacy_outlook_{start}_{end}.yaml",
            match_on=["method", "scheme", "host", "port", "path"],
        ):
            df = self.iso.get_seven_day_resource_adequacy_outlook(start, end=end)
        assert df.shape[0] > 0
        assert (
            df.columns.tolist() == self._seven_day_resource_adequacy_outlook_columns()
        )
        assert df["Publish Time"].nunique() == 2
        assert df.columns[:3].tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
        ]
        for col in ["Interval Start", "Interval End", "Publish Time"]:
            assert isinstance(df.loc[0][col], pd.Timestamp)
            assert df.loc[0][col].tz is not None
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()
        sorted_df = df.sort_values(
            by=["Interval Start", "Publish Time"],
            kind="mergesort",
        )
        assert sorted_df["Interval Start"].is_monotonic_increasing

    def test_get_seven_day_resource_adequacy_outlook_today(self):
        with caiso_vcr.use_cassette(
            "test_get_seven_day_resource_adequacy_outlook_today.yaml",
            match_on=["method", "scheme", "host", "port", "path"],
        ):
            start_of_today = self.local_start_of_today()
            df = self.iso.get_seven_day_resource_adequacy_outlook("today")
        assert (
            df.columns.tolist() == self._seven_day_resource_adequacy_outlook_columns()
        )
        assert (df["Publish Time"] == start_of_today).all()

    """get_solar_and_wind_forecast_dam"""

    def _check_solar_and_wind_forecast(self, df, expected_count_unique_publish_times):
        assert df.shape[0] > 0

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Location",
            "Solar MW",
            "Wind MW",
        ]

        # OASIS also lists AVA_ for recent dates, which is not a CAISO trading hub.
        assert set(df["Location"]) - {"AVA_"} == {"CAISO", "NP15", "SP15", "ZP26"}

        totals = df.loc[df["Location"] == "CAISO"]
        non_totals = df.loc[df["Location"] != "CAISO"]

        assert math.isclose(
            totals["Solar MW"].sum(),
            non_totals["Solar MW"].sum(),
            rel_tol=0.01,
        )

        assert math.isclose(
            totals["Wind MW"].sum(),
            non_totals["Wind MW"].sum(),
            rel_tol=0.01,
        )

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        # Make sure there are no future publish times
        assert df["Publish Time"].max() < self.local_now()
        assert df["Publish Time"].nunique() == expected_count_unique_publish_times

    def _check_edam_wind_solar_forecast(self, df: pd.DataFrame) -> None:
        assert df.shape[0] > 0

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "BAA",
            "Solar",
            "Wind",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        assert isinstance(df.loc[0]["Publish Time"], pd.Timestamp)
        assert df.loc[0]["Publish Time"].tz is not None

        assert pd.api.types.is_numeric_dtype(df["Solar"])
        assert pd.api.types.is_numeric_dtype(df["Wind"])

        assert df["BAA"].notna().all()
        assert not df.duplicated(subset=["Interval Start", "BAA"]).any()

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    @pytest.mark.parametrize("start, end", [(HISTORICAL_START, HISTORICAL_TWO_DAY_END)])
    def test_get_renewables_forecast_dam_historical_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_renewables_forecast_dam_{start}_{end}.yaml",
        ):
            start = pd.Timestamp(start)
            end = pd.Timestamp(end)

            df = self.iso.get_renewables_forecast_dam(start, end=end)

            # Only 2 days of data because the end date is exclusive
            self._check_solar_and_wind_forecast(df, 2)

            assert df["Interval Start"].min() == self.local_start_of_day(start)
            assert df["Interval Start"].max() == self.local_start_of_day(
                end,
            ) - pd.Timedelta(hours=1)

    def test_get_renewables_forecast_dam_future_date_range(self):
        with caiso_vcr.use_cassette(
            "test_get_renewables_forecast_dam_future_date_range.yaml",
        ):
            start = self.local_today() + pd.Timedelta(days=1)
            end = start + pd.Timedelta(days=2)

            df = self.iso.get_renewables_forecast_dam(start, end=end)

            self._check_solar_and_wind_forecast(df, 1)

    """get_edam_wind_solar_forecast"""

    def test_get_edam_wind_solar_forecast_today(self):
        with caiso_vcr.use_cassette(
            "test_get_edam_wind_solar_forecast_today.yaml",
        ):
            start_of_today = self.local_start_of_today()
            df = self.iso.get_edam_wind_solar_forecast("today")
        self._check_edam_wind_solar_forecast(df)

        assert df["Interval Start"].min() == start_of_today
        assert df["Interval End"].max() == start_of_today + pd.DateOffset(days=1)

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_renewables_forecast_hasp_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_renewables_forecast_hasp_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_renewables_forecast_hasp(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Location",
                "Solar",
                "Wind",
            ]
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )
            assert (
                (df["Interval Start"] - df["Publish Time"]) == pd.Timedelta(minutes=90)
            ).all()

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_renewables_hourly_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_renewables_hourly_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_renewables_hourly(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location",
                "Solar",
                "Wind",
            ]
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_renewables_forecast_rtd_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_renewables_forecast_rtd_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_renewables_forecast_rtd(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Location",
                "Solar",
                "Wind",
            ]
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_renewables_forecast_rtpd_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_renewables_forecast_rtpd_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_renewables_forecast_rtpd(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Location",
                "Solar",
                "Wind",
            ]
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    """get_curtailment_legacy"""

    def _check_curtailment_legacy(self, df: pd.DataFrame):
        assert df.shape[0] > 0
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Curtailment Type",
            "Curtailment Reason",
            "Fuel Type",
            "Curtailment (MWh)",
            "Curtailment (MW)",
        ]
        self._check_time_columns(df)

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_curtailment_legacy(self, date):
        with caiso_vcr.use_cassette(f"test_get_curtailment_legacy_{date}.yaml"):
            df = self.iso.get_curtailment_legacy(date)
            assert df.shape == (31, 8)
            self._check_curtailment_legacy(df)

    @pytest.mark.parametrize("date", ["2022-03-15"])
    def test_get_curtailment_legacy_2_pages(self, date):
        # test that the function can handle 2 pages of data
        with caiso_vcr.use_cassette(f"test_get_curtailment_legacy_2_pages_{date}.yaml"):
            df = self.iso.get_curtailment_legacy(date)
            assert df.shape == (55, 8)
            self._check_curtailment_legacy(df)

    @pytest.mark.parametrize("date", ["2022-03-16"])
    def test_get_curtailment_legacy_3_pages(self, date):
        # test that the function can handle 3 pages of data
        with caiso_vcr.use_cassette(f"test_get_curtailment_legacy_3_pages_{date}.yaml"):
            df = self.iso.get_curtailment_legacy(date)
            assert df.shape == (76, 8)
            self._check_curtailment_legacy(df)

    @pytest.mark.parametrize("date", ["2021-12-02", "2025-01-02"])
    def test_get_curtailment_legacy_special_dates(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_curtailment_legacy_special_dates_{date}.yaml",
        ):
            df = self.iso.get_curtailment_legacy(date)
            self._check_curtailment_legacy(df)

    """get_curtailment"""

    def _check_curtailment(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Curtailment Type",
            "Curtailment Reason",
            "Fuel Type",
            "Curtailment MWH",
            "Curtailment MW",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def test_get_curtailment_specific_date(self):
        date = self.local_today() - pd.DateOffset(days=2)
        with caiso_vcr.use_cassette(f"test_get_curtailment_{date}.yaml"):
            df = self.iso.get_curtailment(date)

        self._check_curtailment(df)

        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval Start"].max() == self.local_start_of_day(
            date,
        ) + pd.DateOffset(days=1) - pd.Timedelta(hours=1)

    def test_get_curtailment_date_range(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=5)
        end_date = start_date + pd.DateOffset(days=3)

        with caiso_vcr.use_cassette(
            f"test_get_curtailment_date_range_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_curtailment(start_date, end=end_date)

        self._check_curtailment(df)

        assert df["Interval Start"].min() == start_date
        assert df["Interval Start"].max() == end_date - pd.Timedelta(hours=1)

    # Some of the data structure changes in July 2025, so add tests making sure we
    # can cover existing data
    def test_get_curtailment_june_and_july_2025(self):
        start_date = pd.Timestamp("2025-06-29", tz=self.iso.default_timezone)
        end_date = pd.Timestamp("2025-07-02", tz=self.iso.default_timezone)

        with caiso_vcr.use_cassette(
            f"test_get_curtailment_june_and_july_2025_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_curtailment(start_date, end=end_date)

        self._check_curtailment(df)

        assert df["Interval Start"].min() == start_date
        assert df["Interval Start"].max() == end_date - pd.Timedelta(hours=1)

    # The report's year-to-date chart ends on October, whose month ends at the
    # ambiguous hour when daylight saving time ends unless it starts at midnight
    def test_get_curtailment_october_2026(self):
        date = pd.Timestamp("2026-10-01", tz=self.iso.default_timezone)

        with caiso_vcr.use_cassette("test_get_curtailment_2026-10-01.yaml"):
            df = self.iso.get_curtailment(date)

        self._check_curtailment(df)

        assert df["Interval Start"].min() == date
        assert df["Interval Start"].max() == date + pd.Timedelta(hours=23)

    # On the last day of a month the report's rolling 13-month chart shows only
    # the 12 months ending with the current one
    def test_get_curtailment_last_day_of_month(self):
        date = pd.Timestamp("2025-06-30", tz=self.iso.default_timezone)

        with caiso_vcr.use_cassette("test_get_curtailment_2025-06-30.yaml"):
            df = self.iso.get_curtailment(date)
            monthly = self.iso.get_caiso_renewables_report(date)[
                "curtailment_percentage_monthly"
            ]

        self._check_curtailment(df)
        assert df["Interval Start"].min() == date
        assert df["Interval Start"].max() == date + pd.Timedelta(hours=23)

        assert monthly["Interval Start"].iloc[0] == pd.Timestamp(
            "2024-06-01",
            tz=self.iso.default_timezone,
        )
        assert pd.isna(monthly["Percent"].iloc[0])
        assert monthly["Interval Start"].iloc[-1] == pd.Timestamp(
            "2025-06-01",
            tz=self.iso.default_timezone,
        )
        assert monthly["Percent"].iloc[-1] == 3.07

    @pytest.mark.parametrize("date", ["2026-03-20", "2026-10-01", "2026-11-10"])
    def test_renewables_report_days_and_months_start_at_local_midnight(self, date):
        base_date = pd.Timestamp(date, tz=self.iso.default_timezone)

        for _, timestamps, _, unit, _ in get_dataframe_config_for_renewables_report(
            base_date,
            self.iso.default_timezone,
        ):
            if unit in ("day", "month"):
                assert (timestamps == timestamps.normalize()).all()

    def test_renewables_report_slots_follow_the_wall_clock_when_dst_ends(self):
        """The report has one 1 AM hour on a 25-hour day. It is the first one,
        and every later value keeps its wall-clock hour."""
        configs = get_dataframe_config_for_renewables_report(
            pd.Timestamp("2026-11-01", tz=self.iso.default_timezone),
            self.iso.default_timezone,
        )
        hourly = next(
            timestamps
            for name, timestamps, _, _, _ in configs
            if name == "solar_curtailment_total_hourly"
        )

        assert len(hourly) == 24
        assert hourly[1] == pd.Timestamp("2026-11-01 01:00", tz="-07:00")
        assert hourly[2] == pd.Timestamp("2026-11-01 02:00", tz="-08:00")
        assert hourly[-1] == pd.Timestamp("2026-11-01 23:00", tz="-08:00")

    def test_renewables_report_has_no_2_am_hour_when_dst_starts(self):
        configs = get_dataframe_config_for_renewables_report(
            pd.Timestamp("2026-03-08", tz=self.iso.default_timezone),
            self.iso.default_timezone,
        )
        five_minute = next(
            timestamps
            for name, timestamps, _, _, _ in configs
            if name == "solar_generation_caiso_5_min"
        )

        assert len(five_minute) == 288
        assert five_minute.isna().sum() == 12
        assert five_minute[23] == pd.Timestamp("2026-03-08 01:55", tz="-08:00")
        assert five_minute[36] == pd.Timestamp("2026-03-08 03:00", tz="-07:00")
        assert five_minute[-1] == pd.Timestamp("2026-03-08 23:55", tz="-07:00")

    @pytest.mark.parametrize(
        "date, expected_rows, second_hour_start, last_start",
        [
            (
                "2026-11-01",
                288,
                pd.Timestamp("2026-11-01 02:00", tz="-08:00"),
                pd.Timestamp("2026-11-01 23:55", tz="-08:00"),
            ),
            (
                "2026-03-08",
                276,
                pd.Timestamp("2026-03-08 03:00", tz="-07:00"),
                pd.Timestamp("2026-03-08 23:55", tz="-07:00"),
            ),
        ],
    )
    def test_daily_energy_storage_slots_follow_the_wall_clock_on_dst_days(
        self,
        date,
        expected_rows,
        second_hour_start,
        last_start,
    ):
        """The report always has 288 five-minute values. Value 24 belongs to the
        hour after 1 AM on the wall clock, and the day ends at 23:55."""
        html = f"var tot_charge_rtd = {list(range(288))};"
        report_start = pd.Timestamp(date, tz=self.iso.default_timezone)

        df = daily_energy_storage.build_storage_soc_rtd(html, report_start)

        assert len(df) == expected_rows
        assert df["Interval Start"].notna().all()
        slot = 36 if date == "2026-03-08" else 24
        assert df.loc[df["SOC"] == slot, "Interval Start"].iloc[0] == second_hour_start
        assert df["Interval Start"].iloc[-1] == last_start
        assert df["SOC"].iloc[-1] == 287

    @pytest.mark.parametrize(
        "date_str, expected_start, expected_end",
        [
            ("2026-06-15", "20260615T07:00-0000", "20260616T07:00-0000"),
            ("2026-11-01", "20261101T07:00-0000", "20261102T08:00-0000"),
            ("2026-03-08", "20260308T08:00-0000", "20260309T07:00-0000"),
        ],
    )
    def test_caiso_handle_start_end_covers_full_local_day_on_dst_days(
        self,
        date_str,
        expected_start,
        expected_end,
    ):
        day_start = pd.Timestamp(date_str, tz=self.iso.default_timezone)
        next_day_start = day_start + pd.DateOffset(days=1)

        assert _caiso_handle_start_end(day_start) == (expected_start, expected_end)
        assert _caiso_handle_start_end(day_start, next_day_start) == (
            expected_start,
            expected_end,
        )

    @pytest.mark.parametrize(
        "date_str, expected_start, expected_end",
        [
            ("2026-03-07 02:30", "20260307T10:30-0000", "20260308T10:30-0000"),
            ("2026-10-31 01:30", "20261031T08:30-0000", "20261101T08:30-0000"),
        ],
    )
    def test_caiso_handle_start_end_keeps_24_hours_for_non_midnight(
        self,
        date_str,
        expected_start,
        expected_end,
    ):
        start = pd.Timestamp(date_str, tz=self.iso.default_timezone)
        assert _caiso_handle_start_end(start) == (expected_start, expected_end)

    """get_gas_prices"""

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_gas_prices(self, date):
        with caiso_vcr.use_cassette(f"test_get_gas_prices_{date}.yaml"):
            # no fuel region
            df = self.iso.get_gas_prices(date=date)

            n_unique = 153
            assert df["Fuel Region Id"].nunique() == n_unique
            assert len(df) == n_unique * 24

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_gas_prices_single_fuel_region(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_gas_prices_single_fuel_region_{date}.yaml",
        ):
            df = self.iso.get_gas_prices(date=date, fuel_region_id="FRPGE2GHG")
            assert df["Fuel Region Id"].unique().tolist() == ["FRPGE2GHG"]
            assert len(df) == 24

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_gas_prices_list_of_fuel_regions(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_gas_prices_list_of_fuel_regions_{date}.yaml",
        ):
            test_region_1 = "FRPGE2GHG"
            test_region_2 = "FRSCE8GHG"
            df = self.iso.get_gas_prices(
                date=date,
                fuel_region_id=[
                    test_region_1,
                    test_region_2,
                ],
            )
            assert set(df["Fuel Region Id"].unique()) == {test_region_1, test_region_2}
            assert len(df) == 24 * 2

    """get_fuel_regions"""

    def test_get_fuel_regions(self):
        with caiso_vcr.use_cassette("test_get_fuel_regions.yaml"):
            df = self.iso.get_fuel_regions()
            assert df.columns.tolist() == [
                "Fuel Region Id",
                "Pricing Hub",
                "Transportation Cost",
                "Fuel Reimbursement Rate",
                "Cap and Trade Credit",
                "Miscellaneous Costs",
                "Balancing Authority",
            ]
            assert df.shape[0] > 180

    """get_ghg_allowance"""

    @pytest.mark.parametrize("date", ["2022-10-15"])
    def test_get_ghg_allowance(self, date):
        with caiso_vcr.use_cassette(f"test_get_ghg_allowance_{date}.yaml"):
            df = self.iso.get_ghg_allowance(date)

            assert len(df) == 1
            assert df.columns.tolist() == [
                "Time",
                "Interval Start",
                "Interval End",
                "GHG Allowance Price",
            ]

    """get_lmp"""

    lmp_cols = [
        "Time",
        "Interval Start",
        "Interval End",
        "Market",
        "Location",
        "Location Type",
        "LMP",
        "Energy",
        "Congestion",
        "Loss",
        "GHG",
    ]

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
    )
    def test_lmp_date_range(self, market):
        with caiso_vcr.use_cassette(f"test_lmp_date_range_{market.value.lower()}.yaml"):
            super().test_lmp_date_range(market=market)

    # test_lmp_date_range covers the day-ahead market
    @with_markets(
        Markets.REAL_TIME_15_MIN,
        Markets.REAL_TIME_5_MIN,
    )
    def test_get_lmp_historical(self, market):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_historical_{market.value.lower()}.yaml",
        ):
            super().test_get_lmp_historical(market=market, date_str=HISTORICAL_START)

    @pytest.mark.parametrize("date", ["today"])
    def test_get_lmp_locations_must_be_list(self, date):
        with caiso_vcr.use_cassette(f"test_get_lmp_locations_must_be_list_{date}.yaml"):
            with pytest.raises(AssertionError):
                self.iso.get_lmp(date, locations="foo", market="REAL_TIME_5_MIN")

    @pytest.mark.parametrize(
        ("method", "market", "interval_minutes", "fewest_nodes"),
        [
            # The day-ahead market covers fewer balancing areas
            ("get_lmp_day_ahead_hourly", Markets.DAY_AHEAD_HOURLY, 60, 8_000),
            ("get_lmp_real_time_15_min", Markets.REAL_TIME_15_MIN, 15, 15_000),
            ("get_lmp_real_time_5_min", Markets.REAL_TIME_5_MIN, 5, 15_000),
        ],
    )
    def test_get_lmp_of_all_nodes(
        self,
        method,
        market,
        interval_minutes,
        fewest_nodes,
    ):
        # Ask for one interval, because a day of every node takes minutes. CAISO's file
        # can hold later ones too.
        start = self.local_start_of_today() - pd.DateOffset(days=3)
        end = start + pd.Timedelta(minutes=interval_minutes)
        with caiso_vcr.use_cassette(f"test_{method}_all_nodes_{start.date()}.yaml"):
            df = getattr(self.iso, method)(start, end=end)

        assert df["Market"].unique().tolist() == [market.value]
        assert df["Interval Start"].min() == start
        assert (df["Interval End"] - df["Interval Start"]).unique() == end - start
        assert not df.duplicated(["Interval Start", "Location"]).any()
        assert df.groupby("Interval Start")["Location"].nunique().min() > fewest_nodes
        assert {"Trading Hub", "DLAP", "Node", "AP Node"} >= set(df["Location Type"])
        components = df["Energy"] + df["Congestion"] + df["Loss"] + df["GHG"]
        assert np.allclose(df["LMP"], components, atol=0.01)

    def test_get_lmp_day_ahead_hourly_of_all_nodes_historical(self):
        start = pd.Timestamp(HISTORICAL_START, tz=self.iso.default_timezone)
        end = start + pd.Timedelta(hours=1)
        with caiso_vcr.use_cassette(
            f"test_get_lmp_day_ahead_hourly_all_nodes_{start.date()}.yaml",
        ):
            df = self.iso.get_lmp_day_ahead_hourly(start, end=end)

        assert df.columns.tolist() == self.lmp_cols
        assert df["Interval Start"].min() == start
        assert df["Location"].nunique() > 8_000
        assert df[["LMP", "Energy", "Congestion", "Loss"]].notna().all().all()

    # all nodes having problems
    # also not working on oasis web portal
    # as of may 11, 2023
    # def test_get_lmp_all_locations_dam(self):
    #     yesterday = pd.Timestamp("today").normalize() - pd.Timedelta(days=1)
    #     df = self.iso.get_lmp(
    #         date=yesterday,
    #         locations="ALL",
    #         market="DAY_AHEAD_HOURLY",
    #         verbose=True,
    #     )
    #     # assert approx 16000 locations
    #     assert df["Location"].nunique() > 16000

    # NOTE(kladar): can't use self.iso.default_timezone because decorator is created before class is initialized
    @pytest.mark.parametrize(
        "end",
        [
            pd.Timestamp("today").tz_localize("US/Pacific").normalize()
            - pd.Timedelta(days=2),
        ],
    )
    def test_get_lmp_with_all_locations_range(self, end: pd.Timestamp) -> None:
        start = end - pd.DateOffset(days=2)
        with caiso_vcr.use_cassette(
            f"test_get_lmp_with_all_locations_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp(
                start=start,
                end=end,
                locations="ALL_AP_NODES",
                market="DAY_AHEAD_HOURLY",
            )
            # assert all days are present
            assert df["Time"].dt.date.nunique() == 2
            # assert approx 1770 locations
            assert df["Location"].nunique() > 1500

    @pytest.mark.parametrize(
        "start, end",
        [
            (
                pd.Timestamp("now").tz_localize("UTC").normalize()
                - pd.Timedelta(days=1),
                pd.Timestamp("now").tz_localize("UTC").normalize()
                - pd.Timedelta(days=1)
                + pd.Timedelta(hours=2),
            ),
        ],
    )
    def test_get_lmp_all_locations_real_time_2_hour(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_all_locations_real_time_2_hour_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            # test two hours
            df = self.iso.get_lmp(
                start=start,
                end=end,
                locations="ALL_AP_NODES",
                market="REAL_TIME_15_MIN",
                verbose=True,
            )
            # assert approx 2150 locations
            assert df["Location"].nunique() > 1900
            assert df["Interval Start"].dt.hour.nunique() == 2

    def test_get_lmp_too_far_in_past_raises_custom_exception(self) -> None:
        # Use a date before the 15-minute market, independent of OASIS retention.
        date = "2000-01-01"
        with caiso_vcr.use_cassette(
            f"test_get_lmp_too_far_in_past_raises_custom_exception_{date}.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_lmp(
                    date=date,
                    locations=self.trading_hub_locations,
                    market="REAL_TIME_15_MIN",
                )

    @pytest.mark.parametrize(
        "start",
        [pd.Timestamp("2021-04-01T03:00").tz_localize("UTC")],
    )
    def test_warning_no_end_date(self, start):
        with caiso_vcr.use_cassette(
            f"test_warning_no_end_date_{start.strftime('%Y-%m-%d')}.yaml",
        ):
            # The block wraps a VCR-backed call plus its expected failure, so it
            # cannot reduce to a single statement.
            with pytest.warns(  # noqa: PT031
                UserWarning,
                match="Only 1 hour of data will be returned for real time markets if end is not specified and all nodes are requested",
            ):
                try:
                    self.iso.get_lmp(
                        start=start,
                        locations="ALL_AP_NODES",
                        market="REAL_TIME_15_MIN",
                    )
                except NoDataFoundException:
                    pass

    @staticmethod
    def _check_as_data(df: pd.DataFrame, market: str) -> None:
        columns = [
            "Time",
            "Interval Start",
            "Interval End",
            "Region",
            "Market",
            "Non-Spinning Reserves Procured (MW)",
            "Non-Spinning Reserves Self-Provided (MW)",
            "Non-Spinning Reserves Total (MW)",
            "Non-Spinning Reserves Total Cost",
            "Regulation Down Procured (MW)",
            "Regulation Down Self-Provided (MW)",
            "Regulation Down Total (MW)",
            "Regulation Down Total Cost",
            "Regulation Mileage Down Procured (MW)",
            "Regulation Mileage Down Self-Provided (MW)",
            "Regulation Mileage Down Total (MW)",
            "Regulation Mileage Down Total Cost",
            "Regulation Mileage Up Procured (MW)",
            "Regulation Mileage Up Self-Provided (MW)",
            "Regulation Mileage Up Total (MW)",
            "Regulation Mileage Up Total Cost",
            "Regulation Up Procured (MW)",
            "Regulation Up Self-Provided (MW)",
            "Regulation Up Total (MW)",
            "Regulation Up Total Cost",
            "Spinning Reserves Procured (MW)",
            "Spinning Reserves Self-Provided (MW)",
            "Spinning Reserves Total (MW)",
            "Spinning Reserves Total Cost",
        ]
        assert df.columns.tolist() == columns
        assert df["Market"].unique()[0] == market
        assert df.shape[0] > 0

    CURTAILED_GENERATOR_COLUMNS = [
        "Publish Time",
        "Outage MRID",
        "Resource Name",
        "Resource ID",
        "Outage Type",
        "Nature of Work",
        "Curtailment Start Time",
        "Curtailment End Time",
        "Curtailment MW",
        "Resource PMAX MW",
        "Net Qualifying Capacity MW",
    ]

    # The url format changes on 2025-01-13
    @pytest.mark.parametrize("date", ["2021-06-17", "2025-01-13"])
    def test_get_curtailed_non_operational_generator_report(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_curtailed_non_operational_generator_report_{date}.yaml",
        ):
            df = self.iso.get_curtailed_non_operational_generator_report(
                date=date,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == self.CURTAILED_GENERATOR_COLUMNS

    @pytest.mark.parametrize("date", [pd.Timestamp("today") - pd.Timedelta(days=2)])
    def test_get_curtailed_non_operational_generator_report_two_days_ago(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_curtailed_non_operational_generator_report_two_days_ago_{date}.yaml",
        ):
            df = self.iso.get_curtailed_non_operational_generator_report(
                date=date,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == self.CURTAILED_GENERATOR_COLUMNS

    @pytest.mark.parametrize("date", ["2021-11-07"])
    def test_get_curtailed_non_operational_generator_report_duplicates(self, date):
        with caiso_vcr.use_cassette(
            f"test_get_curtailed_non_operational_generator_report_duplicates_{date}.yaml",
        ):
            df = self.iso.get_curtailed_non_operational_generator_report(
                date=date,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == self.CURTAILED_GENERATOR_COLUMNS

    @pytest.mark.parametrize("date", ["2021-06-16"])
    def test_get_curtailed_non_operational_generator_report_before_2021_06_17(
        self,
        date,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_curtailed_non_operational_generator_report_before_{date}.yaml",
        ):
            # errors for a date before 2021-06-17
            with pytest.raises(ValueError):
                self.iso.get_curtailed_non_operational_generator_report(
                    date=date,
                )

    """get_tie_flows_real_time"""

    def _check_tie_flows_real_time(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Interface ID",
            "Tie Name",
            "From BAA",
            "To BAA",
            "Market",
            "MW",
        ]

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            minutes=5,
        )

        assert df["Market"].unique() == REAL_TIME_DISPATCH_MARKET_RUN_ID

        assert not df.duplicated(
            subset=["Interval Start", "Tie Name", "From BAA", "To BAA"],
        ).any()

    def test_get_tie_flows_real_time_historical_date_range(self):
        start_of_local_today = self.local_start_of_today()
        start = start_of_local_today - pd.DateOffset(days=100)
        end = start + pd.DateOffset(days=1)
        with caiso_vcr.use_cassette(
            f"test_get_tie_flows_real_time_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_tie_flows_real_time(start, end=end)
            self._check_tie_flows_real_time(df)

            assert df["Interval Start"].min() == start
            assert df["Interval End"].max() == end

    """other"""

    @pytest.mark.parametrize(
        "dataset, date",
        [("as_clearing_prices", pd.Timestamp.now() + pd.Timedelta(days=7))],
    )
    def test_oasis_no_data(self, dataset, date):
        with caiso_vcr.use_cassette(
            f"test_oasis_no_data_{dataset}_{date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_oasis_dataset(
                dataset=dataset,
                date=date,
            )

            assert df.empty

    # OASIS serves 31 days per request, so only the first range is split
    @pytest.mark.parametrize(
        ("aggregated", "end_date"),
        [(False, "2019-12-05"), (True, "2019-11-02")],
        ids=["pnode", "apnode"],
    )
    def test_get_pricing_nodes_historical_range(
        self: "TestCAISO",
        aggregated: bool,
        end_date: str,
    ) -> None:
        method = (
            self.iso.get_aggregated_pricing_nodes
            if aggregated
            else self.iso.get_pricing_nodes
        )
        start = pd.Timestamp("2019-11-01", tz=self.iso.default_timezone)
        end = pd.Timestamp(end_date, tz=self.iso.default_timezone)
        with caiso_vcr.use_cassette(f"{method.__name__}_2019-11-01_{end_date}.yaml"):
            df = method(date=start, end=end)

        node = "APNode" if aggregated else "PNode"
        text_columns = [f"{node} ID"]
        if aggregated:
            text_columns.extend(["APNode Type", "Description"])
        text_columns.append("CB Node Flag")
        date_columns = ["Effective Start Date", "Effective End Date"]
        assert df.columns.tolist() == [*text_columns, *date_columns]
        assert not df.empty
        assert df[f"{node} ID"].notna().all()
        assert not df.duplicated([f"{node} ID", "Effective Start Date"]).any()
        assert (df["Effective Start Date"] < end).all()
        assert (df["Effective End Date"] >= start).all()
        assert df["Effective Start Date"].min() < start
        for column in date_columns:
            assert str(df[column].dt.tz) == "UTC"
        for column in text_columns:
            assert isinstance(df[column].dtype, pd.StringDtype)

    def test_pricing_nodes_empty_selection(self: "TestCAISO") -> None:
        with (
            caiso_vcr.use_cassette("aggregated_pricing_nodes_empty_2000-01-01.yaml"),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_aggregated_pricing_nodes("2000-01-01")

    def test_pricing_nodes_oasis_rejects_oversized_window(self: "TestCAISO") -> None:
        dataset = OASIS_DATASET_CONFIG["pricing_nodes"]
        # Bypass automatic range splitting to exercise a real OASIS XML error.
        with (
            caiso_vcr.use_cassette("pricing_nodes_oversized_window.yaml"),
            pytest.raises(RuntimeError, match="OASIS error 1004"),
        ):
            self.iso._get_oasis(
                config={**dataset["query"], **dataset["params"]},
                start=self.local_start_of_day("2011-01-01"),
                end=self.local_start_of_day("2011-04-01"),
                raise_on_oasis_error=True,
            )

    def test_pricing_nodes_rate_limit_is_a_fetch_failure(
        self: "TestCAISO",
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        limited = requests.Response()
        limited.status_code = 429
        get = Mock(return_value=limited)
        monkeypatch.setattr(requests, "get", get)
        with pytest.raises(requests.HTTPError, match="429"):
            self.iso.get_pricing_nodes("2026-03-08")
        assert get.call_count == 3
        # March 8 is a 23-hour Pacific day.
        assert "startdatetime=20260308T08:00-0000" in get.call_args.args[0]
        assert "enddatetime=20260309T07:00-0000" in get.call_args.args[0]

    @pytest.mark.parametrize(
        ("code", "error"),
        [(1000, NoDataFoundException), (1015, RuntimeError)],
    )
    def test_pricing_nodes_oasis_xml_errors(
        self: "TestCAISO",
        monkeypatch: pytest.MonkeyPatch,
        code: int,
        error: type[Exception],
    ) -> None:
        archive = io.BytesIO()
        with ZipFile(archive, "w") as report:
            report.writestr(
                "result.xml",
                f"<m:ERR_CODE>{code}</m:ERR_CODE><m:ERR_DESC>message</m:ERR_DESC>",
            )
        get = Mock(
            return_value=Mock(status_code=200, content=archive.getvalue(), headers={}),
        )
        monkeypatch.setattr(requests, "get", get)
        with pytest.raises(error):
            self.iso.get_aggregated_pricing_nodes("2026-11-01")
        # November 1 is a 25-hour Pacific day.
        assert "startdatetime=20261101T07:00-0000" in get.call_args.args[0]
        assert "enddatetime=20261102T08:00-0000" in get.call_args.args[0]

    def test_get_pnodes(self):
        with caiso_vcr.use_cassette("test_get_pnodes.yaml"):
            df = self.iso.get_pnodes()
            assert df.shape[0] > 0

    """get_lmp_scheduling_point_tie_combination"""

    def _check_lmp_scheduling_point_tie(self, df: pd.DataFrame):
        assert df.shape[0] > 0
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "Market",
            "Node",
            "Tie",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
            "GHG",
        ]

        assert (df["Location"] == df["Node"] + " " + df["Tie"]).all()

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize(
        "start, end",
        [
            (HISTORICAL_DAY, HISTORICAL_DAY + pd.Timedelta(days=1)),
        ],
    )
    def test_get_lmp_scheduling_point_tie_day_ahead_hourly_min_date_range(
        self,
        start,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_scheduling_point_tie_day_ahead_hourly_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp_scheduling_point_tie_day_ahead_hourly(
                start,
                end=end,
            )
            self._check_lmp_scheduling_point_tie(df)
            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=60)
            ).all()

            assert df["Interval Start"].min() >= self.local_start_of_day(start)

    @pytest.mark.parametrize(
        "start, end",
        [
            (HISTORICAL_DAY, HISTORICAL_DAY + pd.Timedelta(hours=2)),
        ],
    )
    def test_get_lmp_scheduling_point_tie_real_time_5_min_date_range(
        self,
        start,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_scheduling_point_tie_real_time_5_min_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp_scheduling_point_tie_real_time_5_min(
                start,
                end=end,
            )
            self._check_lmp_scheduling_point_tie(df)
            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
            ).all()

            assert df["Interval Start"].min() >= self.local_start_of_day(start)

    @pytest.mark.parametrize(
        "start, end",
        [
            (HISTORICAL_DAY, HISTORICAL_DAY + pd.Timedelta(hours=1)),
        ],
    )
    def test_get_lmp_scheduling_point_tie_real_time_15_min_date_range(
        self,
        start,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_scheduling_point_tie_real_time_15_min_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp_scheduling_point_tie_real_time_15_min(
                start,
                end=end,
            )
            self._check_lmp_scheduling_point_tie(df)
            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=15)
            ).all()

            assert df["Interval Start"].min() >= self.local_start_of_day(start)

    def _check_lmp_hasp_15_min(self, df: pd.DataFrame):
        assert df.shape[0] > 0
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Location",
            "LMP",
            "Energy",
            "Congestion",
            "Loss",
            "GHG",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize(
        "start, end",
        [
            (HISTORICAL_DAY, HISTORICAL_DAY + pd.Timedelta(hours=1)),
        ],
    )
    def test_get_lmp_hasp_15_min_date_range(self, start, end):
        with caiso_vcr.use_cassette(
            f"test_get_lmp_hasp_15_min_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp_hasp_15_min(start, end=end)
            self._check_lmp_hasp_15_min(df)
            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=15)
            ).all()

            assert df["Interval Start"].min() >= self.local_start_of_day(start)
            assert df["Interval End"].max() == end.tz_localize(
                self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_tie_flows_real_time_15_min_date_range(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_tie_flows_real_time_15_min_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_tie_flows_real_time_15_min(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Interface ID",
                "Tie Name",
                "From BAA",
                "To BAA",
                "Market",
                "MW",
            ]
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_nomogram_branch_shadow_prices_day_ahead_hourly(self, date, end):
        with caiso_vcr.use_cassette(
            f"test_get_nomogram_branch_shadow_prices_day_ahead_hourly_{date}_{end}.yaml",
        ):
            df = self.iso.get_nomogram_branch_shadow_prices_day_ahead_hourly(
                date,
                end=end,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
            assert df["Groups"].apply(type).eq(list).all()
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_nomogram_branch_shadow_prices_hasp_hourly(self, date, end):
        with caiso_vcr.use_cassette(
            f"get_nomogram_branch_shadow_prices_hasp_hourly_{date}_{end}.yaml",
        ):
            df = self.iso.get_nomogram_branch_shadow_prices_hasp_hourly(date, end=end)
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
            assert df["Groups"].apply(type).eq(list).all()
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_nomogram_branch_shadow_price_forecast_15_min(self, date, end):
        with caiso_vcr.use_cassette(
            f"get_nomogram_branch_shadow_price_forecast_15_min_{date}_{end}.yaml",
        ):
            df = self.iso.get_nomogram_branch_shadow_price_forecast_15_min(
                date,
                end=end,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
            assert df["Groups"].apply(type).eq(list).all()
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_interval_nomogram_branch_shadow_prices_real_time_5_min(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"get_interval_nomogram_branch_shadow_prices_real_time_5_min_{date}_{end}.yaml",
        ):
            df = self.iso.get_interval_nomogram_branch_shadow_prices_real_time_5_min(
                date,
                end=end,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
            assert df["Groups"].apply(type).eq(list).all()
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_intertie_constraint_shadow_prices_real_time_5_min(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_intertie_constraint_shadow_prices_real_time_5_min_{date}_{end}.yaml",
        ):
            df = self.iso.get_intertie_constraint_shadow_prices_real_time_5_min(
                date,
                end=end,
            )
            assert df.shape[0] > 0
            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "TI ID",
                "TI Direction",
                "Market Run ID",
                "Constraint Cause",
                "Shadow Price",
                "Groups",
            ]
            assert df["Groups"].apply(type).eq(list).all()
            assert df["Interval Start"].min() >= pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            )

    """get_system_load_and_resource_schedules"""

    def _check_system_load_and_resource_schedules(
        self,
        df: pd.DataFrame,
        interval_minutes: int,
        schedule_columns: list[str],
    ):
        """Helper to check system load and resource schedules dataframe."""
        assert (
            list(df.columns)
            == [
                "Interval Start",
                "Interval End",
                "TAC Name",
            ]
            + schedule_columns
        )

        # Check that interval timestamps are valid
        assert pd.api.types.is_datetime64_any_dtype(df["Interval Start"])
        assert pd.api.types.is_datetime64_any_dtype(df["Interval End"])

        assert (
            (df["Interval End"] - df["Interval Start"])
            == pd.Timedelta(minutes=interval_minutes)
        ).all()

        # Check TAC Name is string
        assert pd.api.types.is_string_dtype(df["TAC Name"])

        # Check that schedule columns contain numeric data
        for col in schedule_columns:
            assert pd.api.types.is_numeric_dtype(df[col]), (
                f"Column {col} should be numeric"
            )

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_system_load_and_resource_schedules_day_ahead_date_range(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_system_load_and_resource_schedules_day_ahead_{date}_{end}.yaml",
        ):
            df = self.iso.get_system_load_and_resource_schedules_day_ahead(
                date,
                end=end,
            )
            self._check_system_load_and_resource_schedules(
                df,
                60,
                schedule_columns=["Export", "Generation", "Import", "Load"],
            )

            # Check date range
            assert df["Interval Start"].min() == pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval Start"].max() == pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            ) - pd.Timedelta(minutes=60)

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_system_load_and_resource_schedules_hasp_date_range(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_system_load_and_resource_schedules_hasp_{date}_{end}.yaml",
        ):
            df = self.iso.get_system_load_and_resource_schedules_hasp(
                date,
                end=end,
            )
            self._check_system_load_and_resource_schedules(
                df,
                60,
                schedule_columns=["Export", "Import"],
            )

            # Check date range
            assert df["Interval Start"].min() == pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval Start"].max() == pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            ) - pd.Timedelta(minutes=60)

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_system_load_and_resource_schedules_real_time_5_min_date_range(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_system_load_and_resource_schedules_real_time_5_min_{date}_{end}.yaml",
        ):
            df = self.iso.get_system_load_and_resource_schedules_real_time_5_min(
                date,
                end=end,
            )
            self._check_system_load_and_resource_schedules(
                df,
                5,
                schedule_columns=["Export", "Generation", "Import"],
            )

            # Check date range
            assert df["Interval Start"].min() == pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval Start"].max() == pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            ) - pd.Timedelta(minutes=5)

    @pytest.mark.parametrize(
        "date, end",
        [
            (HISTORICAL_START, HISTORICAL_END),
        ],
    )
    def test_get_system_load_and_resource_schedules_ruc_date_range(
        self,
        date,
        end,
    ):
        with caiso_vcr.use_cassette(
            f"test_get_system_load_and_resource_schedules_ruc_{date}_{end}.yaml",
        ):
            df = self.iso.get_system_load_and_resource_schedules_ruc(
                date,
                end=end,
            )
            self._check_system_load_and_resource_schedules(
                df,
                60,
                schedule_columns=["Generation", "Import"],
            )

            # Check date range
            assert df["Interval Start"].min() == pd.Timestamp(
                date,
                tz=self.iso.default_timezone,
            )
            assert df["Interval Start"].max() == pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            ) - pd.Timedelta(minutes=60)

    def test_get_lmp_hasp_15_min_no_data_exception_with_end_date(self):
        """Test that NoDataFoundException includes both start and end dates when both are provided."""
        future_start = "2050-01-01T00:00:00Z"
        future_end = "2050-01-01T00:00:05Z"

        with pytest.raises(NoDataFoundException) as exc_info:
            self.iso.get_lmp_hasp_15_min(future_start, future_end)

        assert "start date:" in str(exc_info.value)
        assert "end date:" in str(exc_info.value)
        assert future_start in str(exc_info.value)
        assert future_end in str(exc_info.value)

    def test_get_lmp_scheduling_point_tie_real_time_5_min_no_data_exception(self):
        """Test that NoDataFoundException includes start and end dates in the message."""
        old_start = "2000-01-01T00:00:00Z"
        old_end = "2000-01-01T00:00:05Z"

        with pytest.raises(NoDataFoundException) as exc_info:
            self.iso.get_lmp_scheduling_point_tie_real_time_5_min(old_start, old_end)

        assert "start date:" in str(exc_info.value)
        assert "end date:" in str(exc_info.value)
        assert old_start in str(exc_info.value)
        assert old_end in str(exc_info.value)
        assert "Real Time 5 Min" in str(exc_info.value)

    _DAILY_ENERGY_STORAGE_CASSETTE = "test_daily_energy_storage_report_2026_04_06.yaml"
    _DAILY_ENERGY_STORAGE_HISTORICAL_DATE = "2026-04-06"

    _DAILY_ENERGY_STORAGE_METHODS = (
        "get_storage_awards_fmm",
        "get_storage_awards_ifm",
        "get_storage_awards_rtd",
        "get_storage_energy_awards_ruc",
        "get_storage_energy_bids_fmm",
        "get_storage_energy_bids_ifm",
        "get_storage_soc_fmm",
        "get_storage_soc_hourly",
        "get_storage_soc_rtd",
    )

    @staticmethod
    def _assert_daily_energy_storage_frame(method_name: str, df: pd.DataFrame) -> None:
        if method_name == "get_storage_awards_fmm":
            assert df.shape == (960, 5)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "Product",
                "Type",
                "MW",
            }
        elif method_name == "get_storage_awards_ifm":
            assert df.shape == (240, 5)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "Product",
                "Type",
                "MW",
            }
        elif (
            method_name == "get_storage_awards_rtd"
            or method_name == "get_storage_energy_awards_ruc"
        ):
            assert df.shape == (576, 4)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "Type",
                "MW",
            }
        elif method_name == "get_storage_energy_bids_fmm":
            assert df.shape == (4608, 6)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "Bid Range",
                "Operation",
                "Type",
                "MW",
            }
        elif method_name == "get_storage_energy_bids_ifm":
            assert df.shape == (1152, 6)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "Bid Range",
                "Operation",
                "Type",
                "MW",
            }
        elif method_name == "get_storage_soc_fmm":
            assert df.shape == (288, 3)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "SOC",
            }
        elif method_name == "get_storage_soc_hourly":
            assert df.shape == (48, 4)
            assert list(df.columns) == [
                "Interval Start",
                "Interval End",
                "SOC",
                "Schedule",
            ]
        elif method_name == "get_storage_soc_rtd":
            assert df.shape == (288, 3)
            assert set(df.columns) == {
                "Interval Start",
                "Interval End",
                "SOC",
            }
        else:
            raise AssertionError(f"unknown method {method_name!r}")

    @pytest.mark.parametrize("method_name", _DAILY_ENERGY_STORAGE_METHODS)
    def test_daily_energy_storage_reports(self, method_name: str) -> None:
        with caiso_vcr.use_cassette(self._DAILY_ENERGY_STORAGE_CASSETTE):
            df = getattr(self.iso, method_name)(
                self._DAILY_ENERGY_STORAGE_HISTORICAL_DATE,
            )
        self._assert_daily_energy_storage_frame(method_name, df)

    def test_daily_energy_storage_latest_not_supported(self) -> None:
        with pytest.raises(NotSupported):
            self.iso.get_storage_awards_fmm("latest")

    def test_daily_energy_storage_fetch_uses_legacy_slug_fallback(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from gridstatus.caiso import daily_energy_storage

        requested_urls: list[str] = []

        class FakeResponse:
            def __init__(self, status_code: int, content: bytes) -> None:
                self.status_code = status_code
                self.content = content

        def fake_get(url: str, timeout: int) -> FakeResponse:
            requested_urls.append(url)
            if "daily-energy-storage-report-may-302024.html" in url:
                return FakeResponse(
                    200,
                    b"<html><script>var tot_charge_rtd = [1];</script></html>",
                )
            return FakeResponse(404, b"")

        monkeypatch.setattr(daily_energy_storage.requests, "get", fake_get)
        html = daily_energy_storage._fetch_daily_energy_storage_html(
            "2024-05-30",
            tz="US/Pacific",
            verbose=False,
        )
        assert "tot_charge_rtd" in html
        assert requested_urls[:3] == [
            "https://www.caiso.com/documents/daily-energy-storage-report-may-30-2024.html",
            "https://www.caiso.com/documents/daily-energy-storage-report-may-30-2024-corrected.html",
            "https://www.caiso.com/documents/daily-energy-storage-report-may-302024.html",
        ]

    def test_daily_energy_storage_fetch_uses_no_zero_day_slug_fallback(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from gridstatus.caiso import daily_energy_storage

        requested_urls: list[str] = []

        class FakeResponse:
            def __init__(self, status_code: int, content: bytes) -> None:
                self.status_code = status_code
                self.content = content

        def fake_get(url: str, timeout: int) -> FakeResponse:
            requested_urls.append(url)
            if "daily-energy-storage-report-may-8-2025.html" in url:
                return FakeResponse(
                    200,
                    b"<html><script>var tot_charge_rtd = [1];</script></html>",
                )
            return FakeResponse(404, b"")

        monkeypatch.setattr(daily_energy_storage.requests, "get", fake_get)
        html = daily_energy_storage._fetch_daily_energy_storage_html(
            "2025-05-08",
            tz="US/Pacific",
            verbose=False,
        )
        assert "tot_charge_rtd" in html
        assert requested_urls[:3] == [
            "https://www.caiso.com/documents/daily-energy-storage-report-may-08-2025.html",
            "https://www.caiso.com/documents/daily-energy-storage-report-may-08-2025-corrected.html",
            "https://www.caiso.com/documents/daily-energy-storage-report-may-8-2025.html",
        ]

    def test_daily_energy_storage_fetch_uses_legacy_slug_no_leading_zero_on_day(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from gridstatus.caiso import daily_energy_storage

        requested_urls: list[str] = []

        class FakeResponse:
            def __init__(self, status_code: int, content: bytes) -> None:
                self.status_code = status_code
                self.content = content

        def fake_get(url: str, timeout: int) -> FakeResponse:
            requested_urls.append(url)
            if "daily-energy-storage-report-may-82024.html" in url:
                return FakeResponse(
                    200,
                    b"<html><script>var tot_charge_rtd = [1];</script></html>",
                )
            return FakeResponse(404, b"")

        monkeypatch.setattr(daily_energy_storage.requests, "get", fake_get)
        html = daily_energy_storage._fetch_daily_energy_storage_html(
            "2024-05-08",
            tz="US/Pacific",
            verbose=False,
        )
        assert "tot_charge_rtd" in html
        assert (
            "https://www.caiso.com/documents/daily-energy-storage-report-may-82024.html"
            in requested_urls
        )

    @pytest.mark.parametrize(
        ("report_date", "compact_document_name"),
        [
            ("2024-01-31", "dailyenergystoragereportjan31-2024.html"),
            ("2022-08-31", "dailyenergystoragereportaug31-2022.html"),
            ("2022-08-01", "dailyenergystoragereportaug01-2022.html"),
        ],
    )
    def test_daily_energy_storage_fetch_uses_compact_dailyenergystoragereport_slug(
        self,
        report_date: str,
        compact_document_name: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from gridstatus.caiso import daily_energy_storage

        requested_urls: list[str] = []

        class FakeResponse:
            def __init__(self, status_code: int, content: bytes) -> None:
                self.status_code = status_code
                self.content = content

        def fake_get(url: str, timeout: int) -> FakeResponse:
            requested_urls.append(url)
            if compact_document_name in url:
                return FakeResponse(
                    200,
                    b"<html><script>var tot_charge_rtd = [1];</script></html>",
                )
            return FakeResponse(404, b"")

        monkeypatch.setattr(daily_energy_storage.requests, "get", fake_get)
        html = daily_energy_storage._fetch_daily_energy_storage_html(
            report_date,
            tz="US/Pacific",
            verbose=False,
        )
        assert "tot_charge_rtd" in html
        assert (
            f"https://www.caiso.com/documents/{compact_document_name}" in requested_urls
        )

    def test_daily_energy_storage_parse_and_downsample_coerce_na_strings(self) -> None:
        from gridstatus.caiso import daily_energy_storage

        html = (
            '<html><script>var tot_energy_rtpd = [1, 2, "NA", 4, 5, 6];</script></html>'
        )
        parsed = daily_energy_storage._parse_js_array(html, "tot_energy_rtpd")
        assert len(parsed) == 6
        assert parsed[0] == 1.0
        assert parsed[1] == 2.0
        assert pd.isna(parsed[2])
        assert parsed[3] == 4.0
        down = daily_energy_storage._downsample_5min_to_15min(parsed)
        assert len(down) == 2
        assert down[0] == (1.0 + 2.0) / 2.0
        assert down[1] == (4.0 + 5.0 + 6.0) / 3.0

    def test_build_storage_soc_hourly_collapses_forward_filled_five_minute_arrays(
        self,
    ) -> None:
        from gridstatus.caiso import daily_energy_storage

        ifm: list[float] = []
        ruc: list[float] = []
        for h in range(24):
            ifm.extend([float(h * 100)] * 12)
            ruc.extend([float(h * 100 + 1)] * 12)
        html = (
            "<html><script>var tot_charge_ifm = "
            + str(ifm)
            + "; var tot_charge_ruc = "
            + str(ruc)
            + ";</script></html>"
        )
        report_start = pd.Timestamp("2026-04-06", tz="US/Pacific")
        df = daily_energy_storage.build_storage_soc_hourly(html, report_start)
        assert df.shape == (48, 4)
        ifm_df = df.loc[df["Schedule"] == "IFM"].sort_values("Interval Start")
        assert len(ifm_df) == 24
        deltas = ifm_df["Interval Start"].diff().dropna()
        assert (deltas == pd.Timedelta(hours=1)).all()


NOMOGRAM_GROUP_COLS = [
    "Interval Start",
    "Interval End",
    "Location",
    "Nomogram ID XML",
    "Market Run ID",
    "Constraint Cause",
    "Price",
]

INTERTIE_GROUP_COLS = [
    "Interval Start",
    "Interval End",
    "TI ID",
    "TI Direction",
    "Market Run ID",
    "Constraint Cause",
    "Shadow Price",
]


def _make_nomogram_rows(location, price, groups, ts="2025-01-01 08:00"):
    """Create rows mimicking CAISO nomogram shadow price data before collapse."""
    rows = []
    for g in groups:
        rows.append(
            {
                "Interval Start": pd.Timestamp(ts, tz="US/Pacific"),
                "Interval End": pd.Timestamp(ts, tz="US/Pacific")
                + pd.Timedelta(hours=1),
                "Location": location,
                "Nomogram ID XML": "NOM_1234",
                "Market Run ID": "DAM",
                "Constraint Cause": "Thermal",
                "Price": price,
                "Group": g,
            },
        )
    return rows


def _make_intertie_rows(ti_id, direction, shadow_price, groups, ts="2025-01-01 08:00"):
    """Create rows mimicking CAISO intertie constraint shadow price data."""
    rows = []
    for g in groups:
        rows.append(
            {
                "Interval Start": pd.Timestamp(ts, tz="US/Pacific"),
                "Interval End": pd.Timestamp(ts, tz="US/Pacific")
                + pd.Timedelta(minutes=5),
                "TI ID": ti_id,
                "TI Direction": direction,
                "Market Run ID": "RTD",
                "Constraint Cause": "Thermal",
                "Shadow Price": shadow_price,
                "Group": g,
            },
        )
    return rows


class TestCollapseGroupToArray:
    """Unit tests for _collapse_group_to_array helper."""

    def test_nomogram_multiple_groups_collapsed_and_sorted(self):
        """Multiple Group rows for a single constraint collapse into a sorted list."""
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            133.52,
            [3, 1, 5],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 1
        assert result["Groups"].iloc[0] == [1, 3, 5]
        assert "Group" not in result.columns

    def test_intertie_multiple_groups_collapsed(self):
        """Intertie constraint data collapses groups correctly."""
        rows = _make_intertie_rows("EPE_NET_ITC", "E", -51.39, [2, 1])
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, INTERTIE_GROUP_COLS)

        assert len(result) == 1
        assert result["Groups"].iloc[0] == [1, 2]
        assert result["TI ID"].iloc[0] == "EPE_NET_ITC"
        assert result["TI Direction"].iloc[0] == "E"

    def test_single_group_returns_single_element_list(self):
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            100.0,
            [1],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 1
        assert result["Groups"].iloc[0] == [1]

    def test_nan_groups_dropped(self):
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            588.84,
            [1, np.nan, 3],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 1
        assert result["Groups"].iloc[0] == [1, 3]

    def test_all_nan_groups_returns_empty_list(self):
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            100.0,
            [np.nan, np.nan],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 1
        assert result["Groups"].iloc[0] == []

    def test_float_groups_converted_to_int(self):
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            100.0,
            [1.0, 2.0],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        groups = result["Groups"].iloc[0]
        assert groups == [1, 2]
        assert all(isinstance(v, int) for v in groups)

    def test_distinct_constraints_stay_separate(self):
        """Different locations produce separate rows after collapse."""
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            133.52,
            [2, 3, 5],
        ) + _make_nomogram_rows(
            "30900_DELANEY_500_24156_N.GILA_500_BR_1_1",
            45.0,
            [1],
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 2
        row_a = result[
            result["Location"] == "24723_CONTROL_115_24865_TAP188_115_BR_2_1"
        ].iloc[0]
        row_b = result[
            result["Location"] == "30900_DELANEY_500_24156_N.GILA_500_BR_1_1"
        ].iloc[0]
        assert row_a["Groups"] == [2, 3, 5]
        assert row_b["Groups"] == [1]

    def test_same_location_different_intervals_stay_separate(self):
        """Same constraint at different intervals keeps separate rows."""
        rows = _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            133.52,
            [1, 2],
            ts="2025-01-01 08:00",
        ) + _make_nomogram_rows(
            "24723_CONTROL_115_24865_TAP188_115_BR_2_1",
            133.52,
            [3, 4],
            ts="2025-01-01 09:00",
        )
        df = pd.DataFrame(rows)
        result = _collapse_group_to_array(df, NOMOGRAM_GROUP_COLS)

        assert len(result) == 2
        row_08 = result[
            result["Interval Start"]
            == pd.Timestamp("2025-01-01 08:00", tz="US/Pacific")
        ].iloc[0]
        row_09 = result[
            result["Interval Start"]
            == pd.Timestamp("2025-01-01 09:00", tz="US/Pacific")
        ].iloc[0]
        assert row_08["Groups"] == [1, 2]
        assert row_09["Groups"] == [3, 4]


class TestDailyFilesAfterMidnight:
    """CAISO's current files hold the previous day until the first interval of the new
    day is published, and the demand file ends with the next midnight."""

    iso = CAISO()
    day = pd.Timestamp("2026-12-22", tz=CAISO.default_timezone)

    def _serve_files(
        self,
        monkeypatch: pytest.MonkeyPatch,
        minutes_after_midnight: int,
    ) -> None:
        times = [f"{minute // 60:02}:{minute % 60:02}" for minute in range(0, 1440, 5)]
        published = minutes_after_midnight // 5

        def fuel_mix(day: int, rows: int) -> pd.DataFrame:
            return pd.DataFrame({"Time": times[:rows], "Solar": day, "Wind": day})

        def demand(day: int, rows: int) -> pd.DataFrame:
            values = [day] * rows + [None] * (len(times) - rows)
            last_value = day if rows == len(times) else None
            return pd.DataFrame(
                {
                    "Time": [*times, "00:00"],
                    "Day ahead forecast": day,
                    "Current demand": [*values, last_value],
                },
            )

        def get(url: str, **kwargs: Any) -> Mock:
            build = demand if "/demand.csv" in url else fuel_mix
            if "/current/" in url and published > 0:
                table = build(22, published)
            else:
                table = build(21, len(times))
            return Mock(text=table.to_csv(index=False))

        monkeypatch.setattr(requests, "get", get)

    @pytest.mark.parametrize("method", ["get_fuel_mix", "get_load"])
    def test_today_labels_the_previous_days_file_with_its_own_day(
        self,
        method: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self._serve_files(monkeypatch, minutes_after_midnight=2)
        with time_machine.travel(self.day + pd.Timedelta(minutes=2), tick=False):
            df = getattr(self.iso, method)("today")

        assert df["Interval Start"].min() == self.day - pd.DateOffset(days=1)
        assert df["Interval End"].max() == self.day

    @pytest.mark.parametrize("method", ["get_fuel_mix", "get_load"])
    @pytest.mark.parametrize("minutes_after_midnight", [5, 30, 65])
    def test_today_keeps_the_newest_interval(
        self,
        method: str,
        minutes_after_midnight: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        now = self.day + pd.Timedelta(minutes=minutes_after_midnight)
        self._serve_files(monkeypatch, minutes_after_midnight)
        with time_machine.travel(now, tick=False):
            df = getattr(self.iso, method)("today")

        assert df["Interval Start"].min() == self.day
        assert df["Interval End"].max() == now

    def test_seven_day_outlook_has_no_data_until_todays_file(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        columns = [
            "Demand",
            "Net Demand",
            "Day-ahead demand forecast",
            "Day-ahead net demand forecast",
            "Resource adequacy capacity forecast",
            "Net resource adequacy capacity forecast",
            "Reserve requirement",
            "Reserve requirement forecast",
            "Resource adequacy credits",
        ]
        table = pd.DataFrame(
            {"Time": ["12/21/2026 00:00", "12/21/2026 00:05"]}
            | dict.fromkeys(columns, 1),
        )
        get = Mock(return_value=Mock(text=table.to_csv(index=False)))
        monkeypatch.setattr(requests, "get", get)

        with time_machine.travel(self.day + pd.Timedelta(minutes=2), tick=False):
            with pytest.raises(NoDataFoundException):
                self.iso.get_seven_day_resource_adequacy_outlook("today")


def _pacific(*times: str) -> list[pd.Timestamp]:
    return [pd.Timestamp(time).tz_convert(CAISO.default_timezone) for time in times]


class TestOasisParsing:
    """Parsing of OASIS responses, served from constructed frames."""

    @pytest.fixture
    def iso(self) -> CAISO:
        return CAISO()

    def _serve(
        self,
        monkeypatch: pytest.MonkeyPatch,
        iso: CAISO,
        df: pd.DataFrame,
    ) -> Mock:
        get_oasis_dataset = Mock(side_effect=lambda **kwargs: df.copy())
        monkeypatch.setattr(iso, "get_oasis_dataset", get_oasis_dataset)
        return get_oasis_dataset

    @pytest.mark.parametrize(
        "method",
        [
            "get_load_forecast_5_min",
            "get_load_forecast_15_min",
            "get_load_forecast_day_ahead",
            "get_load_forecast_two_day_ahead",
            "get_load_forecast_seven_day_ahead",
            "get_load_hourly",
            "get_renewables_hourly",
            "get_renewables_forecast_dam",
            "get_renewables_forecast_hasp",
            "get_renewables_forecast_rtd",
            "get_renewables_forecast_rtpd",
            "get_gas_prices",
            "get_ghg_allowance",
            "get_ir_rc_prices",
            "get_ir_rc_requirements_awards_dam",
            "get_ir_rc_requirements_awards_2da",
            "get_ir_rc_requirements_awards_3da",
            "get_aggregated_generation_outages",
            "get_as_prices",
            "get_as_procurement",
            "get_as_prices_real_time_15_min",
            "get_tie_flows_real_time",
            "get_tie_flows_real_time_15_min",
            "get_nomogram_branch_shadow_prices_day_ahead_hourly",
            "get_nomogram_branch_shadow_prices_hasp_hourly",
            "get_nomogram_branch_shadow_price_forecast_15_min",
            "get_interval_nomogram_branch_shadow_prices_real_time_5_min",
            "get_intertie_constraint_shadow_prices_real_time_5_min",
            "get_system_load_and_resource_schedules_day_ahead",
            "get_system_load_and_resource_schedules_hasp",
            "get_system_load_and_resource_schedules_real_time_5_min",
            "get_system_load_and_resource_schedules_ruc",
        ],
    )
    def test_no_data_raises_no_data_found(
        self,
        iso: CAISO,
        method: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(iso, "_get_oasis", lambda *args, **kwargs: None)
        with pytest.raises(NoDataFoundException):
            getattr(iso, method)("2026-06-01")

    def test_edam_wind_solar_forecast_no_data_raises_no_data_found(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        archive = io.BytesIO()
        with ZipFile(archive, "w") as zip_file:
            zip_file.writestr(
                "forecast.xml",
                "<m:OASISReport xmlns:m='http://www.caiso.com/soa/OASISReport_v1.xsd'>"
                "<m:ERROR><m:ERR_CODE>1000</m:ERR_CODE>"
                "<m:ERR_DESC>No data returned for the specified selection</m:ERR_DESC>"
                "</m:ERROR></m:OASISReport>",
            )
        response = Mock(status_code=200, content=archive.getvalue(), headers={})
        monkeypatch.setattr(requests, "get", Mock(return_value=response))

        with pytest.raises(NoDataFoundException):
            iso.get_edam_wind_solar_forecast("2026-06-01")

    @pytest.mark.parametrize(
        "method, date, expected",
        [
            ("get_load_forecast_day_ahead", "2026-03-09", "2026-03-08 09:10"),
            ("get_load_forecast_two_day_ahead", "2026-03-10", "2026-03-08 09:10"),
            ("get_load_forecast_seven_day_ahead", "2026-03-15", "2026-03-08 09:10"),
            ("get_load_forecast_day_ahead", "2026-11-02", "2026-11-01 09:10"),
        ],
    )
    def test_load_forecast_publish_time_around_dst_change(
        self,
        iso: CAISO,
        method: str,
        date: str,
        expected: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        start = pd.Timestamp(date, tz=iso.default_timezone)
        self._serve(
            monkeypatch,
            iso,
            pd.DataFrame(
                {
                    "Interval Start": [start],
                    "Interval End": [start + pd.Timedelta(hours=1)],
                    "TAC_AREA_NAME": ["CA ISO-TAC"],
                    "MW": [20000.0],
                },
            ),
        )
        df = getattr(iso, method)(date)
        assert df["Publish Time"].tolist() == [
            pd.Timestamp(expected, tz=iso.default_timezone),
        ]

    @pytest.mark.parametrize(
        "date, oasis_end",
        [
            ("2026-03-08", "2026-03-09 06:00Z"),
            ("2026-11-01", "2026-11-02 09:00Z"),
            ("2026-11-02", "2026-11-03 08:00Z"),
        ],
    )
    def test_ghg_allowance_day_ends_at_midnight_on_dst_change(
        self,
        iso: CAISO,
        date: str,
        oasis_end: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The ends are the ones OASIS reports
        start = pd.Timestamp(date, tz=iso.default_timezone)
        self._serve(
            monkeypatch,
            iso,
            pd.DataFrame(
                {
                    "Time": [start],
                    "Interval Start": [start],
                    "Interval End": _pacific(oasis_end),
                    "GHG_PRC_IDX": [32.71],
                },
            ),
        )
        df = iso.get_ghg_allowance(date)
        assert df["Interval End"].tolist() == [start + pd.DateOffset(days=1)]

    def _renewables(self, start: pd.Timestamp, hubs: list[str]) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "Interval Start": start,
                "Interval End": start + pd.Timedelta(hours=1),
                "TRADING_HUB": hubs,
                "RENEWABLE_TYPE": "Solar",
                "MW": 100.0,
            },
        )

    @pytest.mark.parametrize("date", ["2026-03-08", "2026-11-01"])
    def test_renewables_forecast_dam_publish_time_on_dst_change(
        self,
        iso: CAISO,
        date: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        start = pd.Timestamp(f"{date} 12:00", tz=iso.default_timezone)
        self._serve(monkeypatch, iso, self._renewables(start, ["NP15"]))
        with time_machine.travel(start + pd.DateOffset(days=5), tick=False):
            df = iso.get_renewables_forecast_dam(date)

        publish_day = pd.Timestamp(date) - pd.Timedelta(days=1)
        assert (
            df["Publish Time"]
            == (publish_day + pd.Timedelta(hours=7)).tz_localize(iso.default_timezone)
        ).all()

    def test_renewables_caiso_total_leaves_out_other_balancing_areas(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        start = pd.Timestamp("2026-11-01 12:00", tz=iso.default_timezone)
        self._serve(
            monkeypatch,
            iso,
            self._renewables(start, ["NP15", "SP15", "ZP26", "AVA_"]),
        )
        df = iso.get_renewables_hourly("2026-11-01").set_index("Location")
        assert df.loc["CAISO", "Solar"] == 300
        assert df.loc["AVA_", "Solar"] == 100

    @pytest.mark.parametrize(
        "dataset",
        ["schedule_by_tie", "tie_schedule_day_ahead_hourly"],
    )
    @pytest.mark.parametrize(
        "date, end, days",
        [
            ("2026-10-31", "2026-11-04", 4),
            ("2026-03-07", "2026-03-10", 3),
            ("2026-12-25 06:00", "2026-12-26 09:00", 2),
        ],
    )
    def test_group_dataset_returns_each_operating_day_once(
        self,
        iso: CAISO,
        dataset: str,
        date: str,
        end: str,
        days: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # OASIS answers a group request with the operating day that holds its start
        def serve(url: str, **kwargs: Any) -> requests.Response:
            start = pd.Timestamp(url.split("startdatetime=")[1].split("&")[0])
            day = start.tz_convert(iso.default_timezone).normalize()
            starts = pd.date_range(
                day,
                day + pd.DateOffset(days=1),
                freq="h",
                inclusive="left",
            ).tz_convert("UTC")
            rows = pd.DataFrame(
                {
                    "INTERVALSTARTTIME_GMT": starts,
                    "INTERVALENDTIME_GMT": starts + pd.Timedelta(hours=1),
                },
            )
            contents = io.BytesIO()
            with ZipFile(contents, "w") as archive:
                archive.writestr("rows.csv", rows.to_csv(index=False))
            response = requests.Response()
            response.status_code = 200
            response.headers["Content-Disposition"] = "inline; filename=rows.zip;"
            response._content = contents.getvalue()
            return response

        monkeypatch.setattr(caiso.requests, "get", serve)
        df = iso.get_oasis_dataset(dataset, date, end=end, raw_data=False, sleep=0)
        first = pd.Timestamp(date, tz=iso.default_timezone).normalize()
        assert df["Interval Start"].tolist() == list(
            pd.date_range(
                first,
                first + pd.DateOffset(days=days),
                freq="h",
                inclusive="left",
            ),
        )

    def test_public_bids_interval_end(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        contents = io.BytesIO()
        with ZipFile(contents, "w") as archive:
            archive.writestr(
                "20260810_20260810_PUB_BID_DAM_v3.csv",
                "STARTTIME_GMT,STOPTIME_GMT,MARKETPRODUCTTYPE\n"
                "2026-08-10T07:00:00-00:00,2026-08-11T07:00:00-00:00,IRD\n",
            )
        response = requests.Response()
        response.status_code = 200
        response.headers["Content-Disposition"] = "inline; filename=bids.zip;"
        response._content = contents.getvalue()
        monkeypatch.setattr(caiso.requests, "get", lambda url, **kwargs: response)
        df = iso.get_oasis_dataset("public_bids", "2026-08-10", raw_data=False, sleep=0)
        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-08-10", tz=iso.default_timezone),
        ]
        assert df["Interval End"].tolist() == [
            pd.Timestamp("2026-08-11", tz=iso.default_timezone),
        ]

    @pytest.mark.parametrize("hours_late", [0, 1])
    @pytest.mark.parametrize(
        "date, end, expected_hours",
        [
            ("2025-11-24", None, 24),
            ("2026-11-01", None, 25),
            ("2025-11-24", "2026-01-26", 63 * 24),
            ("2025-11-24 06:00", "2025-11-24 09:00", 3),
        ],
    )
    def test_renewables_hourly_covers_the_requested_window(
        self,
        iso: CAISO,
        date: str,
        end: str | None,
        expected_hours: int,
        hours_late: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # For some days OASIS reads the window an hour late, within the days asked for
        def serve(
            dataset: str,
            date: str | pd.Timestamp,
            end: str | pd.Timestamp | None,
            **kwargs: Any,
        ) -> pd.DataFrame:
            date = utils._handle_date(date, iso.default_timezone)
            end = utils._handle_date(end, iso.default_timezone)
            end = end or date + pd.DateOffset(days=1)
            late = pd.Timedelta(hours=hours_late)
            last_midnight = (end - pd.Timedelta(hours=1)).normalize()
            starts = pd.date_range(date + late, end + late, freq="h", inclusive="left")
            starts = starts[starts < last_midnight + pd.DateOffset(days=1)]
            return pd.concat([self._renewables(start, ["NP15"]) for start in starts])

        monkeypatch.setattr(iso, "get_oasis_dataset", serve)
        df = iso.get_renewables_hourly(date, end=end)
        starts = df.loc[df["Location"] == "NP15", "Interval Start"]
        assert starts.tolist() == list(
            pd.date_range(
                pd.Timestamp(date, tz=iso.default_timezone),
                periods=expected_hours,
                freq="h",
            ),
        )

    @pytest.mark.parametrize(
        "start, end, midnights",
        [
            ("2026-10-31", "2026-11-03", ["2026-11-01", "2026-11-02"]),
            ("2026-03-07", "2026-03-10", ["2026-03-08", "2026-03-09"]),
        ],
    )
    def test_all_node_day_ahead_lmp_splits_at_local_midnight(
        self,
        iso: CAISO,
        start: str,
        end: str,
        midnights: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        interval_start = pd.Timestamp(start, tz=iso.default_timezone)
        prices = pd.DataFrame(
            {
                "Time": interval_start,
                "Interval Start": interval_start,
                "Interval End": interval_start + pd.Timedelta(hours=1),
                "NODE": "NODE_1",
                "LMP_TYPE": ["LMP", "MCE", "MCC", "MCL", "MGHG"],
                "MW": 1.0,
            },
        )
        get_oasis_dataset = self._serve(monkeypatch, iso, prices)
        iso.get_lmp_day_ahead_hourly(start, end=end)

        edges = [
            pd.Timestamp(day, tz=iso.default_timezone)
            for day in [start, *midnights, end]
        ]
        windows = [
            (call.kwargs["start"], call.kwargs["end"])
            for call in get_oasis_dataset.call_args_list
        ]
        assert windows == list(pairwise(edges))

    def test_all_node_day_ahead_lmp_without_a_ghg_component(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # OASIS leaves the GHG component out of the all-node file for some older days
        interval_start = pd.Timestamp("2025-01-15 06:00", tz=iso.default_timezone)
        prices = pd.DataFrame(
            {
                "Time": interval_start,
                "Interval Start": interval_start,
                "Interval End": interval_start + pd.Timedelta(hours=1),
                "NODE": "NODE_1",
                "LMP_TYPE": ["LMP", "MCE", "MCC", "MCL"],
                "MW": [45.0, 46.0, 0.5, -1.5],
            },
        )
        self._serve(monkeypatch, iso, prices)
        df = iso.get_lmp_day_ahead_hourly(
            interval_start,
            end=interval_start + pd.Timedelta(hours=1),
        )
        assert df.columns.tolist() == TestCAISO.lmp_cols
        assert df["LMP"].tolist() == [45.0]
        assert df["GHG"].isna().tolist() == [True]

    def test_tie_flows_real_time_stops_at_the_requested_end(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        interval_start = pd.Timestamp("2026-06-01 06:00", tz=iso.default_timezone)
        flows = pd.DataFrame(
            {
                "Interval Start": [interval_start],
                "Interval End": [interval_start + pd.Timedelta(minutes=5)],
                "TIE_NAME": ["MALIN500"],
                "FROM_BAA": ["BPAT"],
                "TO_BAA": ["CISO"],
                "MARKET_TYPE": ["RTD"],
                "DIRECTION": ["I"],
                "VALUE": [100.0],
            },
        )
        unused_columns = [
            "Time",
            "DATA_ITEM",
            "OPR_DT",
            "OPR_HR",
            "OPR_INTERVAL",
            "OASIS_REC_STAT",
            "UPD_DATE",
            "UPD_BY",
            "GROUP",
            "BAA_GRP_ID",
        ]
        flows[unused_columns] = 1
        get_oasis_dataset = self._serve(monkeypatch, iso, flows)
        iso.get_tie_flows_real_time("2026-06-01 06:00", end="2026-06-02 06:00")

        windows = [
            (call.kwargs["date"], call.kwargs["end"])
            for call in get_oasis_dataset.call_args_list
        ]
        midnight = pd.Timestamp("2026-06-02", tz=iso.default_timezone)
        assert windows == [
            (interval_start, midnight),
            (midnight, midnight + pd.Timedelta(hours=6)),
        ]

    @pytest.mark.parametrize(
        "method",
        [
            "get_lmp_hasp_15_min",
            "get_lmp_scheduling_point_tie_real_time_5_min",
            "get_lmp_scheduling_point_tie_real_time_15_min",
        ],
    )
    def test_single_day_of_hourly_limited_report_requests_every_hour(
        self,
        iso: CAISO,
        method: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        get_oasis = Mock(return_value=None)
        monkeypatch.setattr(iso, "_get_oasis", get_oasis)
        with pytest.raises(NoDataFoundException):
            getattr(iso, method)("2026-11-01")
        assert get_oasis.call_count == 25


class TestReportParsing:
    """Parsing of the reports outside OASIS, served from constructed files."""

    @pytest.fixture
    def iso(self) -> CAISO:
        return CAISO()

    @pytest.mark.parametrize(
        "method",
        [
            "get_curtailment",
            "get_caiso_renewables_report",
            "get_curtailment_legacy",
            "get_curtailed_non_operational_generator_report",
        ],
    )
    def test_missing_report_raises_no_data_found(
        self,
        iso: CAISO,
        method: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        response = Mock(status_code=404, content=b"<html>Page not found</html>")
        monkeypatch.setattr(requests, "get", Mock(return_value=response))
        with pytest.raises(NoDataFoundException):
            getattr(iso, method)(pd.Timestamp("2025-05-01", tz=iso.default_timezone))

    @pytest.mark.parametrize(
        "method",
        [
            "get_load",
            "get_fuel_mix",
            "get_storage",
            "get_seven_day_resource_adequacy_outlook",
        ],
    )
    def test_missing_outlook_file_raises_no_data_found(
        self,
        iso: CAISO,
        method: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        response = requests.Response()
        response.status_code = 404
        monkeypatch.setattr(requests, "get", Mock(return_value=response))
        with pytest.raises(NoDataFoundException):
            getattr(iso, method)("2015-01-05")

    def test_load_file_with_values_in_the_hour_that_does_not_exist(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Rows of the file for 2020-03-08
        text = (
            "Time,Day ahead forecast,Hour ahead forecast,Current demand\n"
            "01:55,19834,19573,19622\n"
            "02:00,,0,\n"
            "02:55,,0,\n"
            "03:00,19834,19573,19568\n"
        )
        response = Mock(status_code=200, text=text)
        monkeypatch.setattr(requests, "get", Mock(return_value=response))
        df = iso.get_load("2020-03-08")
        assert df["Interval Start"].tolist() == _pacific(
            "2020-03-08 01:55-08:00",
            "2020-03-08 03:00-07:00",
        )
        assert df["Load"].tolist() == [19622, 19568]

    def _serve_renewables_report(
        self,
        monkeypatch: pytest.MonkeyPatch,
        date: pd.Timestamp,
    ) -> None:
        arrays = []
        for (
            _,
            timestamps,
            _,
            _,
            column_mapping,
        ) in caiso.get_dataframe_config_for_renewables_report(date, str(date.tz)):
            for variable_name in column_mapping.values():
                values = ", ".join(
                    # The report holds the year-to-date values as strings
                    f'"{value}.5"' if "monthly_ytd" in variable_name else f"{value}.5"
                    for value in range(len(timestamps))
                )
                arrays.append(f"{variable_name} = [{values}],")
        response = Mock(status_code=200, content="\n".join(arrays).encode())
        monkeypatch.setattr(requests, "get", Mock(return_value=response))

    @pytest.mark.parametrize("date", ["2026-12-01", "2026-12-20"])
    def test_renewables_report_rolling_months_end_at_the_report_month(
        self,
        iso: CAISO,
        date: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        day = pd.Timestamp(date, tz=iso.default_timezone)
        self._serve_renewables_report(monkeypatch, day)
        df = iso.get_caiso_renewables_report(day)["curtailment_percentage_monthly"]
        assert df["Interval Start"].tolist() == list(
            pd.date_range("2025-12-01", "2026-12-01", freq="MS", tz=day.tz),
        )

    def test_renewables_report_takes_a_date_string(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        day = pd.Timestamp("2026-12-20", tz=iso.default_timezone)
        self._serve_renewables_report(monkeypatch, day)
        reports = iso.get_caiso_renewables_report("2026-12-20")
        for name, df in iso.get_caiso_renewables_report(day).items():
            pd.testing.assert_frame_equal(reports[name], df)

    def test_renewables_report_year_to_date_values_are_numbers(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        day = pd.Timestamp("2026-12-20", tz=iso.default_timezone)
        self._serve_renewables_report(monkeypatch, day)
        for name, df in iso.get_caiso_renewables_report(day).items():
            values = df.drop(columns=["Interval Start", "Interval End"])
            assert (values.dtypes == "float64").all(), name

    @pytest.mark.parametrize("date", ["2026-03-08", "2026-11-01"])
    def test_renewables_report_days_end_at_midnight_on_dst_change(
        self,
        iso: CAISO,
        date: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        day = pd.Timestamp(date, tz=iso.default_timezone)
        self._serve_renewables_report(monkeypatch, day)
        reports = iso.get_caiso_renewables_report(day)
        daily = [df for name, df in reports.items() if name.endswith("_daily")]
        assert daily
        for df in daily:
            assert df["Interval End"].iloc[-1] == day + pd.DateOffset(days=1)

    @pytest.mark.parametrize(
        "date, expected_start",
        [
            ("2025-03-09", "2025-03-09 08:00-07:00"),
            ("2024-11-03", "2024-11-03 08:00-08:00"),
            ("2025-03-10", "2025-03-10 08:00-07:00"),
        ],
    )
    def test_curtailment_legacy_hours_and_numbers(
        self,
        iso: CAISO,
        date: str,
        expected_start: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        table = [
            [
                "DATE",
                "HOUR",
                "CURT TYPE",
                "REASON",
                "FUEL TYPE",
                "CURTAILED MWH",
                "CURTAILED MW",
            ],
            [date, "9", "Economic", "Local", "SOLR", "12.5", ""],
        ]
        document = Mock()
        document.__enter__ = lambda _: document
        document.__exit__ = lambda *_: None
        document.pages = [Mock(extract_tables=lambda: [table])]
        monkeypatch.setattr(caiso.pdfplumber, "open", lambda _: document)
        response = Mock(status_code=200, content=b"")
        monkeypatch.setattr(requests, "get", Mock(return_value=response))

        df = iso.get_curtailment_legacy(date)
        assert df["Interval Start"].tolist() == [pd.Timestamp(expected_start)]
        assert (df["Interval End"] - df["Interval Start"]).tolist() == [
            pd.Timedelta(hours=1),
        ]
        assert df["Curtailment (MWh)"].tolist() == [12.5]
        assert df["Curtailment (MW)"].dtype == "float64"

    def test_storage_file_with_only_the_total(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Files from before the stand-alone and hybrid columns
        text = "Time,Batteries\n00:00,-20\n00:05,15\n"
        monkeypatch.setattr(requests, "get", Mock(return_value=Mock(text=text)))
        df = iso.get_storage("2020-08-15")
        assert df["Supply"].tolist() == [-20, 15]
        assert df[["Stand-alone Batteries", "Hybrid Batteries"]].isna().all(axis=None)

    @pytest.mark.parametrize("market", ["fmm", "ifm"])
    def test_storage_energy_bids_above_zero_are_discharge(self, market: str) -> None:
        # The report titles its positive bids "Discharge" and its negative bids "Charge"
        name, periods = ("rtpd", 96) if market == "fmm" else ("ifm", 24)
        arrays = []
        for sign, value in [("pos", 10), ("neg", -10)]:
            values = ", ".join([str(value)] * periods)
            for hybrid in ["", "hybrid_"]:
                for segment in ["ss", *range(1, 12)]:
                    arrays.append(f"bid_{name}_{sign}_{hybrid}{segment} = [{values}],")
        build = getattr(daily_energy_storage, f"build_storage_energy_bids_{market}")
        day = pd.Timestamp("2026-12-20", tz=CAISO.default_timezone)
        df = build("\n".join(arrays), day)

        assert set(df["Type"]) == {"Standalone", "Hybrid"}
        assert (df.loc[df["Operation"] == "Discharge", "MW"] > 0).all()
        assert (df.loc[df["Operation"] == "Charge", "MW"] < 0).all()

    def test_curtailed_generator_report_repeated_hour(
        self,
        iso: CAISO,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Clock times of three outages in the reports for 2023-11-05 and 2025-11-02
        curtailments = [
            (14561364, "00:32", "01:00"),
            (14561364, "01:00", "01:30"),
            (14561364, "01:00", "02:00"),
            (14561364, "01:30", "01:00"),
            (14572696, "00:00", "01:00"),
            (14572696, "01:00", "02:00"),
            (14572696, "01:00", "01:00"),
            (18999095, "00:00", "01:11"),
            (18999095, "01:00", "01:18"),
            (18999095, "01:11", "01:00"),
            (18999095, "01:18", "02:00"),
        ]
        report = pd.DataFrame(
            {
                "OUTAGE MRID": [row[0] for row in curtailments],
                "OUTAGE STATUS": "OUT",
                "RESOURCE NAME": "Generator",
                "RESOURCE ID": "GENERATOR_1",
                "OUTAGE TYPE": "FORCED",
                "NATURE OF WORK": "AMBIENT",
                "CURTAILMENT START DATE TIME": [
                    pd.Timestamp(f"2023-11-05 {row[1]}") for row in curtailments
                ],
                "CURTAILMENT END DATE TIME": [
                    pd.Timestamp(f"2023-11-05 {row[2]}") for row in curtailments
                ],
                "CURTAILMENT MW": 21.0,
                "RESOURCE PMAX MW": 47.0,
                "NET QUALIFYING CAPACITY MW": 5.0,
                " ": None,
            },
        )
        workbook = io.BytesIO()
        report.to_excel(
            workbook,
            sheet_name="PREV_DAY_OUTAGES",
            startrow=2,
            startcol=1,
            index=False,
        )
        response = Mock(status_code=200, content=workbook.getvalue())
        monkeypatch.setattr(requests, "get", Mock(return_value=response))

        df = iso.get_curtailed_non_operational_generator_report("2023-11-05")
        times = list(zip(df["Curtailment Start Time"], df["Curtailment End Time"]))
        first, second = _pacific(
            "2023-11-05 01:00-07:00",
            "2023-11-05 01:00-08:00",
        )

        def minutes(count: int) -> pd.Timedelta:
            return pd.Timedelta(minutes=count)

        assert times == [
            (first - minutes(28), first),
            (first, first + minutes(30)),
            (second, second + minutes(60)),
            (first + minutes(30), second),
            (first - minutes(60), first),
            (second, second + minutes(60)),
            (first, second),
            (first - minutes(60), first + minutes(11)),
            (second, second + minutes(18)),
            (first + minutes(11), second),
            (second + minutes(18), second + minutes(60)),
        ]
