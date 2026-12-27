import io
from pathlib import Path
from typing import Literal
from unittest.mock import Mock, patch
from zipfile import ZipFile, ZipInfo

import numpy as np
import pandas as pd
import pytest
import requests
import time_machine
from openpyxl import Workbook

import gridstatus
from gridstatus import NYISO, Markets
from gridstatus.base import (
    NoDataFoundException,
    NotSupported,
    _interconnection_columns,
)
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.decorators import with_markets
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

nyiso_vcr = setup_vcr(
    source="nyiso",
    record_mode=RECORD_MODE,
)

# www.nyiso.com answers GitHub's runners with a bot challenge, so its workbooks are
# trimmed copies here
NYISO_FIXTURES = Path(__file__).parent.parent / "fixtures" / "nyiso"
NYISO_DOCUMENTS_URL = "https://www.nyiso.com/documents/20142"


def serve_nyiso_document(filename: str):
    """Serve a fixture for www.nyiso.com documents and fetch everything else."""
    real_get = requests.get

    def get(url: str, *args, **kwargs):
        if not url.startswith(NYISO_DOCUMENTS_URL):
            return real_get(url, *args, **kwargs)
        return Mock(status_code=200, content=(NYISO_FIXTURES / filename).read_bytes())

    return patch("gridstatus.nyiso.requests.get", side_effect=get)


def nyiso_real_time_file(first_stamp: str, last_stamp: str) -> pd.DataFrame:
    """Rows for two zones, stamped the way NYISO's real-time files are."""
    stamps = pd.date_range(first_stamp, last_stamp, freq="5min")
    return pd.DataFrame(
        {
            "Time Stamp": stamps.strftime("%m/%d/%Y %H:%M:%S").repeat(2),
            "Name": ["CAPITL", "CENTRL"] * len(stamps),
        },
    )


class _FakeExcelFile:
    """Minimal stand-in for pd.ExcelFile for offline capacity-parsing tests."""

    def __init__(self, sheets: dict[str, pd.DataFrame]):
        self._sheets = sheets

    @property
    def sheet_names(self) -> list[str]:
        return list(self._sheets)

    def parse(self, sheet_name: str, header=None) -> pd.DataFrame:
        return self._sheets[sheet_name]


class TestNYISO(BaseTestISO):
    iso = NYISO()

    @pytest.mark.parametrize(
        "method, arguments",
        [
            ("get_btm_installed_capacity", {}),
            ("get_interface_limits_and_flows_5_min", {}),
            ("get_limiting_constraints_real_time", {}),
            ("get_lmp", {"market": Markets.DAY_AHEAD_HOURLY}),
            ("get_lmp", {"market": Markets.REAL_TIME_15_MIN}),
            ("get_lmp", {"market": Markets.REAL_TIME_HOURLY}),
            ("get_lmp_day_ahead_hourly", {}),
            ("get_lmp_real_time_15_min", {}),
            ("get_lmp_real_time_hourly", {}),
        ],
    )
    def test_latest_not_supported(self, method, arguments):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest", **arguments)

    """"get_capacity_prices"""

    # The folder changes every year and December 2023 has its own file name
    @pytest.mark.parametrize(
        "date,document",
        [
            ("Dec 1, 2022", "27447313/ICAP-Market-Report-December-2022.xlsx"),
            ("Jan 1, 2023", "35397361/ICAP-Market-Report-January-2023.xlsx"),
            (
                "Dec 1, 2023",
                "35397361/ICAP%20Market%20Report%20-%20December%202023.xlsx",
            ),
            ("Jan 1, 2024", "42146126/ICAP-Market-Report-January-2024.xlsx"),
            ("Jan 1, 2025", "48997190/ICAP-Market-Report-January-2025.xlsx"),
            ("Jan 1, 2026", "56195933/ICAP-Market-Report-January-2026.xlsx"),
        ],
    )
    def test_get_capacity_prices(self, date, document):
        with serve_nyiso_document("ICAP-Market-Report.xlsx") as get:
            df = self.iso.get_capacity_prices(date=date, verbose=True)

        assert get.call_args.args == (f"{NYISO_DOCUMENTS_URL}/{document}",)
        assert not df.empty, "DataFrame came back empty"
        assert ("NYCA", "Spot") in df.columns
        # TODO: missing report: https://github.com/gridstatus/gridstatus/issues/309

    """get_capacity_market_results"""

    CAPACITY_MARKET_RESULTS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Auction Type",
        "Capability Period",
        "Location",
        "ICAP Clearing Price",
        "UCAP Clearing Price",
        "Locational EFORd",
        "MW Cleared",
        "Requirement (MW)",
    ]

    # The four capacity localities present in modern (2014+) reports.
    CAPACITY_LOCALITIES = {
        "NYCA",
        "G-J Locality",
        "NYC (Zone J)",
        "Long Island (Zone K)",
    }

    def _check_capacity_market_results(self, df, auction_type):
        assert not df.empty, "DataFrame came back empty"
        assert df.columns.tolist() == self.CAPACITY_MARKET_RESULTS_COLUMNS

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        # delivery month intervals
        assert (
            df["Interval End"] == df["Interval Start"] + pd.DateOffset(months=1)
        ).all()

        assert (df["Auction Type"].str.lower() == auction_type).all()
        assert set(df["Capability Period"]).issubset({"Summer", "Winter"})

        # all four modern localities are present for every delivery month
        for _, group in df.groupby("Interval Start"):
            assert self.CAPACITY_LOCALITIES.issubset(set(group["Location"]))

        for col in [
            "ICAP Clearing Price",
            "UCAP Clearing Price",
            "Locational EFORd",
            "MW Cleared",
            "Requirement (MW)",
        ]:
            assert df[col].dtype == "float64"

        # both ICAP and UCAP clearing prices are available for every locality
        assert df["UCAP Clearing Price"].notna().all()
        assert df["ICAP Clearing Price"].notna().all()

    @pytest.mark.parametrize("auction_type", ["spot", "monthly", "strip"])
    def test_get_capacity_market_results_auction_types(self, auction_type):
        with nyiso_vcr.use_cassette(
            f"test_get_capacity_market_results_{auction_type}_2025-01-01.yaml",
        ):
            df = self.iso.get_capacity_market_results(
                "Jan 1, 2025",
                auction_type=auction_type,
                verbose=True,
            )

        self._check_capacity_market_results(df, auction_type)
        assert (
            df["Interval Start"]
            == pd.Timestamp("2025-01-01", tz=self.iso.default_timezone)
        ).all()
        # January is in the Winter Capability Period (Nov-Apr)
        assert (df["Capability Period"] == "Winter").all()

    def test_get_capacity_market_results_historical_values(self):
        # Values hand-checked against the published April 2022 ICAP Market Report,
        # "MCP Table" sheet (April 2022 delivery month, Spot columns):
        # https://www.nyiso.com/documents/20142/27447313/ICAP-Market-Report-April-2022.xlsx
        with nyiso_vcr.use_cassette(
            "test_get_capacity_market_results_spot_2022-04-01.yaml",
        ):
            df = self.iso.get_capacity_market_results(
                "April 1, 2022",
                auction_type="spot",
            )

        self._check_capacity_market_results(df, "spot")

        ucap = df.set_index("Location")["UCAP Clearing Price"]
        assert ucap["NYCA"] == 0.76
        assert ucap["NYC (Zone J)"] == 0.76
        assert ucap["Long Island (Zone K)"] == 1.81

        # ICAP is derived from the published Locational EFORd (NYCA = 0.084):
        # ICAP = UCAP * (1 - EFORd)
        icap = df.set_index("Location")["ICAP Clearing Price"]
        assert icap["NYCA"] == pytest.approx(0.76 * (1 - 0.084))

    def test_get_capacity_market_results_date_range(self):
        # Range spans the Nov -> Dec 2023 boundary. The December 2023 report uses a
        # non-standard, URL-encoded filename (see PR #633), exercising the URL
        # resolution fallback across the month boundary.
        with nyiso_vcr.use_cassette(
            "test_get_capacity_market_results_spot_2023-11-01_2024-01-01.yaml",
        ):
            df = self.iso.get_capacity_market_results(
                "Nov 1, 2023",
                end="Jan 1, 2024",
                auction_type="spot",
            )

        self._check_capacity_market_results(df, "spot")
        # end is exclusive, so November and December 2023 delivery months
        months = set(df["Interval Start"].dt.strftime("%Y-%m"))
        assert months == {"2023-11", "2023-12"}

    @pytest.mark.parametrize("date", ["April 1, 2022", "Jan 1, 2025"])
    def test_get_capacity_market_results_schema_stability(self, date):
        # Same schema must parse cleanly across older and newer report vintages.
        with nyiso_vcr.use_cassette(
            f"test_get_capacity_market_results_spot_"
            f"{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_capacity_market_results(date, auction_type="spot")

        self._check_capacity_market_results(df, "spot")

    def test_get_capacity_market_results_invalid_auction_type(self):
        with pytest.raises(ValueError):
            self.iso.get_capacity_market_results(
                "Jan 1, 2025",
                auction_type="annual",
            )

    def test_capacity_eford_pre_2014_locality_labels(self):
        # Pre-May-2014 reports predate the G-J Locality and contain only NYCA,
        # NYC and Long Island. EFORd parsing must map each column to a locality by
        # its spelled-out header text, not by a fixed 4-locality column order, so
        # a 3-locality report is not mislabeled (which would shift NYC -> G-J etc.).
        rows = [[None] * 11 for _ in range(9)]
        rows[3][4] = "New York Control Area"
        rows[5][7] = "New York City"
        rows[5][10] = "Long Island"
        month = pd.Timestamp("2014-03-01")
        prior = pd.Timestamp("2014-02-01")
        for current_col in (3, 6, 9):
            rows[6][current_col] = month
            rows[6][current_col + 1] = prior
        rows[8][1] = "Locational EFORd"
        rows[8][3], rows[8][6], rows[8][9] = 0.05, 0.03, 0.07

        fake = _FakeExcelFile({"ICAP Market Report": pd.DataFrame(rows)})
        eford = self.iso._parse_capacity_eford(fake, month)

        assert eford == {
            "NYCA": 0.05,
            "NYC (Zone J)": 0.03,
            "Long Island (Zone K)": 0.07,
        }
        assert "G-J Locality" not in eford

    def test_get_capacity_market_results_unsupported_vintage_raises(self):
        # Report vintages before ~2019 use a single-sheet layout with no
        # "MCP Table"; the parser must raise clearly rather than emit empty or
        # mislabeled rows.
        iso = NYISO()
        fake = _FakeExcelFile({"ICAP Market Report": pd.DataFrame()})
        iso._download_capacity_report = lambda date, verbose=False, url=None: (
            fake,
            "local",
            pd.NaT,
        )
        with pytest.raises(ValueError, match="MCP Table"):
            iso.get_capacity_market_results("June 1, 2016", auction_type="spot")

    @staticmethod
    def _capacity_head(posted=(), status=404, content_type="text/html"):
        """Fake requests.head: a workbook for URLs containing a posted month,
        and the given response for everything else."""

        def head(url, **kwargs):
            response = requests.Response()
            response.url = url
            response._content = b""
            if any(f"-{month}.xlsx" in url for month in posted):
                response.status_code = 200
                response.headers["Content-Type"] = "application/vnd.ms-excel"
            else:
                response.status_code = status
                response.headers["Content-Type"] = content_type
            return response

        return head

    def test_latest_capacity_report_uses_current_month_when_posted(self):
        now = pd.Timestamp("2026-10-20 10:00", tz=self.iso.default_timezone)
        head = self._capacity_head(posted=["October-2026", "September-2026"])
        with patch("gridstatus.nyiso.requests.head", side_effect=head):
            month, url = self.iso._resolve_latest_capacity_report(now)
        assert month == pd.Timestamp("2026-10-01", tz=self.iso.default_timezone)
        assert url.endswith("/ICAP-Market-Report-October-2026.xlsx")

    def test_latest_capacity_report_falls_back_when_not_posted(self):
        now = pd.Timestamp("2026-10-02 10:00", tz=self.iso.default_timezone)
        head = self._capacity_head(posted=["September-2026"])
        with patch("gridstatus.nyiso.requests.head", side_effect=head):
            month, url = self.iso._resolve_latest_capacity_report(now)
        assert month == pd.Timestamp("2026-09-01", tz=self.iso.default_timezone)
        assert url.endswith("/ICAP-Market-Report-September-2026.xlsx")

    @pytest.mark.parametrize(
        "method", ["get_capacity_prices", "get_capacity_market_results"]
    )
    @pytest.mark.parametrize(
        "status, content_type",
        [(503, "text/html"), (403, "text/html"), (200, "text/html")],
    )
    def test_latest_capacity_raises_when_request_fails(
        self,
        method,
        status,
        content_type,
    ):
        # The previous month is posted, but a failed check of the current month
        # must not return it as "latest".
        now = pd.Timestamp("2026-10-20 10:00", tz=self.iso.default_timezone)
        head = self._capacity_head(["September-2026"], status, content_type)
        with (
            patch("gridstatus.nyiso.pd.Timestamp.now", return_value=now),
            patch("gridstatus.nyiso.requests.head", side_effect=head),
            pytest.raises(requests.RequestException),
        ):
            getattr(self.iso, method)("latest")

    def test_latest_capacity_report_raises_on_timeout(self):
        now = pd.Timestamp("2026-10-20 10:00", tz=self.iso.default_timezone)
        with (
            patch(
                "gridstatus.nyiso.requests.head",
                side_effect=requests.Timeout,
            ) as mock_head,
            pytest.raises(requests.Timeout),
        ):
            self.iso._resolve_latest_capacity_report(now)
        assert mock_head.call_count == 1

    def test_latest_capacity_report_raises_for_unknown_year(self):
        # Without the year's folder id we can't tell whether its report is posted.
        now = pd.Timestamp("2099-01-20 10:00", tz=self.iso.default_timezone)
        with pytest.raises(ValueError, match="Year 2099"):
            self.iso._resolve_latest_capacity_report(now)

    @pytest.mark.parametrize(
        "method", ["get_capacity_prices", "get_capacity_market_results"]
    )
    def test_latest_capacity_resolves_url_once(self, method):
        month = pd.Timestamp("2026-10-01", tz=self.iso.default_timezone)
        response = Mock(content=b"", headers={})
        with (
            patch.object(
                self.iso,
                "_resolve_latest_capacity_report",
                return_value=(month, "resolved-url"),
            ),
            patch.object(self.iso, "_resolve_capacity_report_url") as mock_resolve,
            patch("gridstatus.nyiso.requests.get", return_value=response) as mock_get,
            patch(
                "gridstatus.nyiso.pd.ExcelFile",
                return_value=_FakeExcelFile({"ICAP Market Report": pd.DataFrame()}),
            ),
            pytest.raises(ValueError, match="October 2026"),
        ):
            getattr(self.iso, method)("latest")
        mock_resolve.assert_not_called()
        assert mock_get.call_args.args == ("resolved-url",)

    def test_get_capacity_prices_unsupported_vintage_raises(self):
        # Pre-~2019 reports (e.g. the 2017/2018 single-sheet .xls files) lack the
        # "MCP Table" sheet; get_capacity_prices must raise clearly.
        iso = NYISO()
        fake = _FakeExcelFile({"ICAP Market Report": pd.DataFrame()})
        iso._download_capacity_report = lambda date, verbose=False, url=None: (
            fake,
            "local",
            pd.NaT,
        )
        with pytest.raises(ValueError, match="MCP Table"):
            iso.get_capacity_prices(pd.Timestamp("2017-05-01"))

    """get_fuel_mix"""

    def _check_two_day_range(self, method):
        """Request yesterday and the day before. The end day is included too when it is
        in the same month as the start."""
        today = self.local_start_of_today()
        start = today - pd.DateOffset(days=2)
        yesterday = today - pd.DateOffset(days=1)

        df = method(date=start.date(), end=today.date())

        days = set((df["Time"] - pd.Timedelta(seconds=1)).dt.date)
        assert {start.date(), yesterday.date()} <= days
        assert start <= df["Time"].min() <= start + pd.Timedelta(minutes=5)
        assert df["Time"].is_monotonic_increasing
        assert not df["Time"].duplicated().any()
        return df

    def test_get_fuel_mix_historical_with_date_range(self):
        self._check_fuel_mix(self._check_two_day_range(self.iso.get_fuel_mix))

    def test_range_two_days_across_month(self):
        # The latest first day of a month whose file is complete
        first_day_of_month = (self.local_now() - pd.DateOffset(days=2)).replace(
            day=1,
            hour=5,
            minute=0,
            second=0,
            microsecond=0,
            nanosecond=0,
        )
        # Calendar-day arithmetic so DST transition days (23h/25h) are handled
        last_day_of_prev_month = first_day_of_month - pd.DateOffset(days=1)
        with nyiso_vcr.use_cassette(
            f"test_get_fuel_mix_range_two_days_across_month_{last_day_of_prev_month.strftime('%Y-%m-%d')}_{first_day_of_month.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_fuel_mix(
                start=last_day_of_prev_month,
                end=first_day_of_month,
            )

        # Midnight of the end date
        assert df["Time"].max() == (
            first_day_of_month.normalize() + pd.DateOffset(days=1)
        )
        # First 5 minute interval of the start date
        assert df["Time"].min() == last_day_of_prev_month.normalize() + pd.Timedelta(
            minutes=5,
        )

        assert df["Time"].dt.date.nunique() == 3  # 2 days in range + 1 day for midnight
        self._check_fuel_mix(df)

    def test_get_fuel_mix_solar_from_oasis_postings(self):
        with nyiso_vcr.use_cassette(
            "test_get_fuel_mix_solar_from_oasis_postings_2026-11-22_2026-11-23.yaml",
        ):
            df = self.iso.get_fuel_mix(start="2026-11-22", end="2026-11-23")

        assert list(df.columns) == [
            "Time",
            "Dual Fuel",
            "Hydro",
            "Natural Gas",
            "Nuclear",
            "Other Fossil Fuels",
            "Other Renewables",
            "Solar",
            "Wind",
        ]
        day = df["Time"].dt.strftime("%Y-%m-%d")
        # oasis-postings reports zero solar before NYISO started publishing it
        assert df.loc[day == "2026-11-22", "Solar"].isna().all()
        assert df.loc[day == "2026-11-23", "Solar"].max() > 0
        # oasis-postings calls these "Other" and "Oil"
        assert df.loc[day == "2026-11-23", "Other Renewables"].notna().all()
        assert df.loc[day == "2026-11-23", "Other Fossil Fuels"].notna().all()
        self._check_fuel_mix(df)

    """get_generators"""

    def test_get_generators(self):
        with (
            nyiso_vcr.use_cassette("test_get_generators.yaml"),
            serve_nyiso_document("NYCA-Generators.xlsx"),
        ):
            df = self.iso.get_generators()
            columns = [
                "Generator Name",
                "PTID",
                "Subzone",
                "Zone",
                "Latitude",
                "Longitude",
            ]
            assert set(df.columns).issuperset(set(columns))
            assert df["Station Unit"].notna().any()

    """get_load"""

    def test_get_load_historical_with_date_range(self):
        df = self._check_two_day_range(self.iso.get_load)
        self._check_load(df)

        start = df["Time"].min().normalize()
        end = start + pd.DateOffset(days=1)
        assert self.iso.get_load(date=(start, end)).equals(
            self.iso.get_load(date=start, end=end),
        )

    def test_get_load_contains_zones(self):
        with nyiso_vcr.use_cassette(
            "test_get_load_contains_zones.yaml",
        ):
            with self.travel_to_yesterday(hours=12):
                df = self.iso.get_load(date="today")
            nyiso_load_cols = [
                "Time",
                "Load",
                "CAPITL",
                "CENTRL",
                "DUNWOD",
                "GENESE",
                "HUD VL",
                "LONGIL",
                "MHK VL",
                "MILLWD",
                "N.Y.C.",
                "NORTH",
                "WEST",
            ]
            assert df.columns.tolist() == nyiso_load_cols

    @pytest.mark.parametrize(
        "date,end",
        [
            ("2023-04-30", "2023-05-02"),
        ],
    )
    def test_get_load_month_range(self, date, end):
        with nyiso_vcr.use_cassette(
            f"test_get_load_month_range_{pd.Timestamp(date).strftime('%Y-%m-%d')}_{pd.Timestamp(end).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load(start=date, end=end)
            assert df["Time"].dt.strftime("%Y-%m-%d").unique().tolist() == [
                date,
                "2023-05-01",
                end,
            ]

    @pytest.mark.parametrize(
        "lookback_days",
        [8],
    )
    def test_get_load_historical(self, lookback_days):
        # TODO: why does this not work more than 8 days in the past
        super().test_get_load_historical(lookback_days=lookback_days)

    """_handle_time"""

    def test_handle_time_daily_file_posted_during_daylight_one_am_hour(self):
        # The November 1, 2026 file as posted at 1:30 EDT, before the repeated hour
        df = nyiso_real_time_file("2026-11-01 00:05", "2026-11-01 01:30")

        result = self.iso._handle_time(df, "realtime")

        expected_interval_ends = pd.date_range(
            "2026-11-01 04:05",
            "2026-11-01 05:30",
            freq="5min",
            tz="UTC",
        )
        for _, location_result in result.groupby("Name"):
            assert (
                location_result["Interval End"].tolist()
                == expected_interval_ends.tolist()
            )

    def test_handle_time_instantaneous_daily_file_posted_during_daylight_one_am_hour(
        self,
    ):
        stamps = pd.date_range("2026-11-01 00:00", "2026-11-01 01:30", freq="5min")
        df = pd.DataFrame({"Timestamp": stamps.strftime("%m/%d/%Y %H:%M:%S")})

        result = self.iso._handle_time(df, "eriecirculationrt")

        assert (
            result["Time"].tolist()
            == pd.date_range(
                "2026-11-01 04:00",
                "2026-11-01 05:30",
                freq="5min",
                tz="UTC",
            ).tolist()
        )

    @pytest.mark.parametrize(
        "stamp,last_modified,expected_interval_end",
        [
            # Both 1 AM hours post a latest-interval file stamped 01:30
            ("2026-11-01 01:30", "2026-11-01 05:31", "2026-11-01 05:30"),
            ("2026-11-01 01:30", "2026-11-01 06:31", "2026-11-01 06:30"),
            # Last modified at 1:56 EDT. If publication then stalls, the file still
            # reads as daylight time at 1:30 EST, when 01:55 EST is the closer 01:55.
            ("2026-11-01 01:55", "2026-11-01 05:56", "2026-11-01 05:55"),
        ],
    )
    def test_handle_time_latest_file_during_repeated_hour(
        self,
        stamp: str,
        last_modified: str,
        expected_interval_end: str,
    ):
        df = nyiso_real_time_file(stamp, stamp)

        result = self.iso._handle_time(
            df,
            "realtime",
            last_modified=pd.Timestamp(last_modified, tz="UTC"),
        )

        assert (
            result["Interval End"] == pd.Timestamp(expected_interval_end, tz="UTC")
        ).all()

    """get_lmp"""

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_HOURLY,
    )
    def test_lmp_date_range(self, market):
        with nyiso_vcr.use_cassette(
            f"test_lmp_date_range_{market}.yaml",
        ):
            super().test_lmp_date_range(market=market)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
        # Markets.REAL_TIME_15_MIN, # Not supported
    )
    def test_get_lmp_historical(self, market):
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_historical_{market}.yaml",
        ):
            super().test_get_lmp_historical(market=market)

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
        Markets.REAL_TIME_15_MIN,
    )
    def test_get_lmp_today(self, market):
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_today_{market}.yaml",
        ):
            if market == Markets.REAL_TIME_15_MIN:
                # NYISO only has upcoming intervals, so past days have none, and
                # neither does today once its last interval has started
                today = self.local_start_of_today()
                df = self.iso.get_lmp("today", market=market)
                assert set(self.lmp_cols).issubset(df.columns)
                assert (df["Market"] == market.value).all()
                assert (
                    df["Interval Start"]
                    .between(
                        today,
                        today + pd.DateOffset(days=1),
                        inclusive="left",
                    )
                    .all()
                )
            else:
                super().test_get_lmp_today(market=market)

    def test_get_lmp_latest(self):
        market = Markets.REAL_TIME_5_MIN
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_latest_{market}.yaml",
        ):
            df = self.iso.get_lmp("latest", market=market)
        assert isinstance(df, pd.DataFrame)
        self._check_lmp_columns(df, market)

    def _check_lmp_intervals(self, df, minutes: int):
        assert len(df) > 0
        duration = pd.Timedelta(minutes=minutes)
        assert ((df["Interval End"] - df["Interval Start"]) == duration).all()
        # NYISO sometimes adds an extra interval, so they can be closer together
        gaps = df["Interval End"].drop_duplicates().sort_values().diff().dropna()
        assert (gaps <= duration).all()

    def test_get_lmp_real_time_5_min_today(self):
        with (
            nyiso_vcr.use_cassette("test_get_lmp_real_time_5_min_today.yaml"),
            self.travel_to_yesterday(hours=12),
        ):
            df = self.iso.get_lmp("today", market=Markets.REAL_TIME_5_MIN)
            today = self.local_start_of_today()

        self._check_lmp_intervals(df, minutes=5)
        assert df["Interval Start"].min() == today
        assert df["Interval End"].max() == today + pd.DateOffset(days=1)

    def test_get_lmp_real_time_5_min_up_to_the_latest_interval(self):
        """The current day's file also has upcoming 15 minute intervals, which must not
        be labeled as 5 minute data."""
        with nyiso_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_up_to_the_latest_interval.yaml",
        ):
            today = self.local_start_of_today()
            df = self.iso.get_lmp(
                start=today - pd.DateOffset(days=1),
                end=today + pd.DateOffset(days=1),
                market=Markets.REAL_TIME_5_MIN,
            )

        self._check_lmp_intervals(df, minutes=5)
        assert df["Interval Start"].min() == today - pd.DateOffset(days=1)
        # Intervals are published up to 5 minutes before they end
        assert df["Interval End"].max() <= self.local_now() + pd.Timedelta(minutes=10)

    def _get_upcoming_lmp_real_time_15_min(self, **kwargs):
        """The intervals after midnight are in the next day's file, which has all of
        the upcoming ones just before midnight."""
        today = self.local_start_of_today()
        return self.iso.get_lmp(
            start=today,
            end=today + pd.DateOffset(days=2),
            market=Markets.REAL_TIME_15_MIN,
            **kwargs,
        )

    def test_get_lmp_real_time_15_min_upcoming(self):
        with nyiso_vcr.use_cassette("test_get_lmp_real_time_15_min_upcoming.yaml"):
            df = self._get_upcoming_lmp_real_time_15_min()

        self._check_lmp_intervals(df, minutes=15)
        # Real Time Commitment looks 2.5 hours ahead
        newest = df["Interval End"].max()
        assert newest > self.local_now() + pd.Timedelta(hours=1, minutes=30)
        assert newest <= self.local_now() + pd.Timedelta(hours=3)

    def test_get_lmp_real_time_15_min_today_just_before_midnight(self, monkeypatch):
        """At 23:58, today's file has no upcoming intervals left."""
        header = (
            '"Time Stamp","Name","PTID","LBMP ($/MWHr)",'
            '"Marginal Cost Losses ($/MWHr)","Marginal Cost Congestion ($/MWHr)"\n'
        )

        def rows(*interval_ends):
            return "".join(
                f'"{interval_end}","{name}",{ptid},{price},1.00,-2.00\n'
                for interval_end in interval_ends
                for name, ptid, price in [
                    ("WEST", 61752, 31.0),
                    ("CAPITL", 61757, 30.0),
                ]
            )

        newest_5_min = rows("12/24/2026 00:00:00")
        files = {
            "current.csv": newest_5_min,
            "realtime_zone-20261223.csv": rows("12/23/2026 23:55:00") + newest_5_min,
        }

        def get(url, *args, **kwargs):
            response = requests.Response()
            text = files.get(url.rsplit("/", 1)[-1])
            response.status_code = 404 if text is None else 200
            response._content = (header + text).encode() if text else b""
            response.headers["Last-Modified"] = "Thu, 24 Dec 2026 04:56:50 GMT"
            return response

        monkeypatch.setattr(requests, "get", get)
        monkeypatch.setattr(requests.Session, "get", lambda _, url, **__: get(url))

        with time_machine.travel(
            pd.Timestamp("2026-12-23 23:58", tz=self.iso.default_timezone),
        ):
            today = self.iso.get_lmp("today", market=Markets.REAL_TIME_15_MIN)

        assert today.empty

    def test_get_lmp_real_time_5_min_latest(self):
        with nyiso_vcr.use_cassette(
            "test_get_lmp_real_time_5_min_latest.yaml",
        ):
            df = self.iso.get_lmp_real_time_5_min("latest")

            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
            ).all()

            diffs = df["Interval End"].diff().dropna()
            # There is only one interval, so the diff is 0
            assert (diffs == pd.Timedelta(minutes=0)).all()

    def test_get_lmp_real_time_15_min_interval_boundaries(self):
        """Test that 15-minute LMP intervals fall on correct boundaries.

        This test validates that 15-minute intervals:
        1. Have Interval Start times at :00, :15, :30, :45
        2. Have Interval End times at :00, :15, :30, :45
        3. Are exactly 15 minutes long
        4. Are contiguous (no gaps between intervals)

        This test would fail under the old implementation where intervals
        were incorrectly at :10, :25, :40, :55 due to miscalculating the
        interval start by subtracting 5 minutes instead of 15 minutes from
        the raw timestamp.
        """
        with nyiso_vcr.use_cassette(
            "test_get_lmp_real_time_15_min_interval_boundaries.yaml",
        ):
            df = self._get_upcoming_lmp_real_time_15_min()

            assert len(df) > 0

            # Test 1: All intervals are exactly 15 minutes
            durations = (
                df["Interval End"] - df["Interval Start"]
            ).dt.total_seconds() / 60
            assert (durations == 15).all(), (
                "All 15-minute intervals must be exactly 15 minutes long"
            )

            # Test 2: All Interval Start minutes are on correct boundaries (0, 15, 30, 45)
            start_minutes = df["Interval Start"].dt.minute
            valid_start_minutes = start_minutes.isin([0, 15, 30, 45])
            assert valid_start_minutes.all(), (
                f"All Interval Start minutes must be 0, 15, 30, or 45. Found: {start_minutes.unique()}"
            )

            # Test 3: All Interval End minutes are on correct boundaries (0, 15, 30, 45)
            end_minutes = df["Interval End"].dt.minute
            valid_end_minutes = end_minutes.isin([0, 15, 30, 45])
            assert valid_end_minutes.all(), (
                f"All Interval End minutes must be 0, 15, 30, or 45. Found: {end_minutes.unique()}"
            )

            # Test 4: Intervals are contiguous for each location
            for location in df["Location"].unique():
                df_location = df[df["Location"] == location].sort_values(
                    "Interval Start",
                )
                if len(df_location) > 1:
                    # Check that each interval's end matches the next interval's start
                    gaps = (
                        df_location["Interval Start"].iloc[1:].values
                        - df_location["Interval End"].iloc[:-1].values
                    )
                    gaps_seconds = pd.to_timedelta(gaps).total_seconds()
                    assert (gaps_seconds == 0).all(), (
                        f"Intervals must be contiguous for location {location}"
                    )

    def test_process_lmp_data_daily_file_ahead_of_latest_file(self, monkeypatch):
        """Test 5/15-min classification when the daily file leads the latest file.

        The daily realtime file mixes past 5-minute (RTD) rows with future
        15-minute (RTC) rows, and the split is anchored to the most recent
        interval in the standalone latest-interval file. When the daily file
        receives a new 5-minute interval before the latest-interval file does,
        that row falls after the anchor and was previously relabeled as 15-min
        data with Interval Start = Interval End - 15 minutes, producing
        intervals starting off the quarter-hour grid (e.g. 05:25-05:40).

        A 15-minute interval always ends on a quarter-hour boundary, so the
        newer 5-minute row (ending 05:40 here) must stay 5-minute data.
        """
        tz = self.iso.default_timezone

        def timestamp(minute):
            return pd.Timestamp("2026-06-29 05:00", tz=tz) + pd.Timedelta(
                minutes=minute,
            )

        locations = ["CAPITL", "WEST"]
        # Interval ends present in the daily file: 05:30 and 05:35 are past RTD
        # rows, 05:40 is the RTD row not yet in the latest-interval file, and
        # 05:45 and 06:00 are future RTC rows.
        interval_end_minutes = [30, 35, 40, 45, 60]
        daily = pd.DataFrame(
            [
                {
                    "Time": timestamp(minute - 5),
                    "Interval Start": timestamp(minute - 5),
                    "Interval End": timestamp(minute),
                    "Name": location,
                    "LBMP ($/MWHr)": 30.0,
                    "Marginal Cost Losses ($/MWHr)": 1.0,
                    "Marginal Cost Congestion ($/MWHr)": -2.0,
                }
                for minute in interval_end_minutes
                for location in locations
            ],
        )

        # The latest-interval file still ends at 05:35, one interval behind
        # the daily file. Values match the daily rows at the same timestamp
        # (Congestion sign already flipped by processing).
        latest_5_min = pd.DataFrame(
            {
                "Interval Start": [timestamp(30)] * 2,
                "Interval End": [timestamp(35)] * 2,
                "Location": locations,
                "LMP": 30.0,
                "Loss": 1.0,
                "Congestion": 2.0,
            },
        )
        monkeypatch.setattr(
            self.iso,
            "_get_lmp",
            lambda *args, **kwargs: latest_5_min,
        )

        result_15_min = self.iso._process_lmp_data(
            daily.copy(),
            date="today",
            market=Markets.REAL_TIME_15_MIN,
            location_type=gridstatus.nyiso.NYISOLocationType.ZONE,
            locations="ALL",
        )

        assert result_15_min["Interval Start"].dt.minute.isin([0, 15, 30, 45]).all()
        assert result_15_min["Interval End"].dt.minute.isin([0, 15, 30, 45]).all()
        assert (
            result_15_min["Interval End"] - result_15_min["Interval Start"]
            == pd.Timedelta(minutes=15)
        ).all()
        # Only the two future RTC rows per location are 15-min data
        assert sorted(result_15_min["Interval End"].unique()) == [
            timestamp(45),
            timestamp(60),
        ]

        result_5_min = self.iso._process_lmp_data(
            daily.copy(),
            date="today",
            market=Markets.REAL_TIME_5_MIN,
            location_type=gridstatus.nyiso.NYISOLocationType.ZONE,
            locations="ALL",
        )

        # The newer RTD row ending 05:40 stays 5-min data instead of being
        # dropped from the 5-min output
        assert (result_5_min["Interval End"] == timestamp(40)).any()
        assert (
            result_5_min["Interval End"] - result_5_min["Interval Start"]
            == pd.Timedelta(minutes=5)
        ).all()

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2021-12-31", "2022-01-02"),
        ],
    )
    def test_get_lmp_historical_with_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_historical_with_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_lmp(
                start=start,
                end=end,
                market=Markets.REAL_TIME_5_MIN,
            )
            assert df.shape[0] >= 0

    def test_date_with_malformed_columns(self):
        date = "1999-12-30"

        df = self.iso.get_lmp(date=date, market=Markets.REAL_TIME_HOURLY)

        assert list(df.columns) == [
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
        ]

    @pytest.mark.parametrize(
        "date",
        ["2022-06-09"],
    )
    def test_get_lmp_location_type_zone_historical_date(self, date):
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_location_type_zone_historical_date_{date}.yaml",
        ):
            df_zone = self.iso.get_lmp(
                date=date,
                market=Markets.DAY_AHEAD_HOURLY,
                location_type="zone",
            )
            assert (df_zone["Location Type"] == "Zone").all()

    def test_get_lmp_location_type_zone_today(self):
        with nyiso_vcr.use_cassette(
            "test_get_lmp_location_type_zone_today.yaml",
        ):
            df_zone = self.iso.get_lmp(
                date="today",
                market=Markets.DAY_AHEAD_HOURLY,
                location_type="zone",
            )
            assert (df_zone["Location Type"] == "Zone").all()

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
    )
    def test_get_lmp_location_type_generator_historical_date(self, market):
        date = "2022-06-08"
        with nyiso_vcr.use_cassette(
            f"test_get_lmp_location_type_parameter_{date}.yaml",
        ):
            df_gen = self.iso.get_lmp(
                date=date,
                market=market,
                location_type="generator",
            )
            assert list(df_gen["Location Type"].unique()) == [
                "Generator",
                "Reference Bus",
            ]

    @with_markets(
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
        Markets.REAL_TIME_15_MIN,
    )
    def test_get_lmp_location_type_generator_today(self, market):
        with nyiso_vcr.use_cassette(
            "test_get_lmp_location_type_generator_today.yaml",
        ):
            # NYISO only has upcoming 15 minute intervals, so past days have none
            if market == Markets.REAL_TIME_15_MIN:
                df_gen = self._get_upcoming_lmp_real_time_15_min(
                    location_type="generator",
                )
            else:
                with self.travel_to_yesterday(hours=12):
                    df_gen = self.iso.get_lmp(
                        date="today",
                        market=market,
                        location_type="generator",
                    )
            assert list(df_gen["Location Type"].unique()) == [
                "Generator",
                "Reference Bus",
            ]

    @pytest.mark.parametrize(
        "date,market,location_type",
        [
            ("2022-06-09", Markets.DAY_AHEAD_HOURLY, "dummy"),
        ],
    )
    def test_get_lmp_location_type_dummy(self, date, market, location_type):
        with pytest.raises(ValueError, match="Invalid location type"):
            self.iso.get_lmp(
                date=date,
                market=market,
                location_type=location_type,
            )

    """get_interconnection_queue"""

    @staticmethod
    def _interconnection_queue_workbook() -> io.BytesIO:
        """Build a minimal NYISO interconnection queue workbook that reproduces the
        quirks of the published file: blank padding rows on the Withdrawn sheet and a
        title row above the header on the Cluster Projects-Withdrawn sheet."""
        wb = Workbook()
        wb.remove(wb.active)
        date = pd.Timestamp("2024-08-01").to_pydatetime()
        updated = pd.Timestamp("2025-01-31").to_pydatetime()

        active_header = [
            "Queue Pos.",
            "Project Name",
            "Date of IR",
            "SP (MW)",
            "WP (MW)",
            "Type/ Fuel",
            "County",
            "State",
            "Points of Interconnection",
            "Utility",
            "Proposed COD",
        ]
        for sheet_name, projects in [
            # A later phase sharing a withdrawn project's queue position stays active
            ("Interconnection Queue", [("1000", "Active"), ("0127A", "Torne Phase 2")]),
            # A withdrawn project NYISO also left on the active sheet
            (
                " Cluster Projects",
                [("C24-100", "Active"), ("C24-001", "Vineyard East")],
            ),
        ]:
            ws = wb.create_sheet(sheet_name)
            ws.append(active_header)
            for queue_pos, name in projects:
                ws.append(
                    [queue_pos, name, date, 10, 10, "S", "Kings", "NY", "Active 345kV"]
                    + ["ConEd", "06-2028"],
                )

        withdrawn_header = [
            "Queue Pos.",
            "Owner/Developer",
            "Project Name",
            "Date of IR",
            "SP (MW)",
            "WP (MW)",
            "Type/ Fuel",
            "County",
            "State",
            "Z",
            "Interconnection Point",
            "Utility ",
            "S",
            "Last Update",
        ]
        ws = wb.create_sheet("Withdrawn")
        ws.append(withdrawn_header)
        ws.append(
            ["0127A", "Sithe", "Torne Phase 1", date, 860, None, "NG", "Rockland", "NY"]
            + ["G", "Ramapo 345kV", "CONED", 0, updated],
        )
        # Blank padding rows where only State is filled in
        for _ in range(3):
            ws.append([None] * 8 + ["NY"] + [None] * 5)

        ws = wb.create_sheet("Cluster Projects-Withdrawn")
        ws.append(["Cluster Projects - Withdrawn, note all queue projects may differ"])
        ws.append(withdrawn_header)
        ws.append(
            ["C24-001", "Vineyard LLC", "Vineyard East", date, 1187, 1187, "W"]
            + ["Nassau", "NY", "K", "Ruland Rd 345kV", "NYPA", 0, updated],
        )

        ws = wb.create_sheet("In Service")
        ws.append(
            ["Queue", "Queue", "Queue", "Date", "SP", "WP", "Type/", "Location"]
            + ["Location", "Z", "Interconnection", "Interconnection", "Interconnection"]
            + ["Last Update", "Availability", "Proposed", "Proposed"],
        )
        ws.append(
            ["Pos.", "Owner/Developer", "Project Name", "of IR", "(MW)", "(MW)", "Fuel"]
            + ["County", "State", None, "Point", "Utility ", "S", None, "of Studies"]
            + [" In-Service", "COD"],
        )
        ws.append(
            ["0001", "Con Edison", "Middletown", date, 100, 100, "AC", "Orange", "NY"]
            + ["G", "Coop Corn 345kV", "NYPA", 14, updated, "SRIS", "I/S", None],
        )

        buffer = io.BytesIO()
        wb.save(buffer)
        buffer.seek(0)
        return buffer

    def test_get_interconnection_queue_withdrawn_sheet_quirks(self, monkeypatch):
        monkeypatch.setattr(
            self.iso,
            "get_raw_interconnection_queue",
            self._interconnection_queue_workbook,
        )
        df = self.iso.get_interconnection_queue()

        assert df["Status"].value_counts().to_dict() == {
            "Active": 3,
            "Withdrawn": 2,
            "Completed": 1,
        }
        # Blank padding rows are dropped
        assert df["Queue ID"].notna().all()
        assert df["Interconnection Location"].notna().all()

        # The cluster withdrawn sheet's header sits below a title row
        cluster = df.loc[df["Queue ID"] == "C24-001"].iloc[0]
        assert cluster["Status"] == "Withdrawn"
        assert cluster["Project Name"] == "Vineyard East"
        assert cluster["Interconnecting Entity"] == "Vineyard LLC"
        assert cluster["Interconnection Location"] == "Ruland Rd 345kV"
        assert cluster["Transmission Owner"] == "NYPA"
        assert cluster["Generation Type"] == "Wind"
        assert cluster["Capacity (MW)"] == 1187
        assert cluster["Withdrawn Date"] == pd.Timestamp("2025-01-31")
        assert cluster["Last Updated Date"] == pd.Timestamp("2025-01-31")

        # The withdrawn project left on the active sheet is only returned once
        assert (df["Queue ID"] == "C24-001").sum() == 1
        # Phases sharing a queue position are separate projects
        phases = df.loc[df["Queue ID"] == "0127A"].set_index("Project Name")["Status"]
        assert phases.to_dict() == {
            "Torne Phase 1": "Withdrawn",
            "Torne Phase 2": "Active",
        }

    def test_get_interconnection_queue(self):
        with serve_nyiso_document("NYISO-Interconnection-Queue.xlsx"):
            df = self.iso.get_interconnection_queue()
            assert not df.empty
            assert set(_interconnection_columns).issubset(df.columns)
            # There are a few missing values, but a small percentage
            assert df["Interconnection Location"].isna().sum() < 0.01 * df.shape[0]

    """get_loads"""

    def test_get_loads(self):
        with nyiso_vcr.use_cassette(
            "test_get_loads.yaml",
        ):
            df = self.iso.get_loads()
            columns = [
                "Load Name",
                "PTID",
                "Subzone",
                "Zone",
            ]
            assert set(df.columns) == set(columns)
            assert df.shape[0] >= 0

    """get_status"""

    @pytest.mark.skip("Not Supported")
    def test_get_status_latest(self):
        super().test_get_status_latest()

    @pytest.mark.parametrize(
        "date",
        ["20220609"],
    )
    def test_get_status_historical_status(self, date):
        with nyiso_vcr.use_cassette(
            f"test_get_status_historical_status_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            status = self.iso.get_status(date)
            self._check_status(status)

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2022-05-31", "2022-06-02"),
        ],
    )
    def test_get_status_historical_status_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_status_historical_status_range_{start}_{end}.yaml",
        ):
            status = self.iso.get_status(start=start, end=end)
            self._check_status(status)

    def test_get_storage_historical(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_historical()

    def test_get_storage_today(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_today()

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_status_edt_to_est(self, date):
        # number of rows hardcoded based on when this test was written. should stay same
        with nyiso_vcr.use_cassette(
            f"test_status_edt_to_est_{date}.yaml",
        ):
            df = self.iso.get_status(date=date)
            assert df.shape[0] >= 1

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_fuel_mix_edt_to_est(self, date):
        with nyiso_vcr.use_cassette(
            f"test_fuel_mix_edt_to_est_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_fuel_mix(date=date)
            assert df.shape[0] >= 307

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_load_forecast_edt_to_est(self, date):
        with nyiso_vcr.use_cassette(
            f"test_load_forecast_edt_to_est_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast(date=date)
            assert df.shape[0] >= 145

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_lmp_rt_5_min_edt_to_est(self, date):
        with nyiso_vcr.use_cassette(
            f"test_lmp_rt_5_min_edt_to_est_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp(date=date, market=Markets.REAL_TIME_5_MIN)
            assert df.shape[0] >= 4605

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_lmp_da_edt_to_est(self, date):
        with nyiso_vcr.use_cassette(
            f"test_lmp_da_edt_to_est_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp(date=date, market=Markets.DAY_AHEAD_HOURLY)
            assert df.shape[0] >= 375

    @pytest.mark.parametrize(
        "date",
        ["Nov 7, 2021"],
    )
    def test_load_edt_to_est(self, date):
        with nyiso_vcr.use_cassette(
            f"test_load_edt_to_est_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load(date=date)
            assert df.shape[0] >= 307

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_status_est_to_edt(self, date):
        # number of rows hardcoded based on when this test was written. should stay same
        with nyiso_vcr.use_cassette(
            f"test_status_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_status(date=date)
            assert df.shape[0] >= 5

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_lmp_rt_5_min_est_to_edt(self, date):
        with nyiso_vcr.use_cassette(
            f"test_lmp_rt_5_min_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp(date=date, market=Markets.REAL_TIME_5_MIN)
            assert df.shape[0] >= 4215

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_lmp_da_est_to_edt(self, date):
        with nyiso_vcr.use_cassette(
            f"test_lmp_da_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp(date=date, market=Markets.DAY_AHEAD_HOURLY)
            assert df.shape[0] >= 345

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_load_forecast_est_to_edt(self, date):
        with nyiso_vcr.use_cassette(
            f"test_load_forecast_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast(date=date)
            assert df.shape[0] >= 143

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_fuel_mix_est_to_edt(self, date):
        with nyiso_vcr.use_cassette(
            f"test_fuel_mix_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_fuel_mix(date=date)
            assert df.shape[0] >= 281

    @pytest.mark.parametrize(
        "date",
        ["March 14, 2021"],
    )
    def test_load_est_to_edt(self, date):
        with nyiso_vcr.use_cassette(
            f"test_load_est_to_edt_{pd.Timestamp(date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load(date=date)
            assert df.shape[0] >= 281

    """get_btm_solar"""

    def test_get_btm_solar(self):
        # published ~8 hours after finish of previous day
        two_days_ago = pd.Timestamp.now(tz="US/Eastern").date() - pd.Timedelta(days=2)

        with nyiso_vcr.use_cassette(
            f"test_get_btm_solar_{two_days_ago}.yaml",
        ):
            df = self.iso.get_btm_solar(
                date=two_days_ago,
                verbose=True,
            )

            columns = [
                "Time",
                "Interval Start",
                "Interval End",
                "SYSTEM",
                "CAPITL",
                "CENTRL",
                "DUNWOD",
                "GENESE",
                "HUD VL",
                "LONGIL",
                "MHK VL",
                "MILLWD",
                "N.Y.C.",
                "NORTH",
                "WEST",
            ]

            assert df.columns.tolist() == columns
            assert df.shape[0] >= 0

    def test_get_btm_installed_capacity(self):
        two_days_ago = pd.Timestamp.now(tz="US/Eastern").date() - pd.Timedelta(days=2)

        with nyiso_vcr.use_cassette(
            f"test_get_btm_installed_capacity_{two_days_ago}.yaml",
        ):
            df = self.iso.get_btm_installed_capacity(
                date=two_days_ago,
                verbose=True,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "MW",
        ]
        assert not df.empty
        assert df["Interval Start"].dt.normalize().nunique() == 1
        assert df["Zone"].nunique() > 1

    @pytest.mark.parametrize(
        "date, end",
        [
            ("2023-08-15", "2023-08-16"),
        ],
    )
    def test_get_btm_installed_capacity_historical_date_range(self, date, end):
        with nyiso_vcr.use_cassette(
            f"test_get_btm_installed_capacity_historical_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_btm_installed_capacity(
                start=date,
                end=end,
                verbose=True,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "MW",
        ]
        assert not df.empty

    @pytest.mark.parametrize(
        "date, end",
        [
            ("2023-04-30", "2023-05-02"),
        ],
    )
    def test_get_btm_solar_historical_date_range(self, date, end):
        with nyiso_vcr.use_cassette(
            f"test_get_btm_solar_historical_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_btm_solar(
                start=date,
                end=end,
                verbose=True,
            )
            assert df["Time"].dt.date.nunique() == 3

    # December 21, 2025 is only on mis.nyiso.com
    def test_get_btm_installed_capacity_across_oasis_postings_switch(self):
        with nyiso_vcr.use_cassette(
            "test_get_btm_installed_capacity_across_oasis_postings_switch_2025-12-21_2025-12-23.yaml",
        ):
            df = self.iso.get_btm_installed_capacity(
                start="2025-12-21",
                end="2025-12-23",
            )

        assert df["Interval Start"].dt.strftime("%Y-%m-%d").unique().tolist() == [
            "2025-12-21",
            "2025-12-22",
        ]

    def test_get_btm_solar_across_oasis_postings_switch(self):
        with nyiso_vcr.use_cassette(
            "test_get_btm_solar_across_oasis_postings_switch_2025-12-21_2025-12-22.yaml",
        ):
            df = self.iso.get_btm_solar(start="2025-12-21", end="2025-12-22")

        assert df["Interval Start"].dt.strftime("%Y-%m-%d").unique().tolist() == [
            "2025-12-21",
            "2025-12-22",
        ]

    def test_get_btm_installed_capacity_not_posted(self):
        with nyiso_vcr.use_cassette(
            "test_get_btm_installed_capacity_not_posted_2099-01-01.yaml",
        ):
            with pytest.raises(NoDataFoundException):
                self.iso.get_btm_installed_capacity(date="2099-01-01")

    """get_btm_solar_forecast"""

    def _check_btm_solar_forecast(self, df: pd.DataFrame):
        expected_columns = [
            "Time",
            "Interval Start",
            "Interval End",
            "Publish Time",
            "SYSTEM",
            "CAPITL",
            "CENTRL",
            "DUNWOD",
            "GENESE",
            "HUD VL",
            "LONGIL",
            "MHK VL",
            "MILLWD",
            "N.Y.C.",
            "NORTH",
            "WEST",
        ]
        assert df.columns.tolist() == expected_columns
        assert df.shape[0] >= 0

        assert (
            df["Publish Time"]
            == df["Interval Start"].dt.floor("D")
            - pd.DateOffset(days=1)
            + pd.Timedelta(hours=7, minutes=55)
        ).all()

    def test_get_btm_solar_forecast_today(self):
        with nyiso_vcr.use_cassette(
            "test_get_btm_solar_forecast_today.yaml",
        ):
            df = self.iso.get_btm_solar_forecast(
                date="today",
                verbose=True,
            )

        self._check_btm_solar_forecast(df)

    @pytest.mark.parametrize(
        "date, end",
        [
            ("2023-04-30", "2023-05-02"),
        ],
    )
    def test_get_btm_solar_forecast_historical_date_range(self, date, end):
        with nyiso_vcr.use_cassette(
            f"test_get_btm_solar_forecast_historical_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_btm_solar_forecast(
                start=date,
                end=end,
                verbose=True,
            )
            assert df["Time"].dt.date.nunique() == 3

        self._check_btm_solar_forecast(df)

    """get_load_forecast"""

    def test_get_load_forecast_today(self):
        with nyiso_vcr.use_cassette(
            "test_load_forecast_today.yaml",
        ):
            forecast = self.iso.get_load_forecast("today")
            self._check_forecast(
                forecast,
                expected_columns=[
                    "Time",
                    "Interval Start",
                    "Interval End",
                    "Forecast Time",
                    "Load Forecast",
                ],
            )

    def test_load_forecast_across_oasis_postings_switch(self):
        with nyiso_vcr.use_cassette(
            "test_load_forecast_across_oasis_postings_switch_2026-10-11_2026-10-12.yaml",
        ):
            forecast = self.iso.get_load_forecast(start="2026-10-11", end="2026-10-12")

        first_interval_by_forecast_time = forecast.groupby("Forecast Time")[
            "Interval Start"
        ].min()
        assert first_interval_by_forecast_time.dt.strftime(
            "%Y-%m-%d",
        ).tolist() == ["2026-10-11", "2026-10-12"]
        # The last mis.nyiso.com file keeps its mis.nyiso.com timestamp
        assert first_interval_by_forecast_time.index[0] == pd.Timestamp(
            "2026-10-10 07:10:02",
            tz="US/Eastern",
        )
        assert first_interval_by_forecast_time.index[1] == pd.Timestamp(
            "2026-10-11 07:00:11",
            tz="US/Eastern",
        )

    """get_zonal_load_forecast"""

    def test_zonal_load_forecast_today(self):
        with nyiso_vcr.use_cassette(
            "test_zonal_load_forecast_today.yaml",
        ):
            df = self.iso.get_zonal_load_forecast("today")

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "NYISO",
                "Capitl",
                "Centrl",
                "Dunwod",
                "Genese",
                "Hud Vl",
                "Longil",
                "Mhk Vl",
                "Millwd",
                "N.Y.C.",
                "North",
                "West",
            ]

            assert df["Publish Time"].nunique() == 1
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert (
                (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=60)
            ).all()

    def test_zonal_load_forecast_historical_date_range(self):
        end = self.local_start_of_today() - pd.DateOffset(days=14)
        date = end - pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_zonal_load_forecast_historical_date_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_zonal_load_forecast(
                start=date,
                end=end,
            )

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "NYISO",
                "Capitl",
                "Centrl",
                "Dunwod",
                "Genese",
                "Hud Vl",
                "Longil",
                "Mhk Vl",
                "Millwd",
                "N.Y.C.",
                "North",
                "West",
            ]

            assert df["Publish Time"].nunique() == 2
            assert df["Interval Start"].min() == self.local_start_of_day(date.date())
            assert (
                (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=60)
            ).all()

    def test_get_transmission_outage_schedules(self: "TestNYISO") -> None:
        csv = (
            b"PTID,Outage ID,Equipment Name,Equipment Type,Date Out,Time Out,"
            b"Date In,Time In,Called In,Status,Status Date,Message,ARR\n"
            b"123,26-00001-1,Unit A,LINE,03/08/2026,02:30,11/01/2026,01:30,"
            b"Owner,EXTENDED,06-25-2026 13:42,,09\n"
            b"456,26-00001-2,Unit B,LINE,01/02/2026,00:01,01/02/2026,23:59,"
            b"Owner,,,,\n"
        )
        with patch("gridstatus.nyiso.requests.get") as get:
            get.return_value.content = csv
            get.return_value.headers = {
                "Last-Modified": "Mon, 30 Nov 2026 05:15:36 GMT",
            }
            df = self.iso.get_transmission_outage_schedules()
        get.assert_called_once_with(
            "https://mis.nyiso.com/public/csv/os/outage-schedule.csv",
            timeout=30,
        )

        assert df.columns.tolist() == [
            "Publish Time",
            "Interval Start",
            "Interval End",
            "PTID",
            "Outage ID",
            "Equipment Name",
            "Equipment Type",
            "Called In",
            "Status",
            "Status Date",
            "Message",
            "ARR",
        ]
        assert df["Publish Time"].eq(pd.Timestamp("2026-11-30 05:15:36Z")).all()
        assert df["PTID"].tolist() == [123, 456]
        row = df.iloc[0]
        assert row["Interval Start"] == pd.Timestamp("2026-03-08 03:00-04:00")
        assert row["Interval End"] == pd.Timestamp("2026-11-01 01:30-04:00")
        assert row["Status Date"] == pd.Timestamp("2026-06-25 13:42-04:00")
        assert row["ARR"] == "09"
        assert df.iloc[1]["Interval Start"] == pd.Timestamp("2026-01-02 00:01-05:00")
        assert df.iloc[1][["Status", "Status Date", "Message", "ARR"]].isna().all()

    @pytest.mark.parametrize(
        ("method", "day", "path", "csv", "expected_intervals"),
        [
            (
                "get_transmission_outages_real_time_scheduled",
                "2005-02-01",
                "RT_SCHEDULED_OUTAGES/CSV/2005/02/01/SCLineOutages-20050201.csv",
                (
                    b"Timestamp,PTID,Equipment Name,Scheduled Out Date/Time,Scheduled In Date/Time\n"
                    b"02/01/2005 00:00:00,101,Line A,01/31/2005 21:00:00,02/01/2005 09:00:00\n"
                ),
                ["Interval Start", "Interval End"],
            ),
            (
                "get_transmission_outages_real_time_actual",
                "2008-11-01",
                "RT_ACTUAL_OUTAGE/CSV/2008/11/01/RTLineOutages-20081101.csv",
                (
                    b"Timestamp,PTID,Equipment Name, Outage Date/Time \n"
                    b"11/01/2008 00:00:00,101,Line A,10/31/2008 21:00:00\n"
                ),
                ["Interval Start"],
            ),
        ],
    )
    def test_real_time_transmission_outage_archive(
        self: "TestNYISO",
        method: str,
        day: str,
        path: str,
        csv: bytes,
        expected_intervals: list[str],
    ) -> None:
        start = pd.Timestamp(day, tz=self.iso.default_timezone)
        with patch("gridstatus.nyiso.requests.get") as get:
            get.return_value.content = csv
            df = getattr(self.iso, method)(
                date=(start, start + pd.DateOffset(days=1)),
                error="raise",
            )
        get.assert_called_once_with(
            f"https://oasis-postings.prod.nysdi.com/{path}",
            timeout=30,
        )
        assert df.columns.tolist() == [
            "Publish Time",
            *expected_intervals,
            "PTID",
            "Equipment Name",
        ]
        assert df["Publish Time"].tolist() == [start]
        assert df["Interval Start"].tolist() == [start - pd.Timedelta(hours=3)]
        if "Interval End" in expected_intervals:
            assert df["Interval End"].tolist() == [start + pd.Timedelta(hours=9)]
        assert df["PTID"].tolist() == [101]

    @pytest.mark.parametrize(
        ("day", "extension", "contents"),
        [
            (
                "2001-12-23",
                "txt",
                (
                    "2001-DEC-22 09:00  2001-DEC-23 00:00  2001-DEC-23 23:00\n"
                    "0\n101  Line A  2001-DEC-23 08:00  2001-DEC-23 09:00  LINE\n0\n"
                ),
            ),
            (
                "2024-10-01",
                "csv",
                (
                    "Timestamp,PTID,Equipment Name,Scheduled Out Date/Time,Scheduled In Date/Time\n"
                    "10/01/2024 00:00:00,101,Line A,10/1/2024 8:00,10/01/2024 09:00:00\n"
                ),
            ),
        ],
    )
    def test_day_ahead_transmission_outage_archive(
        self: "TestNYISO",
        day: str,
        extension: str,
        contents: str,
    ) -> None:
        market_day = pd.Timestamp(day, tz=self.iso.default_timezone)
        published = market_day - pd.Timedelta(hours=15)
        member = ZipInfo(
            f"{market_day:%Y%m%d}outSched.{extension}",
            published.timetuple()[:6],
        )
        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr(member, contents)

        with patch("gridstatus.nyiso.requests.get") as get:
            get.return_value.content = buffer.getvalue()
            df = self.iso.get_transmission_outages_day_ahead_scheduled(day)
        get.assert_called_once_with(
            f"https://mis.nyiso.com/public/{extension}/outSched/{market_day:%Y%m}01outSched_{extension}.zip",
            timeout=30,
        )
        assert df.to_dict("records") == [
            {
                "Market Date": market_day.date(),
                "Publish Time": published,
                "PTID": 101,
                "Equipment Name": "Line A",
                "Interval Start": market_day + pd.Timedelta(hours=8),
                "Interval End": market_day + pd.Timedelta(hours=9),
            },
        ]

    @pytest.mark.parametrize(
        "modified",
        ["Thu, 24 Sep 2026 13:38:36 GMT", "Sat, 26 Sep 2026 13:38:36 GMT"],
    )
    def test_transmission_outage_day_ahead_missing_zip_member(
        self: "TestNYISO",
        modified: str,
    ) -> None:
        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("20260901outSched.csv", "")
        monthly = Mock(status_code=200, content=buffer.getvalue())
        daily = Mock(
            status_code=200,
            content=(
                b"Timestamp,PTID,Equipment Name,Scheduled Out Date/Time,Scheduled In Date/Time\n"
                b"09/25/2026 00:00:00,101,Line A,09/25/2026 08:00:00,09/25/2026 09:00:00\n"
            ),
            headers={"Last-Modified": modified},
        )
        with patch(
            "gridstatus.nyiso.requests.get",
            side_effect=[monthly, daily],
        ) as get:
            df = self.iso.get_transmission_outages_day_ahead_scheduled(
                "2026-09-25",
                archive=True,
            )
        assert get.call_args.args == (
            "https://oasis-postings.prod.nysdi.com/DAM_SCHEDULED_OUTAGES/CSV/2026/09/25/outSched-20260925.csv",
        )
        assert df["Publish Time"].tolist() == [pd.Timestamp(modified)]

    @pytest.mark.parametrize("jitter_seconds", [0, 1])
    def test_transmission_outage_scheduled_repeated_hour(
        self: "TestNYISO",
        jitter_seconds: int,
    ) -> None:
        postings = pd.date_range(
            "2026-11-01 00:30",
            periods=5,
            freq="30min",
            tz=self.iso.default_timezone,
        )
        # The clock can fall back between postings without repeating an exact wall timestamp.
        postings = postings[:3].append(
            postings[3:] + pd.Timedelta(seconds=jitter_seconds),
        )
        csv = (
            "Timestamp,PTID,Equipment Name,Scheduled Out Date/Time,Scheduled In Date/Time\n"
            + "".join(
                f"{stamp:%m/%d/%Y %H:%M:%S},{ptid},Line A,10/31/2026 20:00:00,11/02/2026 09:00:00\n"
                for stamp in postings
                for ptid in (101, 102)
            )
        )
        with patch("gridstatus.nyiso.requests.get") as get:
            get.return_value.content = csv.encode()
            df = self.iso.get_transmission_outages_real_time_scheduled("2026-11-01")
        assert df["Publish Time"].tolist() == postings.repeat(2).tolist()

    def test_transmission_outage_scheduled_before_ptids(self: "TestNYISO") -> None:
        with pytest.raises(NoDataFoundException, match="2005-02-01"):
            self.iso.get_transmission_outages_real_time_scheduled("2005-01-31")

    """get_generation_outages_forecast"""

    def test_get_generation_outages_forecast(self):
        with nyiso_vcr.use_cassette("test_get_generation_outages_forecast.yaml"):
            df = self.iso.get_generation_outages_forecast("latest")

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Generation Outage",
        ]
        assert df["Publish Time"].nunique() == 1
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(days=1)
        ).all()
        assert len(df) > 0

    """get_zonal_load_hourly"""

    def test_get_zonal_load_hourly_today(self):
        with nyiso_vcr.use_cassette("test_get_zonal_load_hourly_today.yaml"):
            with self.travel_to_yesterday(hours=12):
                df = self.iso.get_zonal_load_hourly("today")
                today = self.local_start_of_today()

        assert (df["Interval Start"].dt.date == today.date()).all()
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "PTID",
            "Load",
        ]
        assert df["Zone"].nunique() == 11
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    def test_get_zonal_load_hourly_historical_date_range(self):
        end = self.local_start_of_today() - pd.DateOffset(days=14)
        date = end - pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_zonal_load_hourly_historical_date_range_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_zonal_load_hourly(
                start=date,
                end=end,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "PTID",
            "Load",
        ]
        assert df["Interval Start"].min() == self.local_start_of_day(date.date())
        assert df["Zone"].nunique() == 11

    """get_interface_limits_and_flows_5_min"""

    def test_get_interface_limits_and_flows_5_min_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=10)
        end = start + pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_interface_limits_and_flows_5_min_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_interface_limits_and_flows_5_min(
                start=start,
                end=end,
            )

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Interface Name",
                "Point ID",
                "Flow MW",
                "Positive Limit MW",
                "Negative Limit MW",
            ]

            assert df["Interval Start"].min() == start
            # NYISO is inclusive of the end date
            assert df["Interval End"].max() == end + pd.DateOffset(days=1)

    def test_get_interface_limits_and_flows_dst_end(self):
        start = self.local_start_of_day("2024-11-03")
        end = start + pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_interface_limits_and_flows_dst_end_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_interface_limits_and_flows_5_min(
                start=start,
                end=end,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Interface Name",
            "Point ID",
            "Flow MW",
            "Positive Limit MW",
            "Negative Limit MW",
        ]

        assert df["Interval Start"].min() == start
        # NYISO is inclusive of the end date
        assert df["Interval End"].max() == end + pd.DateOffset(days=1)

    def test_get_interface_limits_and_flows_dst_start(self):
        start = self.local_start_of_day("2024-03-10")
        end = start + pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_interface_limits_and_flows_dst_start_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_interface_limits_and_flows_5_min(
                start=start,
                end=end,
            )

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Interface Name",
            "Point ID",
            "Flow MW",
            "Positive Limit MW",
            "Negative Limit MW",
        ]

        assert df["Interval Start"].min() == start
        # NYISO is inclusive of the end date
        assert df["Interval End"].max() == end + pd.DateOffset(days=1)

    """get_lake_erie_circulation_real_time"""

    def test_get_lake_erie_circulation_real_time_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=30)
        end = start + pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_lake_erie_circulation_real_time_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lake_erie_circulation_real_time(
                start=start,
                end=end,
            )
        assert df.columns.tolist() == ["Time", "MW"]
        assert df["Time"].min() == start
        # NYISO is inclusive of the end date
        assert df["Time"].max() == self.local_start_of_day(
            end.date(),
        ) + pd.DateOffset(days=1, minutes=-5)

    """get_lake_erie_circulation_day_ahead"""

    def test_get_lake_erie_circulation_day_ahead_historical_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=60)
        end = start + pd.DateOffset(days=1)

        with nyiso_vcr.use_cassette(
            f"test_get_lake_erie_circulation_day_ahead_historical_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lake_erie_circulation_day_ahead(
                start=start,
                end=end,
            )

        assert df.columns.tolist() == ["Time", "MW"]
        assert df["Time"].min() == start
        # NYISO is inclusive of the end date
        assert df["Time"].max() == self.local_start_of_day(
            end.date(),
        ) + pd.DateOffset(days=1, minutes=-60)

    @staticmethod
    def _check_status(df):
        assert set(df.columns) == {"Time", "Status", "Notes"}

    def _check_as_prices(
        self,
        df: pd.DataFrame,
        rt_or_dam: Literal["rt", "dam"],
        start: pd.Timestamp | None = None,
        end: pd.Timestamp | None = None,
    ):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "10 Min Spin Reserves",
            "10 Min Non-Spin Reserves",
            "30 Min Reserves",
            "Regulation Capacity",
        ]

        assert df.shape[0] >= 0
        assert (
            df["Interval End"] - df["Interval Start"]
            == pd.Timedelta(minutes=60 if rt_or_dam == "dam" else 5)
        ).all()

        if start is not None:
            assert df["Interval Start"].min().round("5min") >= pd.Timestamp(
                start,
                tz=self.iso.default_timezone,
            )

        if end is not None:
            assert df["Interval End"].max() <= pd.Timestamp(
                end,
                tz=self.iso.default_timezone,
            ) + pd.Timedelta(days=1)

    """get_as_prices_day_ahead_hourly"""

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2023-04-01", "2023-04-02"),
        ],
    )
    def test_get_as_prices_day_ahead_hourly_historical_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_as_prices_day_ahead_hourly_historical_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_as_prices_day_ahead_hourly(start=start, end=end)
            self._check_as_prices(
                df,
                rt_or_dam="dam",
                start=start,
                end=end,
            )

    # March 28, 2026 is only on mis.nyiso.com
    def test_get_as_prices_day_ahead_hourly_across_oasis_postings_switch(self):
        with nyiso_vcr.use_cassette(
            "test_get_as_prices_day_ahead_hourly_across_oasis_postings_switch_2026-03-28_2026-03-30.yaml",
        ):
            df = self.iso.get_as_prices_day_ahead_hourly(
                start="2026-03-28",
                end="2026-03-30",
            )

        assert df["Interval Start"].dt.strftime("%Y-%m-%d").unique().tolist() == [
            "2026-03-28",
            "2026-03-29",
        ]

    """get_as_prices_real_time_5_min"""

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2023-04-01", "2023-04-02"),
        ],
    )
    def test_get_as_prices_real_time_5_min_historical_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_as_prices_real_time_5_min_historical_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_as_prices_real_time_5_min(start=start, end=end)
            self._check_as_prices(df, rt_or_dam="rt", start=start, end=end)

    """get_limiting_constraints_real_time"""

    def _check_limiting_constraints(
        self,
        df: pd.DataFrame,
        expected_duration_minutes: int,
    ):
        if df.empty:
            pytest.skip("No limiting constraints data available for requested period")
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Limiting Facility",
            "Facility PTID",
            "Contingency",
            "Constraint Cost",
        ]
        expected_delta = pd.Timedelta(minutes=expected_duration_minutes)
        assert (df["Interval End"] - df["Interval Start"] == expected_delta).all()
        assert df["Constraint Cost"].dtype.kind in {"i", "f"}

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2025-03-09", "2025-03-10"),
            ("2025-11-02", "2025-11-03"),
        ],
    )
    def test_get_limiting_constraints_real_time_historical_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_limiting_constraints_real_time_historical_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_limiting_constraints_real_time(start=start, end=end)
        self._check_limiting_constraints(df, expected_duration_minutes=5)
        assert df["Interval Start"].dt.tz is not None
        # Each daily file holds stamps 00:00 through 23:55, which are interval ends
        assert df["Interval End"].dt.date.min() >= pd.Timestamp(start).date()
        assert df["Interval End"].dt.date.max() <= (
            pd.Timestamp(end).date() + pd.Timedelta(days=1)
        )

    def test_limiting_constraints_real_time_time_stamp_is_interval_end(self):
        # A row from the 2026-09-01 file. NYISO stamps real-time constraints at
        # interval end, the same as the real-time LBMP file.
        raw = pd.DataFrame(
            {
                "Time Stamp": ["09/01/2026 00:00:00"],
                "Time Zone": ["EDT"],
                "Limiting Facility": ["HILLSIDE 230 E.TWANDA 230 1"],
                "Facility PTID": [25014],
                "Contingency": ["HOPATCON-LACKAWAN_500_5063"],
                "Constraint Cost($)": [-45.61],
            },
        )
        df = self.iso._handle_time(
            raw,
            gridstatus.nyiso.LIMITING_CONSTRAINTS_REAL_TIME_DATASET,
            groupby="Limiting Facility",
        )
        assert df["Interval Start"].iloc[0] == pd.Timestamp(
            "2026-08-31 23:55",
            tz=self.iso.default_timezone,
        )
        assert df["Interval End"].iloc[0] == pd.Timestamp(
            "2026-09-01 00:00",
            tz=self.iso.default_timezone,
        )

    @pytest.mark.parametrize(
        "start,end",
        [
            ("2025-03-09", "2025-03-10"),
            ("2025-11-02", "2025-11-03"),
        ],
    )
    def test_get_limiting_constraints_day_ahead_historical_range(self, start, end):
        with nyiso_vcr.use_cassette(
            f"test_get_limiting_constraints_day_ahead_historical_range_{start}_{end}.yaml",
        ):
            df = self.iso.get_limiting_constraints_day_ahead(start=start, end=end)
        self._check_limiting_constraints(df, expected_duration_minutes=60)
        assert df["Interval Start"].dt.tz is not None
        assert df["Interval Start"].dt.date.min() >= pd.Timestamp(start).date()
        assert df["Interval End"].dt.date.max() <= (
            pd.Timestamp(end).date() + pd.Timedelta(days=1)
        )

    """get_area_control_error"""

    expected_area_control_error_cols = [
        "Time",
        "Area Control Error",
    ]

    def test_get_area_control_error(self):
        date = "2025-06-01"
        with nyiso_vcr.use_cassette(
            f"test_get_area_control_error_{date}.yaml",
        ):
            df = self.iso.get_area_control_error(date=date)

        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_area_control_error_cols
        assert df["Area Control Error"].dtype in [np.float64, np.int64]
        assert df["Time"].dt.tz is not None
        assert df["Time"].min() >= pd.Timestamp(date, tz=self.iso.default_timezone)
        assert df["Time"].max() < pd.Timestamp(
            "2025-07-01",
            tz=self.iso.default_timezone,
        )

    def test_get_area_control_error_date_range(self):
        start = "2025-06-05"
        end = "2025-06-07"
        with nyiso_vcr.use_cassette(
            f"test_get_area_control_error_{start}_{end}.yaml",
        ):
            df = self.iso.get_area_control_error(date=start, end=end)

        assert df.columns.tolist() == self.expected_area_control_error_cols
        assert df["Time"].min() >= pd.Timestamp(start, tz=self.iso.default_timezone)
        assert df["Time"].max() < pd.Timestamp(end, tz=self.iso.default_timezone)

    def test_get_area_control_error_range_across_months(self):
        # A range spanning two months exercises the MONTH_START decorator
        # splitting into two per-month archive downloads.
        start = "2025-05-31"
        end = "2025-06-02"
        with nyiso_vcr.use_cassette(
            f"test_get_area_control_error_{start}_{end}.yaml",
        ):
            df = self.iso.get_area_control_error(date=start, end=end)

        assert df.columns.tolist() == self.expected_area_control_error_cols
        # Data from both months is present and ordered.
        assert df["Time"].min() >= pd.Timestamp(start, tz=self.iso.default_timezone)
        assert df["Time"].max() < pd.Timestamp(end, tz=self.iso.default_timezone)
        assert set(df["Time"].dt.month.unique()) == {5, 6}
        assert df["Time"].is_monotonic_increasing

    def test_get_area_control_error_across_oasis_postings_switch(self):
        # August 2026 comes from mis.nyiso.com and September 2026 from oasis-postings
        start = "2026-08-31"
        end = "2026-09-02"
        with nyiso_vcr.use_cassette(
            f"test_get_area_control_error_{start}_{end}.yaml",
        ):
            df = self.iso.get_area_control_error(date=start, end=end)

        assert df.columns.tolist() == self.expected_area_control_error_cols
        assert set(df["Time"].dt.month.unique()) == {8, 9}
        assert df["Time"].is_monotonic_increasing

    def test_get_area_control_error_dst_fall_back(self):
        # November 2025 contains the DST fall-back (Nov 2, 02:00 -> 01:00). The
        # EDT/EST suffix in the source must resolve the ambiguous 1am hour.
        date = "2025-11-01"
        with nyiso_vcr.use_cassette(
            f"test_get_area_control_error_{date}.yaml",
        ):
            df = self.iso.get_area_control_error(date=date)

        assert df.columns.tolist() == self.expected_area_control_error_cols
        assert df["Time"].dt.tz is not None
        # The repeated 1am hour should carry both UTC offsets (EDT then EST).
        repeat = df[
            (df["Time"] >= pd.Timestamp("2025-11-02 00:59", tz="US/Eastern"))
            & (df["Time"] <= pd.Timestamp("2025-11-02 02:01", tz="US/Eastern"))
        ]
        assert repeat["Time"].apply(lambda t: t.utcoffset()).nunique() == 2
