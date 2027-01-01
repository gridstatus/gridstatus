import datetime
import io
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from unittest import mock
from zipfile import ZipFile

import pandas as pd
import pytest
import requests

from gridstatus.base import Markets, NoDataFoundException, NotSupported
from gridstatus.ercot import ELECTRICAL_BUS_LOCATION_TYPE
from gridstatus.ercot_60d_utils import (
    DAM_AS_ONLY_AWARDS_KEY,
    DAM_AS_ONLY_OFFERS_KEY,
    DAM_ESR_AS_OFFERS_COLUMNS,
    DAM_ESR_AS_OFFERS_KEY,
    DAM_ESR_COLUMNS,
    DAM_ESR_KEY,
    DAM_GEN_RESOURCE_AS_OFFERS_KEY,
    DAM_GEN_RESOURCE_KEY,
    DAM_LOAD_RESOURCE_AS_OFFERS_KEY,
    DAM_LOAD_RESOURCE_KEY,
    DAM_RESOURCE_AS_OFFERS_COLUMNS,
    SCED_ESR_KEY,
    SCED_GEN_RESOURCE_KEY,
    SCED_LOAD_RESOURCE_KEY,
    SCED_SMNE_KEY,
)
from gridstatus.ercot_api.api_parser import VALID_VALUE_TYPES
from gridstatus.ercot_api.ercot_api import (
    ESR_ENDPOINT,
    HISTORICAL_DAYS_THRESHOLD,
    APITypeEnum,
    ErcotAPI,
)
from gridstatus.ercot_constants import (
    SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    SOLAR_ACTUAL_AND_FORECAST_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_COLUMNS,
)
from gridstatus.tests.base_test_iso import TestHelperMixin
from gridstatus.tests.source_specific.test_ercot import (
    TestErcot as _ErcotChecks,
)
from gridstatus.tests.source_specific.test_ercot import (
    _check_dam_as_only_awards,
    _check_dam_as_only_offers,
    check_60_day_dam_disclosure,
    check_60_day_sced_disclosure,
    check_load_forecast_by_model,
    check_load_forecast_by_weather_zone_5_min,
)
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

api_vcr = setup_vcr(
    source="ercot_api",
    record_mode=RECORD_MODE,
)

# The API allows about 30 requests a minute, so rate limit waits have to happen


class TestErcotAPI(TestHelperMixin):
    @classmethod
    def setup_class(cls):
        # https://docs.pytest.org/en/stable/how-to/xunit_setup.html
        # Runs before all tests in this class
        cls.iso = ErcotAPI(sleep_seconds=3, max_retries=5)

    @pytest.mark.parametrize(
        "method",
        [
            "get_60_day_dam_disclosure",
            "get_60_day_sced_disclosure",
            "get_aggregate_gen_summary_2_day",
            "get_aggregate_load_summary_2_day",
            "get_aggregate_output_schedule_2_day",
            "get_as_plan",
            "get_as_prices",
            "get_as_reports",
            "get_as_reports_dam",
            "get_as_reports_sced",
            "get_cop_adjustment_period_snapshot_60_day",
            "get_dam_asdc_aggregated",
            "get_hourly_resource_outage_capacity",
            "get_indicative_lmp_by_settlement_point",
            "get_lmp_by_bus",
            "get_lmp_by_bus_dam",
            "get_lmp_by_settlement_point",
            "get_load_by_forecast_zone",
            "get_load_by_weather_zone",
            "get_load_distribution_factors",
            "get_load_forecast_by_model",
            "get_load_forecast_by_weather_zone_5_min",
            "get_mcpc_dam",
            "get_mcpc_data",
            "get_shadow_prices_dam",
            "get_shadow_prices_sced",
            "get_solar_actual_and_forecast_by_geographical_region_hourly",
            "get_solar_actual_and_forecast_hourly",
            "get_spp_day_ahead_hourly",
            "get_spp_real_time_15_min",
            "get_system_load_charging_4_seconds",
            "get_wind_actual_and_forecast_by_geographical_region_hourly",
            "get_wind_actual_and_forecast_hourly",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    """utils"""

    @pytest.mark.parametrize(
        ("statuses", "expected_requests"),
        [([502, 500, 200], 3), ([503, 503, 503], 3), ([404], 1)],
    )
    def test_make_api_call_retries_server_errors(self, statuses, expected_requests):
        requests_received = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(statuses[len(requests_received)])
                self.end_headers()
                requests_received.append(self.path)
                self.wfile.write(b'{"status": "ok"}')

            def log_message(self, *args):
                pass

        iso = ErcotAPI(sleep_seconds=0.1, max_retries=2)
        with (
            HTTPServer(("127.0.0.1", 0), Handler) as server,
            mock.patch.object(iso, "headers", return_value={}),
        ):
            threading.Thread(target=server.serve_forever, daemon=True).start()
            url = f"http://127.0.0.1:{server.server_port}/"
            if statuses[-1] == 200:
                assert iso.make_api_call(url) == {"status": "ok"}
            else:
                with pytest.raises(requests.HTTPError, match=str(statuses[-1])):
                    iso.make_api_call(url)
            server.shutdown()

        assert len(requests_received) == expected_requests

    def test_make_api_call_retries_when_no_answer_arrives(self):
        requests_received = []
        answered = threading.Event()

        class AnswersTheSecondRequest(BaseHTTPRequestHandler):
            def do_GET(self):
                requests_received.append(self.path)
                if len(requests_received) == 1:
                    answered.wait(timeout=10)
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status": "ok"}')

            def log_message(self, *args):
                pass

        iso = ErcotAPI(sleep_seconds=0.1, max_retries=2)
        with (
            ThreadingHTTPServer(("127.0.0.1", 0), AnswersTheSecondRequest) as server,
            mock.patch.object(iso, "headers", return_value={}),
        ):
            threading.Thread(target=server.serve_forever, daemon=True).start()
            url = f"http://127.0.0.1:{server.server_port}/"
            assert iso.make_api_call(url, read_timeout=0.5) == {"status": "ok"}
            answered.set()
            server.shutdown()

        assert len(requests_received) == 2

    def test_handle_end_date(self):
        dst_start = self.local_start_of_day(datetime.date(2021, 3, 14))

        assert self.iso._handle_end_date(
            date=dst_start,
            end=None,
            days_to_add_if_no_end=1,
        ) == self.local_start_of_day(datetime.date(2021, 3, 15))

        assert self.iso._handle_end_date(
            date=dst_start,
            end=None,
            days_to_add_if_no_end=-1,
        ) == self.local_start_of_day(datetime.date(2021, 3, 13))

        assert self.iso._handle_end_date(
            date=dst_start,
            end=dst_start,
            days_to_add_if_no_end=1,
        ) == self.local_start_of_day(datetime.date(2021, 3, 14))

        dst_end = self.local_start_of_day(datetime.date(2021, 11, 7))

        assert self.iso._handle_end_date(
            date=dst_end,
            end=None,
            days_to_add_if_no_end=1,
        ) == self.local_start_of_day(datetime.date(2021, 11, 8))

        assert self.iso._handle_end_date(
            date=dst_end,
            end=None,
            days_to_add_if_no_end=-12,
        ) == self.local_start_of_day(datetime.date(2021, 10, 26))

        assert self.iso._handle_end_date(
            date=dst_end,
            end=dst_end,
            days_to_add_if_no_end=1,
        ) == self.local_start_of_day(datetime.date(2021, 11, 7))

        # 8 PM Central is already the next day in UTC
        assert self.iso._handle_end_date(
            date=pd.Timestamp("2025-06-01 20:00", tz=self.iso.default_timezone),
            end=None,
            days_to_add_if_no_end=1,
        ) == self.local_start_of_day(datetime.date(2025, 6, 2))

    # ERCOT posted one report in each of the two 1 AM hours of November 2, 2025, both
    # at 01:55:11 local time
    REPEATED_HOUR_PUBLISH_TIMES = [
        pd.Timestamp("2025-11-02 06:55:11", tz="UTC"),
        pd.Timestamp("2025-11-02 07:55:11", tz="UTC"),
    ]

    def _repeated_hour_reports(self, report: pd.DataFrame) -> pd.DataFrame:
        report = report.assign(postDatetime="2025-11-02T01:55:11.000")
        return pd.concat(
            [
                report.assign(_source_filename="1.20251102.015511.REPORT_csv.zip"),
                report.assign(_source_filename="2.20251102.015511.REPORT_xhr_csv.zip"),
            ],
        )

    @pytest.mark.parametrize("kind", ["wind", "solar"])
    def test_wind_and_solar_publish_times_in_repeated_hour(self, kind):
        columns = ["Interval Start", "Interval End", "Publish Time"]
        report = pd.DataFrame(
            {"DELIVERY_DATE": ["11/02/2025"], "HOUR_ENDING": [5], "DSTFlag": ["N"]},
        )

        df = getattr(self.iso, f"_handle_{kind}_actual_and_forecast_hourly")(
            self._repeated_hour_reports(report),
            columns=columns,
        )

        assert df["Publish Time"].tolist() == self.REPEATED_HOUR_PUBLISH_TIMES

    def test_get_load_forecast_by_model_publish_times_in_repeated_hour(self):
        zones = ["Coast", "East", "FarWest", "North", "NorthCentral"]
        zones += ["SouthCentral", "Southern", "West", "SystemTotal"]
        report = pd.DataFrame(
            {
                "DeliveryDate": ["11/02/2025"],
                "HourEnding": ["05:00"],
                **{zone: [1.0] for zone in zones},
                "Model": ["E"],
                "InUseFlag": ["Y"],
                "DSTFlag": ["N"],
            },
        )

        with mock.patch.object(
            self.iso,
            "get_historical_data",
            return_value=self._repeated_hour_reports(report),
        ):
            df = self.iso.get_load_forecast_by_model("2025-11-02")

        assert df["Publish Time"].tolist() == self.REPEATED_HOUR_PUBLISH_TIMES

    def test_get_hourly_resource_outage_capacity_keeps_repeated_hour_reports(self):
        report = pd.DataFrame(
            {
                "Date": ["11/02/2025"],
                "HourEnding": [5],
                "TotalResourceMW": [1],
                "TotalIRRMW": [2],
                "TotalNewEquipResourceMW": [3],
            },
        )

        with mock.patch.object(
            self.iso,
            "get_historical_data",
            return_value=self._repeated_hour_reports(report),
        ):
            df = self.iso.get_hourly_resource_outage_capacity("2025-11-02")

        assert df["Publish Time"].tolist() == self.REPEATED_HOUR_PUBLISH_TIMES
        self._check_hourly_resource_outage_capacity(df)

    def test_individually_downloaded_documents_stay_with_their_post_times(self):
        """A document the archive can't serve, which answers 400, doesn't shift or
        stop the ones after it."""
        documents = {}
        for number in [1, 3]:
            buffer = io.BytesIO()
            with ZipFile(buffer, "w") as zip_file:
                zip_file.writestr("report.csv", f"document\n{number}\n")
            documents[f"https://localhost/?download={number}"] = buffer.getvalue()

        def make_api_call(url, **kwargs):
            if url not in documents:
                raise requests.HTTPError(
                    "400 Client Error",
                    response=mock.Mock(status_code=400),
                )
            return documents[url]

        iso = ErcotAPI(sleep_seconds=0)
        links = [
            (f"https://localhost/?download={number}", f"2026-01-0{number}T00:00:00")
            for number in [1, 2, 3]
        ]
        arguments = {
            "endpoint": "/np4-33-cd/dam_as_plan",
            "start_date": pd.Timestamp("2026-01-01"),
            "end_date": pd.Timestamp("2026-01-04"),
            "bulk_download": False,
        }
        with (
            mock.patch.object(iso, "_get_historical_data_links", return_value=links),
            mock.patch.object(iso, "make_api_call", side_effect=make_api_call),
        ):
            df = iso.get_historical_data(**arguments, add_post_datetime=True)
            files = iso.get_historical_data(**arguments, read_as_csv=False)

        assert df["document"].tolist() == [1, 3]
        assert df["postDatetime"].tolist() == [
            "2026-01-01T00:00:00",
            "2026-01-03T00:00:00",
        ]
        assert [file.getvalue() for file in files] == list(documents.values())

    def test_hit_ercot_api_uses_the_same_api_for_every_page(self):
        page = {
            "_meta": {"totalPages": 2},
            "fields": [{"name": "systemDemand"}],
            "data": [[1.0]],
        }
        with mock.patch.object(
            self.iso,
            "make_api_call",
            return_value=page,
        ) as make_api_call:
            self.iso.hit_ercot_api(ESR_ENDPOINT, api=APITypeEnum.ESR_API)

        assert [call.kwargs["api"] for call in make_api_call.call_args_list] == [
            APITypeEnum.ESR_API,
            APITypeEnum.ESR_API,
        ]

    @pytest.mark.parametrize(
        "method",
        ["get_as_reports", "get_as_reports_dam", "get_as_reports_sced"],
    )
    def test_as_reports_without_archives_raise_no_data(self, method):
        with (
            mock.patch.object(self.iso, "_get_historical_data_links", return_value=[]),
            pytest.raises(NoDataFoundException),
        ):
            getattr(self.iso, method)("2025-10-01")

    def test_get_as_prices_without_data_raises_no_data(self):
        columns = ["DeliveryDate", "HourEnding", "AncillaryType", "MCPC", "DSTFlag"]
        with (
            mock.patch.object(
                self.iso,
                "hit_ercot_api",
                return_value=pd.DataFrame(columns=columns),
            ),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_as_prices(self.local_start_of_today() + pd.DateOffset(days=20))

    def test_recent_queries_without_end_ask_for_one_day(self):
        date = self.local_start_of_today() - pd.DateOffset(days=5)

        with mock.patch.object(
            self.iso,
            "hit_ercot_api",
            side_effect=NoDataFoundException,
        ) as hit_ercot_api:
            with pytest.raises(NoDataFoundException):
                self.iso.get_lmp_by_bus(date)
            with pytest.raises(NoDataFoundException):
                self.iso.get_shadow_prices_dam(date)

            with pytest.raises(NoDataFoundException):
                self.iso.get_system_load_charging_4_seconds(date)

        lmp_call, shadow_prices_call, charging_call = hit_ercot_api.call_args_list
        assert lmp_call.kwargs["SCEDTimestampTo"] == date + pd.DateOffset(days=1)
        # The API includes the last delivery date
        assert shadow_prices_call.kwargs["deliveryDateTo"].date() == date.date()
        assert charging_call.kwargs["AGCExecTimeTo"] == date + pd.DateOffset(days=1)

    @pytest.mark.parametrize(
        "method, days_until_posted",
        [
            ("get_as_prices", -1),
            ("get_dam_asdc_aggregated", -1),
            ("get_lmp_by_bus_dam", -1),
            ("get_mcpc_dam", -1),
            ("get_shadow_prices_dam", -1),
            ("get_spp_day_ahead_hourly", -1),
            ("get_load_by_forecast_zone", 1),
            ("get_load_by_weather_zone", 1),
            ("get_aggregate_gen_summary_2_day", 2),
            ("get_aggregate_load_summary_2_day", 2),
            ("get_aggregate_output_schedule_2_day", 2),
            ("get_as_reports", 2),
            ("get_as_reports_dam", 2),
            ("get_as_reports_sced", 2),
            ("get_60_day_dam_disclosure", 60),
            ("get_60_day_sced_disclosure", 60),
            ("get_cop_adjustment_period_snapshot_60_day", 60),
        ],
    )
    @pytest.mark.parametrize(
        "date, end, first_day, last_day",
        [
            ("2025-11-24 00:00", "2025-11-24 02:00", "2025-11-24", "2025-11-24"),
            ("2025-11-24 15:00", "2025-11-24 18:00", "2025-11-24", "2025-11-24"),
            ("2025-11-24 15:00", None, "2025-11-24", "2025-11-24"),
            ("2025-11-24 20:00", "2025-11-25 04:00", "2025-11-24", "2025-11-25"),
            ("2025-11-24", "2025-11-26", "2025-11-24", "2025-11-25"),
            ("2025-03-09", None, "2025-03-09", "2025-03-09"),
        ],
    )
    def test_daily_reports_are_found_for_part_of_a_day(
        self,
        method,
        days_until_posted,
        date,
        end,
        first_day,
        last_day,
    ):
        """The hour ERCOT posts a daily report has nothing to do with the hours the
        report covers, so any part of a day finds that day's report."""
        with (
            mock.patch.object(
                self.iso,
                "_get_historical_data_links",
                return_value=[],
            ) as get_links,
            pytest.raises(NoDataFoundException),
        ):
            getattr(self.iso, method)(date, end)

        call = get_links.call_args
        posted_from, posted_to = (
            call.args[1:3]
            if call.args
            else (call.kwargs["start_date"], call.kwargs["end_date"])
        )
        assert posted_from == self.local_start_of_day(
            pd.Timestamp(first_day) + pd.DateOffset(days=days_until_posted),
        )
        assert posted_to == self.local_start_of_day(
            pd.Timestamp(last_day) + pd.DateOffset(days=days_until_posted + 1),
        )

    @pytest.mark.parametrize(
        "method",
        [
            "get_lmp_by_bus",
            "get_load_by_forecast_zone",
            "get_load_by_weather_zone",
            "get_mcpc_data",
            "get_shadow_prices_sced",
        ],
    )
    def test_answer_without_rows_raises_no_data(self, method):
        answer = {
            "_meta": {"totalPages": 0},
            "fields": [{"name": "SCEDTimestamp"}, {"name": "repeatHourFlag"}],
            "data": [],
        }
        with (
            mock.patch.object(self.iso, "make_api_call", return_value=answer),
            pytest.raises(NoDataFoundException),
        ):
            getattr(self.iso, method)(self.local_start_of_today())

    @pytest.mark.parametrize("as_string", [True, False])
    def test_get_historical_data_without_end_asks_for_one_day(self, as_string):
        date = self.local_start_of_day("2026-12-24")
        with (
            mock.patch.object(
                self.iso,
                "make_api_call",
                return_value={"_meta": {"totalPages": 1}, "archives": []},
            ) as make_api_call,
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_historical_data(
                endpoint="/np4-33-cd/dam_as_plan",
                start_date="2026-12-24" if as_string else date,
            )

        api_params = make_api_call.call_args.kwargs["api_params"]
        assert api_params["postDatetimeFrom"].startswith("2026-12-24")
        assert api_params["postDatetimeTo"].startswith("2026-12-25")

    # The two 1 AM hours of November 1, 2026
    REPEATED_HOUR_RANGES = [
        ("2026-11-01 01:00-05:00", "2026-11-01 01:00-06:00", [0, 1]),
        ("2026-11-01 01:00-06:00", "2026-11-01 02:00-06:00", [2, 3]),
        ("2026-11-01 01:30-05:00", "2026-11-01 01:10-06:00", [1, 2]),
        ("2026-11-01 00:00-05:00", "2026-11-01 01:30-05:00", [0]),
        ("2026-11-01 00:00-05:00", "2026-11-02 00:00-06:00", [0, 1, 2, 3]),
    ]

    @pytest.mark.parametrize("date, end, expected", REPEATED_HOUR_RANGES)
    def test_archive_documents_posted_in_the_repeated_hour(self, date, end, expected):
        posts = [
            ("01:05:00", "REPORT_csv"),
            ("01:55:00", "REPORT_csv"),
            ("01:05:00", "REPORT_xhr_csv"),
            ("01:55:00", "REPORT_xhr_csv"),
        ]

        def make_api_call(url, api_params):
            archives = [
                {
                    "friendlyName": name,
                    "postDatetime": f"2026-11-01T{posted}.000",
                    "_links": {"endpoint": {"href": str(number)}},
                }
                for number, (posted, name) in enumerate(posts)
                if api_params["postDatetimeFrom"]
                <= f"2026-11-01T{posted}"
                <= api_params["postDatetimeTo"]
            ]
            return {"_meta": {"totalPages": 1}, "archives": archives}

        time_zone = self.iso.default_timezone
        with mock.patch.object(self.iso, "make_api_call", side_effect=make_api_call):
            links = self.iso._get_historical_data_links(
                "np4-732-cd",
                pd.Timestamp(date).tz_convert(time_zone),
                pd.Timestamp(end).tz_convert(time_zone),
            )

        assert [int(link) for link, _ in links] == expected

    def test_individual_download_that_keeps_failing_raises(self):
        def make_api_call(link, parse_json):
            if link == "times_out":
                raise RuntimeError("Error: Failed after 3 retries")
            return b"content"

        # Skipping the document would return the other one as if the range were
        # complete
        with (
            mock.patch.object(self.iso, "make_api_call", side_effect=make_api_call),
            mock.patch("gridstatus.ercot_api.ercot_api.time.sleep"),
            pytest.raises(RuntimeError, match="Failed after 3 retries"),
        ):
            self.iso._individually_download_documents(["served", "times_out"])

    @pytest.mark.parametrize("date, end, expected", REPEATED_HOUR_RANGES)
    def test_sced_runs_in_the_repeated_hour(self, date, end, expected):
        runs = pd.DataFrame(
            {
                "SCEDTimestamp": ["2026-11-01T01:05:00", "2026-11-01T01:55:00"] * 2,
                "RepeatedHourFlag": [False, False, True, True],
                "ElectricalBus": ["BUS"] * 4,
                "LMP": [0.0, 1.0, 2.0, 3.0],
            },
        )

        def hit_ercot_api(SCEDTimestampFrom, SCEDTimestampTo, **kwargs):
            wall_clock_format = "%Y-%m-%dT%H:%M:%S"
            return runs[
                runs["SCEDTimestamp"].between(
                    SCEDTimestampFrom.strftime(wall_clock_format),
                    SCEDTimestampTo.strftime(wall_clock_format),
                )
            ].copy()

        time_zone = self.iso.default_timezone
        with (
            mock.patch.object(self.iso, "_should_use_historical", return_value=False),
            mock.patch.object(self.iso, "hit_ercot_api", side_effect=hit_ercot_api),
        ):
            df = self.iso.get_lmp_by_bus(
                pd.Timestamp(date).tz_convert(time_zone),
                pd.Timestamp(end).tz_convert(time_zone),
            )

        assert df["LMP"].tolist() == expected

    """get_wind_actual_and_forecast_hourly"""

    def _check_wind_actual_and_forecast_hourly(self, df):
        assert df.columns.tolist() == WIND_ACTUAL_AND_FORECAST_COLUMNS
        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()

    @pytest.mark.integration
    @api_vcr.use_cassette("test_get_wind_actual_and_forecast_hourly_today.yaml")
    def test_get_wind_actual_and_forecast_hourly_today(self):
        # The first report of a day is published at 12:55 AM
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_wind_actual_and_forecast_hourly("today")
            today = self.local_start_of_today()

        assert df["Publish Time"].dt.date.unique().tolist() == [today.date()]

        # The data should start at the beginning of two days ago
        assert df["Interval Start"].min() == today - pd.DateOffset(days=2)

        self._check_wind_actual_and_forecast_hourly(df)

    def test_get_historical_data_only_unavailable_document(self):
        # The archive lists the post at 15:12 but can't serve it
        with (
            api_vcr.use_cassette(
                "test_get_historical_data_only_unavailable_document.yaml",
            ),
            pytest.raises(NoDataFoundException, match="can't serve any document"),
        ):
            self.iso.get_historical_data(
                endpoint="/np3-562-cd/ih_load_fcast_by_wzn",
                start_date=pd.Timestamp(
                    "2026-05-19 15:10",
                    tz=self.iso.default_timezone,
                ),
                end_date=pd.Timestamp(
                    "2026-05-19 15:14",
                    tz=self.iso.default_timezone,
                ),
            )

    @pytest.mark.integration
    @api_vcr.use_cassette(
        "test_get_wind_actual_and_forecast_hourly_date_range.yaml",
    )
    def test_get_wind_actual_and_forecast_hourly_date_range(self):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.Timedelta(hours=2)

        df = self.iso.get_wind_actual_and_forecast_hourly(date, end, verbose=True)

        self._check_wind_actual_and_forecast_hourly(df)

        assert df["Publish Time"].nunique() == 2

        assert df["Interval Start"].min() == self.local_start_of_day(
            date.date(),
        ) - pd.DateOffset(days=2)
        assert df["Interval End"].max() >= self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=7)

    """get_wind_actual_and_forecast_by_geographical_region_hourly"""

    def _check_wind_actual_and_forecast_by_geographical_region_hourly(self, df):
        assert (
            df.columns.tolist()
            == WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS
        )

        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()

    @pytest.mark.integration
    @api_vcr.use_cassette(
        "test_get_wind_actual_and_forecast_by_geographical_region_hourly_date_range.yaml",
    )
    def test_get_wind_actual_and_forecast_by_geographical_region_hourly_date_range(
        self,
    ):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.Timedelta(hours=2)

        df = self.iso.get_wind_actual_and_forecast_by_geographical_region_hourly(
            date,
            end,
            verbose=True,
        )

        self._check_wind_actual_and_forecast_by_geographical_region_hourly(df)

        assert df["Publish Time"].nunique() == 2

        assert df["Interval Start"].min() == self.local_start_of_day(
            date.date(),
        ) - pd.DateOffset(days=2)
        assert df["Interval End"].max() >= self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=7)

    """get_solar_actual_and_forecast_hourly"""

    def _check_solar_actual_and_forecast_hourly(self, df):
        assert df.columns.tolist() == SOLAR_ACTUAL_AND_FORECAST_COLUMNS

        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()

    @pytest.mark.integration
    @api_vcr.use_cassette("test_get_solar_actual_and_forecast_hourly_date_range.yaml")
    def test_get_solar_actual_and_forecast_hourly_date_range(self):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.Timedelta(hours=2)

        df = self.iso.get_solar_actual_and_forecast_hourly(date, end, verbose=True)

        self._check_solar_actual_and_forecast_hourly(df)

        assert df["Publish Time"].nunique() == 2

        assert df["Interval Start"].min() == self.local_start_of_day(
            date.date(),
        ) - pd.DateOffset(days=2)
        assert df["Interval End"].max() >= self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=7)

    """get_solar_actual_and_forecast_by_geographical_region_hourly"""

    def _check_solar_actual_and_forecast_by_geographical_region_hourly(self, df):
        assert (
            df.columns.tolist()
            == SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS
        )
        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()

    @pytest.mark.integration
    @api_vcr.use_cassette(
        "test_get_solar_actual_and_forecast_by_geographical_region_hourly_date_range.yaml",
    )
    def test_get_solar_actual_and_forecast_by_geographical_region_hourly_date_range(
        self,
    ):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.Timedelta(hours=2)

        df = self.iso.get_solar_actual_and_forecast_by_geographical_region_hourly(
            date,
            end,
            verbose=True,
        )

        self._check_solar_actual_and_forecast_by_geographical_region_hourly(df)

        assert df["Publish Time"].nunique() == 2

        assert df["Interval Start"].min() == self.local_start_of_day(
            date.date(),
        ) - pd.DateOffset(days=2)
        assert df["Interval End"].max() >= self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=7)

    """get_load_distribution_factors"""

    LOAD_DISTRIBUTION_FACTORS_COLUMNS = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Substation",
        "Load ID",
        "Distribution Factor",
        "MVAR Distribution Factor",
        "MRID Load",
    ]

    def _check_load_distribution_factors(self, df):
        assert df.columns.tolist() == self.LOAD_DISTRIBUTION_FACTORS_COLUMNS
        assert df.notna().all().all()
        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()
        assert df["Interval Start"].is_monotonic_increasing
        assert not df.duplicated(
            subset=["Publish Time", "Interval Start", "Substation", "Load ID"],
        ).any()
        assert df["Distribution Factor"].dtype == float
        assert df["MVAR Distribution Factor"].dtype == float

        # Every load has a factor for every hour
        assert df.groupby("Interval Start").size().nunique() == 1

    @pytest.mark.integration
    def test_get_load_distribution_factors_dst_end(self):
        # This report covers the seven days after it was posted, which include the
        # repeated hour on November 2, 2025
        date = self.local_start_of_day(datetime.date(2025, 10, 29))

        with api_vcr.use_cassette("test_get_load_distribution_factors_dst_end.yaml"):
            df = self.iso.get_load_distribution_factors(date, verbose=True)

        self._check_load_distribution_factors(df)

        assert df["Publish Time"].unique().tolist() == [
            pd.Timestamp("2025-10-29 14:21:33", tz=self.iso.default_timezone),
        ]
        assert df["Interval Start"].nunique() == 7 * 24 + 1
        assert df["Interval Start"].min() == self.local_start_of_day(
            datetime.date(2025, 10, 30),
        )
        assert df["Interval End"].max() == self.local_start_of_day(
            datetime.date(2025, 11, 6),
        )

    @pytest.mark.integration
    def test_get_load_distribution_factors_dst_start(self):
        # This report covers the seven days after it was posted, which include the
        # skipped hour on March 10, 2019
        date = self.local_start_of_day(datetime.date(2019, 3, 6))

        with api_vcr.use_cassette("test_get_load_distribution_factors_dst_start.yaml"):
            df = self.iso.get_load_distribution_factors(date, verbose=True)

        self._check_load_distribution_factors(df)

        assert df["Publish Time"].unique().tolist() == [
            pd.Timestamp("2019-03-06 16:27:25.133", tz=self.iso.default_timezone),
        ]
        assert df["Interval Start"].nunique() == 7 * 24 - 1
        assert df["Interval Start"].min() == self.local_start_of_day(
            datetime.date(2019, 3, 7),
        )
        assert df["Interval End"].max() == self.local_start_of_day(
            datetime.date(2019, 3, 14),
        )

    @pytest.mark.integration
    def test_get_load_distribution_factors_substation_named_na(self):
        # The first report in the current format has loads at a substation named NA
        date = pd.Timestamp("2016-12-08 16:00", tz=self.iso.default_timezone)
        end = date + pd.Timedelta(hours=1)

        with api_vcr.use_cassette(
            "test_get_load_distribution_factors_substation_named_na.yaml",
        ):
            df = self.iso.get_load_distribution_factors(date, end, verbose=True)

        self._check_load_distribution_factors(df)

        assert df["Publish Time"].unique().tolist() == [
            pd.Timestamp("2016-12-08 16:23:19.839", tz=self.iso.default_timezone),
        ]
        assert sorted(df.loc[df["Substation"] == "NA", "Load ID"].unique()) == [
            "TR1",
            "TR2",
            "TR4",
            "TR5",
        ]

    """get_load_forecast_by_model"""

    def _check_load_forecast_by_model(self, df):
        check_load_forecast_by_model(df)

    def test_get_load_forecast_by_model_date_range(self):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.Timedelta(hours=2)

        with api_vcr.use_cassette("test_get_load_forecast_by_model_date_range.yaml"):
            df = self.iso.get_load_forecast_by_model(date, end, verbose=True)

        self._check_load_forecast_by_model(df)

        # Two hours of data
        assert df["Publish Time"].nunique() == 2

        assert df["Interval Start"].min() == self.local_start_of_day(date.date())
        assert df["Interval End"].max() >= self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=7)

    """get_load_forecast_by_weather_zone_5_min"""

    def test_get_load_forecast_by_weather_zone_5_min_date_range(self):
        # Five hours is 60 files, more than one bulk download request holds
        date = pd.Timestamp("2026-03-27 00:00", tz=self.iso.default_timezone)
        end = date + pd.Timedelta(hours=5)

        with api_vcr.use_cassette(
            "test_get_load_forecast_by_weather_zone_5_min_date_range.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(
                date,
                end,
                verbose=True,
            )

        check_load_forecast_by_weather_zone_5_min(df)

        assert df["Publish Time"].nunique() == 60
        assert df["Publish Time"].min() == date + pd.Timedelta(minutes=2)
        assert df["Publish Time"].max() == end - pd.Timedelta(minutes=3)
        assert df.groupby("Publish Time").size().eq(48).all()

    def test_get_load_forecast_by_weather_zone_5_min_duplicate_archive_posts(self):
        # The archive holds the posts at 17:12 and 17:17 twice
        date = pd.Timestamp("2026-05-07 17:10", tz=self.iso.default_timezone)
        end = pd.Timestamp("2026-05-07 17:19", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            "test_get_load_forecast_by_weather_zone_5_min_duplicate_archive_posts.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(date, end)

        check_load_forecast_by_weather_zone_5_min(df)
        assert df.groupby("Publish Time").size().eq(48).all()
        assert df["Publish Time"].nunique() == 2

    def test_get_load_forecast_by_weather_zone_5_min_split_rows(self):
        # The post at 00:27 splits each model's 02:20 interval into two rows
        date = pd.Timestamp("2026-05-01 00:25", tz=self.iso.default_timezone)
        end = pd.Timestamp("2026-05-01 00:29", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            "test_get_load_forecast_by_weather_zone_5_min_split_rows.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(date, end)

        check_load_forecast_by_weather_zone_5_min(df)
        assert len(df) == 46
        assert df["Interval Start"].max() == pd.Timestamp(
            "2026-05-01 02:15",
            tz=self.iso.default_timezone,
        )

    def test_get_load_forecast_by_weather_zone_5_min_unavailable_document(self):
        # The archive can't serve the post at 15:12, and asking for it in a bulk
        # download fails the whole request
        date = pd.Timestamp("2026-05-19 15:00", tz=self.iso.default_timezone)
        end = pd.Timestamp("2026-05-19 15:30", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            "test_get_load_forecast_by_weather_zone_5_min_unavailable_document.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(date, end)

        check_load_forecast_by_weather_zone_5_min(df)
        publish_times = df["Publish Time"].dt.strftime("%H:%M").unique().tolist()
        assert "15:12" not in publish_times
        assert len(publish_times) == 5

    def test_get_load_forecast_by_weather_zone_5_min_fall_back(self):
        # ERCOT posts two files at each wall-clock time of the repeated hour
        date = pd.Timestamp("2026-11-01 00:55", tz=self.iso.default_timezone)
        end = pd.Timestamp("2026-11-01 02:05", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            "test_get_load_forecast_by_weather_zone_5_min_fall_back.yaml",
        ):
            df = self.iso.get_load_forecast_by_weather_zone_5_min(
                date,
                end,
                verbose=True,
            )

        check_load_forecast_by_weather_zone_5_min(df)

        publish_times = df["Publish Time"].drop_duplicates().sort_values()
        assert publish_times.diff().dropna().eq(pd.Timedelta(minutes=5)).all()
        assert publish_times.min() == pd.Timestamp("2026-11-01 05:57", tz="UTC")
        assert publish_times.max() == pd.Timestamp("2026-11-01 08:02", tz="UTC")

        # Each forecast starts with the interval it posts in. ERCOT leaves the
        # 02:00 interval out of the forecast posted at 02:02.
        in_repeated_hour = df["Publish Time"] < pd.Timestamp(
            "2026-11-01 08:00",
            tz="UTC",
        )
        first_interval = (
            df[in_repeated_hour].groupby("Publish Time")["Interval Start"].min()
        )
        assert (first_interval.index - first_interval).eq(pd.Timedelta(minutes=2)).all()

    """get_load_by_weather_zone"""

    LOAD_BY_WEATHER_ZONE_COLUMNS = [
        "Time",
        "Interval Start",
        "Interval End",
        "Coast",
        "East",
        "Far West",
        "North",
        "North Central",
        "South Central",
        "Southern",
        "West",
        "System Total",
    ]

    def _check_load_by_weather_zone(self, df):
        assert df.columns.tolist() == self.LOAD_BY_WEATHER_ZONE_COLUMNS
        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()
        assert df["Interval Start"].is_monotonic_increasing

    def test_get_load_by_weather_zone_historical_date_range(self):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            "test_get_load_by_weather_zone_historical_date_range.yaml",
        ):
            df = self.iso.get_load_by_weather_zone(date, end, verbose=True)

        self._check_load_by_weather_zone(df)

        assert df["Interval Start"].min() == self.local_start_of_day(date.date())
        assert df["Interval End"].max() == self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=2)

        # Every hour of 2 operating days
        assert len(df) == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

    """get_load_by_forecast_zone"""

    LOAD_BY_FORECAST_ZONE_COLUMNS = [
        "Time",
        "Interval Start",
        "Interval End",
        "NORTH",
        "SOUTH",
        "WEST",
        "HOUSTON",
        "TOTAL",
    ]

    def _check_load_by_forecast_zone(self, df):
        assert df.columns.tolist() == self.LOAD_BY_FORECAST_ZONE_COLUMNS
        assert (df["Interval End"] - df["Interval Start"]).eq(pd.Timedelta("1h")).all()
        assert df["Interval Start"].is_monotonic_increasing

    def test_get_load_by_forecast_zone_historical_date_range(self):
        date = self.local_today() - pd.DateOffset(days=HISTORICAL_DAYS_THRESHOLD * 3)
        end = date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            "test_get_load_by_forecast_zone_historical_date_range.yaml",
        ):
            df = self.iso.get_load_by_forecast_zone(date, end, verbose=True)

        self._check_load_by_forecast_zone(df)

        assert df["Interval Start"].min() == self.local_start_of_day(date.date())
        assert df["Interval End"].max() == self.local_start_of_day(
            date.date(),
        ) + pd.DateOffset(days=2)

        # Every hour of 2 operating days
        assert len(df) == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

    """get_as_prices"""

    def _check_as_prices(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Market",
            "Non-Spinning Reserves",
            "Regulation Down",
            "Regulation Up",
            "Responsive Reserves",
            "ERCOT Contingency Reserve Service",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        assert (df["Market"] == "DAM").all()
        assert ((df["Interval End"] - df["Interval Start"]) == pd.Timedelta("1h")).all()

    @pytest.mark.integration
    def test_get_as_prices_today(self):
        df = self.iso.get_as_prices("today")

        self._check_as_prices(df)

        assert df["Interval Start"].min() == self.local_start_of_today()
        # Depending on time of day, the end date will be today or tomorrow
        assert df["Interval End"].max() in [
            self.local_start_of_today() + pd.DateOffset(days=1),
            self.local_start_of_today() + pd.DateOffset(days=2),
        ]

    @pytest.mark.integration
    def test_get_as_prices_historical_date_range(self):
        start_date = datetime.date(2021, 3, 8)
        end_date = datetime.date(2021, 3, 10)
        df = self.iso.get_as_prices(start_date, end_date, verbose=True)

        self._check_as_prices(df)

        assert df["Interval Start"].min() == self.local_start_of_day(start_date)
        # Not inclusive of end date
        assert df["Interval End"].max() == self.local_start_of_day(end_date)

    """get_mcpc_dam"""

    def _check_get_mcpc_dam(self, df: pd.DataFrame):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "AS Type",
            "MCPC",
        ]

        assert list(df["AS Type"].unique()) == [
            "ECRS",
            "NSPIN",
            "REGDN",
            "REGUP",
            "RRS",
        ]

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()

    def test_get_mcpc_dam_today(self):
        with api_vcr.use_cassette("test_get_mcpc_dam_today.yaml"):
            df = self.iso.get_mcpc_dam("today")
        self._check_get_mcpc_dam(df)
        assert df["Interval Start"].min() == self.local_start_of_today()

        # Depending on time of day, the end date will be today or tomorrow
        assert df["Interval End"].max() in [
            self.local_start_of_today() + pd.DateOffset(days=1),
            self.local_start_of_today() + pd.DateOffset(days=2),
        ]

    def test_get_mcpc_dam_historical_date_range(self):
        date = self.local_today() - pd.Timedelta(days=10)
        end = date + pd.Timedelta(days=2)

        with api_vcr.use_cassette(
            f"test_get_mcpc_dam_historical_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_mcpc_dam(date, end)
        self._check_get_mcpc_dam(df)
        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval End"].max() == self.local_start_of_day(
            end,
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
        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(hours=1)
        ).all()
        assert set(df["AS Type"].unique()).issubset(
            self.allowed_dam_asdc_aggregated_as_types,
        )

    def test_get_dam_asdc_aggregated_historical(self):
        date = self.local_today() - pd.Timedelta(days=10)
        end = date + pd.Timedelta(days=1)

        with api_vcr.use_cassette(
            f"test_get_dam_asdc_aggregated_historical_{date}.yaml",
        ):
            df = self.iso.get_dam_asdc_aggregated(date, end)
        self._check_get_dam_asdc_aggregated(df)
        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval End"].max() == self.local_start_of_day(end)

    """get_as_reports"""

    def _check_as_reports(self, df, before_full_columns=False):
        """Check AS reports in original wide format"""
        # Earlier datasets only have these limited columns
        if before_full_columns:
            columns = [
                "Interval Start",
                "Interval End",
                "Total Cleared AS - RegUp",
                "Total Cleared AS - RegDown",
                "Total Cleared AS - NonSpin",
                "Total Self-Arranged AS - RegUp",
                "Total Self-Arranged AS - RegDown",
                "Total Self-Arranged AS - NonSpin",
                "Bid Curve - REGUP",
                "Bid Curve - REGDN",
                "Bid Curve - ONNS",
                "Bid Curve - OFFNS",
            ]
        else:
            columns = [
                "Interval Start",
                "Interval End",
                "Total Cleared AS - RRSPFR",
                "Total Cleared AS - RRSUFR",
                "Total Cleared AS - RRSFFR",
                "Total Cleared AS - ECRSM",
                "Total Cleared AS - ECRSS",
                "Total Cleared AS - RegUp",
                "Total Cleared AS - RegDown",
                "Total Cleared AS - NonSpin",
                "Total Self-Arranged AS - RRSPFR",
                "Total Self-Arranged AS - RRSUFR",
                "Total Self-Arranged AS - RRSFFR",
                "Total Self-Arranged AS - ECRSM",
                "Total Self-Arranged AS - ECRSS",
                "Total Self-Arranged AS - RegUp",
                "Total Self-Arranged AS - RegDown",
                "Total Self-Arranged AS - NonSpin",
                "Total Self-Arranged AS - NSPNM",
                "Bid Curve - RRSPFR",
                "Bid Curve - RRSUFR",
                "Bid Curve - RRSFFR",
                "Bid Curve - ECRSM",
                "Bid Curve - ECRSS",
                "Bid Curve - REGUP",
                "Bid Curve - REGDN",
                "Bid Curve - ONNS",
                "Bid Curve - OFFNS",
            ]

        assert df.columns.tolist() == columns

        bid_curve_columns = [
            "Bid Curve - RRSPFR",
            "Bid Curve - RRSUFR",
            "Bid Curve - RRSFFR",
            "Bid Curve - ECRSM",
            "Bid Curve - ECRSS",
            "Bid Curve - REGUP",
            "Bid Curve - REGDN",
            "Bid Curve - ONNS",
            "Bid Curve - OFFNS",
        ]

        for column in bid_curve_columns:
            if column in df.columns:
                # Column should be a list of lists
                first_non_null_value = df[column].dropna().iloc[0]
                assert isinstance(first_non_null_value, list)
                assert all(isinstance(x, list) for x in first_non_null_value)

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.integration
    def test_get_as_reports_historical_date_range(self):
        start_date = datetime.date(2021, 1, 1)
        end_date = datetime.date(2021, 1, 3)
        df = self.iso.get_as_reports(start_date, end_date, verbose=True)

        assert df["Interval Start"].min() == self.local_start_of_day(start_date)
        # Not inclusive of the end date
        assert df["Interval End"].max() == self.local_start_of_day(
            end_date,
        )

        self._check_as_reports(df, before_full_columns=True)

    @api_vcr.use_cassette("test_get_as_reports_full_columns_21_days_ago.yaml")
    def test_get_as_reports_full_columns(self):
        # This report ends on 2025-12-05 so we have to pin the date
        date = pd.Timestamp("2025-12-05", tz=self.iso.default_timezone)
        df = self.iso.get_as_reports(date)

        self._check_as_reports(df)

    @api_vcr.use_cassette("test_get_as_reports_dst_end_2024_11_03.yaml")
    def test_get_as_reports_dst_end(self):
        df = self.iso.get_as_reports("2024-11-03")

        self._check_as_reports(df)

        # Check for the repeated hour
        assert {"2024-11-03 01:00:00-05:00", "2024-11-03 01:00:00-06:00"}.issubset(
            set(df["Interval Start"].astype(str).unique()),
        )

    """get_as_reports_dam"""

    def test_get_as_reports_dam(self):
        """Test get_as_reports_dam method - long format"""
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(f"test_get_as_reports_dam_{date}.yaml"):
            df = self.iso.get_as_reports_dam(date, verbose=True)

        _ErcotChecks()._check_as_reports_dam(df)

        assert df["Interval Start"].dt.date.unique() == date.date()

    """get_as_reports_sced"""

    def test_get_as_reports_sced(self):
        """Test get_as_reports_sced method for SCED ancillary service offers"""
        # SCED AS reports started on December 5, 2025
        date = self.local_start_of_today() - pd.DateOffset(days=4)

        with api_vcr.use_cassette(f"test_get_as_reports_sced_{date}.yaml"):
            df = self.iso.get_as_reports_sced(date, verbose=True)

        _ErcotChecks()._check_as_reports_sced(df)

        assert df["SCED Timestamp"].dt.date.unique() == date.date()

    """get_aggregate_*_2_day"""

    def test_get_aggregate_gen_summary_2_day(self):
        date = pd.Timestamp("2025-11-01", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            f"test_get_aggregate_gen_summary_2_day_historical_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_gen_summary_2_day(date, verbose=True)

        _ErcotChecks()._check_aggregate_gen_summary_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]
        assert df["Sum Base Point ESR"].isna().all()
        assert df["Sum Base Point ESR Charging"].isna().all()
        assert df["Sum Base Point ESR Discharging"].isna().all()
        assert df["Sum Base Point Non IRR"].notna().any()

    def test_get_aggregate_load_summary_2_day(self):
        date = pd.Timestamp("2025-11-01", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            f"test_get_aggregate_load_summary_2_day_historical_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_load_summary_2_day(date, verbose=True)

        _ErcotChecks()._check_aggregate_load_summary_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

    def test_get_aggregate_output_schedule_2_day(self):
        date = pd.Timestamp("2025-11-01", tz=self.iso.default_timezone)

        with api_vcr.use_cassette(
            f"test_get_aggregate_output_schedule_2_day_historical_{date.date()}.yaml",
        ):
            df = self.iso.get_aggregate_output_schedule_2_day(date, verbose=True)

        _ErcotChecks()._check_aggregate_output_schedule_2_day(df)
        assert df["SCED Timestamp"].dt.date.unique() == [date.date()]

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
        assert df.dtypes["Publish Time"] == "datetime64[ns, US/Central]"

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

        assert df["ECRS"].notna().any()

    @pytest.mark.integration
    def test_get_as_plan_before_ecrs(self):
        # Check that we add an ECRS column of nulls if it's not present
        # The archive starts in May 2014
        date = "2016-05-01"

        df = self.iso.get_as_plan(date)

        self._check_as_plan(df)

        assert df["ECRS"].isna().all()

        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval End"].max() == self.local_start_of_day(
            date,
            # Earlier files only contain two days of data
        ) + pd.DateOffset(days=2)

    """get_lmp_by_settlement_point"""

    def _check_lmp_by_settlement_point(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "Market",
            "Location",
            "Location Type",
            "LMP",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        assert (df["Market"] == Markets.REAL_TIME_SCED.name).all()
        assert sorted(df["Location Type"].unique().tolist()) == [
            "Load Zone",
            "Load Zone DC Tie",
            "Resource Node",
            "Trading Hub",
        ]

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta("5min")
        ).all()

    @pytest.mark.integration
    def test_get_lmp_by_settlement_point_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=1)
        end = start + pd.Timedelta(minutes=10)

        df = self.iso.get_lmp_by_settlement_point(start, end)

        self._check_lmp_by_settlement_point(df)

        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    @pytest.mark.integration
    def test_get_lmp_by_settlement_point_historical_date_range(self):
        midnight = self.local_start_of_day("2021-11-13")
        start = midnight - pd.Timedelta(minutes=10)
        end = midnight + pd.Timedelta(minutes=10)
        df = self.iso.get_lmp_by_settlement_point(start, end, verbose=True)

        self._check_lmp_by_settlement_point(df)

        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    """get_hourly_resource_outage_capacity"""

    def _check_hourly_resource_outage_capacity(self, df):
        # New files
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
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
        ] or df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Total Resource MW",
            "Total IRR MW",
            "Total New Equip Resource MW",
        ]
        # Old files

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.integration
    def test_get_hourly_resource_outage_capacity_today(self):
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_hourly_resource_outage_capacity("today")
            today = self.local_start_of_today()

        self._check_hourly_resource_outage_capacity(df)

        assert (df["Publish Time"].dt.date == today.date()).all()

        assert df["Interval Start"].min() <= today
        assert df["Interval End"].max() >= today + pd.DateOffset(days=7)

    @pytest.mark.integration
    def test_get_hourly_resource_outage_capacity_historical_date_range(self):
        start_date = datetime.date(2021, 3, 15)
        end_date = datetime.date(2021, 3, 17)

        df = self.iso.get_hourly_resource_outage_capacity(
            start_date,
            end_date,
            verbose=True,
        )

        self._check_hourly_resource_outage_capacity(df)

        # Not inclusive of end date
        assert df["Publish Time"].dt.date.unique().tolist() == [
            start_date,
            (start_date + pd.DateOffset(days=1)).date(),
        ]
        assert df["Publish Time"].nunique() == 2 * 24

        assert df["Interval Start"].min() == self.local_start_of_day(start_date)
        assert df["Interval End"].max() >= self.local_start_of_day(
            end_date,
        ) + pd.DateOffset(days=6)

    """lmp_by_bus"""

    def _check_lmp_by_bus(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "SCED Timestamp",
            "Market",
            "Location",
            "Location Type",
            "LMP",
            "Uncapped LMP",
        ]

        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"

        assert (df["Market"] == Markets.REAL_TIME_SCED.name).all()
        assert (df["Location Type"] == ELECTRICAL_BUS_LOCATION_TYPE).all()

        assert df.dtypes["LMP"] == "float64"
        assert df.dtypes["Uncapped LMP"] == "float64"

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=5)
        ).all()

    @pytest.mark.integration
    def test_get_lmp_by_bus_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=1)
        end = start + pd.Timedelta(minutes=10)

        df = self.iso.get_lmp_by_bus(start, end, verbose=True)

        self._check_lmp_by_bus(df)

        assert df["Interval Start"].min() == start
        assert df["Interval End"].max() == end

    @pytest.mark.integration
    def test_get_lmp_by_bus_historical_date_range(self):
        midnight = self.local_start_of_today() - pd.DateOffset(
            days=HISTORICAL_DAYS_THRESHOLD * 3,
        )
        start = midnight - pd.Timedelta(minutes=10)
        end = midnight + pd.Timedelta(minutes=10)

        df = self.iso.get_lmp_by_bus(start, end, verbose=True)

        self._check_lmp_by_bus(df)

        assert df["Interval Start"].min() == start
        # Not inclusive of end date
        assert df["Interval End"].max() == end

    """lmp_by_bus_dam"""

    def _check_lmp_by_bus_dam(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Market",
            "Location",
            "Location Type",
            "LMP",
        ]

        assert df.dtypes["Interval Start"] == "datetime64[ns, US/Central]"
        assert df.dtypes["Interval End"] == "datetime64[ns, US/Central]"

        assert (df["Market"] == Markets.DAY_AHEAD_HOURLY.name).all()

        assert df.dtypes["Location"] == "object"
        assert (df["Location Type"] == ELECTRICAL_BUS_LOCATION_TYPE).all()

        assert df.dtypes["LMP"] == "float64"

        assert ((df["Interval End"] - df["Interval Start"]) == pd.Timedelta("1h")).all()

    @pytest.mark.integration
    def test_get_lmp_by_bus_dam_today(self):
        df = self.iso.get_lmp_by_bus_dam("today")

        self._check_lmp_by_bus_dam(df)

        assert df["Interval Start"].min() == self.local_start_of_today()

        # The end date will depend on when this runs, so check if it's today or tomorrow
        assert df["Interval End"].max() in [
            (self.local_start_of_today() + pd.DateOffset(days=d)) for d in [1, 2]
        ]

    @pytest.mark.integration
    def test_get_lmp_by_bus_dam_historical_range(self):
        past_date = self.local_start_of_today() - pd.DateOffset(
            days=HISTORICAL_DAYS_THRESHOLD * 3,
        )
        past_end_date = past_date + pd.DateOffset(days=2)

        df = self.iso.get_lmp_by_bus_dam(past_date, past_end_date, verbose=True)

        self._check_lmp_by_bus_dam(df)

        assert df["Interval Start"].min() == past_date.normalize()
        assert df["Interval End"].max() == past_end_date.normalize()

    @pytest.mark.integration
    def test_get_lmp_by_bus_dam_dst_end(self):
        date = "2024-11-03"

        df = self.iso.get_lmp_by_bus_dam(date)

        assert not df[["Interval Start", "Location"]].duplicated().any()

        # Check that 01:00 local time is duplicated
        unique_interval_strings = df["Interval Start"].astype(str).unique()
        assert len(unique_interval_strings) == 25

        assert "2024-11-03 01:00:00-05:00" in unique_interval_strings
        assert "2024-11-03 01:00:00-06:00" in unique_interval_strings

    @pytest.mark.integration
    def test_get_lmp_by_bus_dam_dst_start(self):
        date = "2024-03-10"

        df = self.iso.get_lmp_by_bus_dam(date)

        assert not df[["Interval Start", "Location"]].duplicated().any()

        # Check that there is a gap at 02:00 local time
        unique_interval_strings = df["Interval Start"].astype(str).unique()

        assert len(unique_interval_strings) == 23

        assert "2024-03-10 01:00:00-06:00" in unique_interval_strings
        # This hour does not exist
        assert "2024-03-10 02:00:00-06:00" not in unique_interval_strings
        assert "2024-03-10 03:00:00-05:00" in unique_interval_strings

    """shadow_prices_dam"""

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

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

        assert (
            df.loc[df["Contingency Name"] == "BASE CASE", "Limiting Facility"]
            .isna()
            .all()
        )

        # Make sure none of these strings have leading or trailing whitespace
        for col in [
            "Constraint Name",
            "Contingency Name",
            "Limiting Facility",
            "To Station",
            "From Station",
        ]:
            assert df[col].str.strip().equals(df[col])

    @pytest.mark.integration
    def test_get_shadow_prices_dam_today(self):
        df = self.iso.get_shadow_prices_dam("today", verbose=True)

        self._check_shadow_prices_dam(df)

        assert df["Interval Start"].min() == self.local_start_of_today()
        assert df["Interval End"].max() == self.local_start_of_today() + pd.DateOffset(
            days=1,
        )

    @pytest.mark.integration
    def test_get_shadow_prices_dam_historical_range(self):
        past_date = self.local_start_of_today() - pd.DateOffset(
            days=HISTORICAL_DAYS_THRESHOLD * 4,
        )
        past_end_date = past_date + pd.DateOffset(days=1)

        df = self.iso.get_shadow_prices_dam(
            date=past_date,
            end=past_end_date,
            verbose=True,
        )

        self._check_shadow_prices_dam(df)

        assert df["Interval Start"].min() == self.local_start_of_day(past_date.date())
        # The data ends at the end of the day before the end date
        assert df["Interval Start"].max() == self.local_start_of_day(
            past_end_date.date(),
        ) - pd.Timedelta(hours=1)

    """shadow_prices_sced"""

    # This dataset has interval timestamps even though it's a SCED dataset
    # because we add approximate intervals to SCED datasets.
    expected_shadow_prices_sced_columns = [
        "Interval Start",
        "Interval End",
        "SCED Timestamp",
        "Constraint ID",
        "Constraint Name",
        "Contingency Name",
        "Limiting Facility",
        "Shadow Price",
        "Max Shadow Price",
        "Limit",
        "Value",
        "Violated MW",
        "From Station",
        "To Station",
        "From Station kV",
        "To Station kV",
        "CCT Status",
    ]

    def _check_shadow_prices_sced(self, df):
        assert df.columns.tolist() == self.expected_shadow_prices_sced_columns

        time_cols = ["Interval Start", "Interval End", "SCED Timestamp"]

        for col in time_cols:
            assert isinstance(df.loc[0][col], pd.Timestamp)
            assert df.loc[0][col].tz is not None

        ordered_by_col = "SCED Timestamp"
        self._check_ordered_by_time(df, ordered_by_col)

    @pytest.mark.integration
    def test_get_shadow_prices_sced_today(self):
        with self.travel_to_yesterday(hours=12):
            df = self.iso.get_shadow_prices_sced("today", verbose=True)
            today = self.local_start_of_today()

        self._check_shadow_prices_sced(df)

        # We don't know the exact SCED Timestamps
        assert today <= df["SCED Timestamp"].min() < today + pd.Timedelta(minutes=5)
        assert df["SCED Timestamp"].max() < today + pd.DateOffset(days=1)

    @pytest.mark.integration
    def test_get_shadow_prices_sced_historical_range(self):
        # A fixed range whose archive is complete. ERCOT's archive lacks documents on
        # some days, such as the first seven hours of July 2, 2026.
        past_date = self.local_start_of_day("2026-06-29")
        past_end_date = past_date + pd.DateOffset(days=2)

        df = self.iso.get_shadow_prices_sced(
            date=past_date,
            end=past_end_date,
            verbose=True,
        )

        self._check_shadow_prices_sced(df)

        # SCED runs about every five minutes
        first_run = df["SCED Timestamp"].min()
        last_run = df["SCED Timestamp"].max()
        assert past_date <= first_run < past_date + pd.Timedelta(minutes=10)
        assert past_end_date - pd.Timedelta(minutes=10) < last_run < past_end_date

    def test_get_shadow_prices_sced_historical_covers_the_requested_hours(self):
        # ERCOT posts each hour's SCED runs five minutes after the hour ends
        runs = pd.date_range("2025-11-23 20:00:10", "2025-11-25 04:00:10", freq="5min")

        def get_historical_data(start_date, end_date, **kwargs):
            posted = runs.floor("h") + pd.Timedelta(minutes=65)
            in_window = (posted >= start_date.tz_localize(None)) & (
                posted < end_date.tz_localize(None)
            )
            return pd.DataFrame(
                {
                    "SCEDTimeStamp": runs[in_window].strftime("%m/%d/%Y %H:%M:%S"),
                    "RepeatedHourFlag": "N",
                    "ConstraintID": 1,
                    "ConstraintName": "HAINE__LA_PAL1_1",
                    "ContingencyName": "MHARNED5",
                    "FromStation": "LA_PALMA",
                    "ToStation": "HAINE_DR",
                    "FromStationkV": 138.0,
                    "ToStationkV": 138.0,
                },
            )

        date = self.local_start_of_day("2025-11-24")
        with mock.patch.object(
            self.iso,
            "get_historical_data",
            side_effect=get_historical_data,
        ):
            day = self.iso.get_shadow_prices_sced(date)
            half_hour = self.iso.get_shadow_prices_sced(
                date + pd.Timedelta(minutes=375),
                date + pd.Timedelta(minutes=405),
            )

        assert len(day) == 288
        assert day["Interval Start"].min() == date
        assert day["Interval End"].max() == date + pd.DateOffset(days=1)
        assert len(half_hour) == 6
        assert half_hour["Interval Start"].min() == date + pd.Timedelta(minutes=375)

    @pytest.mark.parametrize(
        "first_hour_flag, repeated_hour_flag",
        [(False, True), ("N", "Y")],
    )
    def test_handle_shadow_prices_sced_dst_end(
        self,
        first_hour_flag,
        repeated_hour_flag,
    ):
        # Both 1am SCED runs on November 1, 2026. The public API returns the flag as
        # a boolean and the report files return Y or N.
        data = pd.DataFrame(
            {
                "SCEDTimestamp": ["2026-11-01T01:00:23"] * 4,
                "RepeatedHourFlag": [first_hour_flag] * 2 + [repeated_hour_flag] * 2,
                "ConstraintID": [2, 1, 1, 2],
                "ConstraintName": [
                    "6437__F",
                    "BLESSING_1382",
                    "BLESSING_1382",
                    "6437__F",
                ],
                "ContingencyName": ["DMTSCOS5", "DSTPSTA5", "DSTPSTA5", "DMTSCOS5"],
                "ShadowPrice": [112.10159, 0.0, 55.03714, 0.0],
                "MaxShadowPrice": [3500.0, 4500.0, 4500.0, 3500.0],
                "Limit": [233.5, 425.6, 425.4, 235.8],
                "Value": [233.5, 415.6, 425.4, 228.0],
                "ViolatedMW": [0.0, -10.0, 0.0, -7.8],
                "FromStation": ["SCRCV", "BLESSING", "BLESSING", "SCRCV"],
                "ToStation": ["KNAPP", "BLESSING", "BLESSING", "KNAPP"],
                "FromStationkV": [138.0, 345.0, 345.0, 138.0],
                "ToStationkV": [138.0, 138.0, 138.0, 138.0],
                "CCTStatus": ["COMP"] * 4,
            },
        )

        df = self.iso._handle_shadow_prices_sced(data)

        self._check_shadow_prices_sced(df)
        first_hour = pd.Timestamp("2026-11-01 06:00", tz="UTC")
        repeated_hour = pd.Timestamp("2026-11-01 07:00", tz="UTC")
        run_offset = pd.Timedelta(seconds=23)
        expected_sced_timestamps = [first_hour + run_offset] * 2 + [
            repeated_hour + run_offset,
        ] * 2
        expected_interval_starts = [first_hour] * 2 + [repeated_hour] * 2
        sced_timestamps = df["SCED Timestamp"].dt.tz_convert("UTC").tolist()
        interval_starts = df["Interval Start"].dt.tz_convert("UTC").tolist()
        assert sced_timestamps == expected_sced_timestamps
        assert interval_starts == expected_interval_starts
        shadow_prices = df.loc[df["Constraint Name"] == "6437__F", "Shadow Price"]
        assert shadow_prices.tolist() == [112.10159, 0.0]

    """get_spp_real_time_15_min"""

    def _check_spp_real_time_15_min(self, df):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "Market",
            "SPP",
        ]

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=15)
        ).all()

        assert sorted(df["Location Type"].unique().tolist()) == [
            "Load Zone",
            "Load Zone DC Tie",
            "Load Zone DC Tie Energy Weighted",
            "Load Zone Energy Weighted",
            "Resource Node",
            "Trading Hub",
        ]

        assert df["Market"].unique().tolist() == ["REAL_TIME_15_MIN"]

    @pytest.mark.integration
    def test_get_spp_real_time_15_min_historical_date_range(self):
        midnight = self.local_start_of_today() - pd.DateOffset(days=100)
        start_date = midnight - pd.Timedelta(minutes=30)
        end_date = midnight + pd.Timedelta(minutes=30)

        df = self.iso.get_spp_real_time_15_min(
            date=start_date,
            end=end_date,
            verbose=True,
        )

        self._check_spp_real_time_15_min(df)

        assert df["Interval Start"].nunique() == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(minutes=15)

        assert df["Interval Start"].min() == start_date
        assert df["Interval End"].max() == end_date

    """get_spp_day_ahead_hourly"""

    def _check_spp_day_ahead_hourly(self, df):
        assert df.columns.tolist() == [
            "Time",
            "Interval Start",
            "Interval End",
            "Location",
            "Location Type",
            "Market",
            "SPP",
        ]

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(minutes=60)
        ).all()

        assert sorted(df["Location Type"].unique().tolist()) == [
            "Load Zone",
            "Load Zone DC Tie",
            "Resource Node",
            "Trading Hub",
        ]

        assert df["Market"].unique().tolist() == ["DAY_AHEAD_HOURLY"]

    @pytest.mark.integration
    def test_get_spp_day_ahead_hourly_historical_date_range(self):
        start_date = self.local_today() - pd.DateOffset(days=100)

        end_date = start_date + pd.DateOffset(days=2)

        df = self.iso.get_spp_day_ahead_hourly(
            date=start_date,
            end=end_date,
            verbose=True,
        )

        self._check_spp_day_ahead_hourly(df)

        assert df["Interval Start"].nunique() == (
            df["Interval End"].max() - df["Interval Start"].min()
        ) // pd.Timedelta(hours=1)

        assert df["Interval Start"].min() == self.local_start_of_day(start_date)
        assert df["Interval End"].max() == self.local_start_of_day(end_date)

    """get_60_day_dam_disclosure"""

    @pytest.mark.integration
    def test_get_60_day_dam_disclosure_historical(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=3000)
        end_date = start_date + pd.DateOffset(days=2)

        df_dict = self.iso.get_60_day_dam_disclosure(
            start_date,
            end_date,
        )

        check_60_day_dam_disclosure(df_dict)

        for df in df_dict.values():
            assert df["Interval Start"].min() == start_date
            assert df["Interval End"].max() == end_date

    @pytest.mark.integration
    @pytest.mark.parametrize("date", ["2015-01-02", "2017-03-24"])
    def test_get_60_day_dam_disclosure_skips_supplemental_documents(self, date):
        """ERCOT posted a supplemental document on the same day as these operating
        days' disclosures, 2015-03-03 and 2017-05-23."""
        date = pd.Timestamp(date, tz="US/Central")

        df_dict = self.iso.get_60_day_dam_disclosure(date)

        check_60_day_dam_disclosure(df_dict)
        for df in df_dict.values():
            assert df["Interval Start"].min() == date
            assert df["Interval End"].max() == date + pd.DateOffset(days=1)

    @pytest.mark.integration
    def test_get_60_day_dam_disclosure_before_rrs_split(self):
        """Before ERCOT split RRS into RRSPFR, RRSFFR and RRSUFR, the files have one
        RRS offer price and one RRS award per resource."""
        date = pd.Timestamp("2022-06-01", tz="US/Central")

        df_dict = self.iso.get_60_day_dam_disclosure(date)

        check_60_day_dam_disclosure(df_dict)
        for key in [DAM_GEN_RESOURCE_AS_OFFERS_KEY, DAM_LOAD_RESOURCE_AS_OFFERS_KEY]:
            offers = df_dict[key]
            assert offers["RRS Offer Curve"].notna().any()
            assert offers["RRSPFR Offer Curve"].isna().all()
        for key in [DAM_GEN_RESOURCE_KEY, DAM_LOAD_RESOURCE_KEY]:
            resources = df_dict[key]
            assert (resources["RRS Awarded"] > 0).any()
            assert resources["RRSPFR Awarded"].isna().all()

    @pytest.mark.integration
    def test_get_60_day_dam_disclosure_repeated_offers(self):
        """Tests a problematic date where one resource has repeated offers for a
        single service on a single interval"""
        # This is the resource. We expect to still have the data for this resource
        resource_name = "CANYONRO_LD1"
        date_with_issue = pd.Timestamp("2024-09-04", tz="US/Central")

        df_dict = self.iso.get_60_day_dam_disclosure(
            date_with_issue,
        )

        check_60_day_dam_disclosure(df_dict)

        df_load = df_dict["dam_load_resource_as_offers"]
        df_gen = df_dict["dam_gen_resource_as_offers"]

        # The resource only occurs in the load data
        assert df_load[df_load["Resource Name"] == resource_name].shape[0] == 24

        for df in [df_load, df_gen]:
            assert df.columns.tolist() == DAM_RESOURCE_AS_OFFERS_COLUMNS

            assert df["Interval Start"].min() == pd.Timestamp(date_with_issue)
            assert df["Interval End"].max() == pd.Timestamp(
                date_with_issue,
            ) + pd.DateOffset(
                days=1,
            )

            assert df.groupby(["Interval Start", "Resource Name"]).size().max() == 1

    @pytest.mark.integration
    def test_get_60_day_dam_disclosure_esr(self):
        # ESR data is available starting 2025-12-06
        esr_start = pd.Timestamp("2025-12-06", tz="US/Central")
        days_ago_65 = self.local_start_of_today() - pd.DateOffset(days=65)

        # Use the later of 65 days ago or ESR start date
        start_date = max(days_ago_65, esr_start)

        with api_vcr.use_cassette(
            f"test_get_60_day_dam_disclosure_esr_{start_date.date()}",
        ):
            try:
                df_dict = self.iso.get_60_day_dam_disclosure(
                    start_date,
                )
            except NoDataFoundException:
                pytest.skip(
                    f"No data found for date {start_date.date()} - "
                    "ESR report may not be published yet",
                )

        assert DAM_ESR_KEY in df_dict
        dam_esr = df_dict[DAM_ESR_KEY]
        assert dam_esr.columns.tolist() == DAM_ESR_COLUMNS
        assert len(dam_esr) > 0
        assert dam_esr["Resource Type"].unique().tolist() == ["ESR"]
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

        # AS Only Awards/Offers (ENG-3684/ENG-3688) landed in the bundle on the
        # same 2025-12-06 operating day as ESR, so we check them here too.
        assert DAM_AS_ONLY_AWARDS_KEY in df_dict
        assert DAM_AS_ONLY_OFFERS_KEY in df_dict

        _check_dam_as_only_awards(df_dict[DAM_AS_ONLY_AWARDS_KEY])
        _check_dam_as_only_offers(df_dict[DAM_AS_ONLY_OFFERS_KEY])

        # Also check the other datasets are still present
        check_60_day_dam_disclosure(df_dict)

    """get_60_day_sced_disclosure"""

    def test_get_60_day_sced_disclosure_historical(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=1000)
        end_date = start_date + pd.DateOffset(days=1)

        with api_vcr.use_cassette(
            f"test_get_60_day_sced_disclosure_historical_{start_date.date()}_{end_date.date()}.yaml",
        ):
            df_dict = self.iso.get_60_day_sced_disclosure(
                start_date,
                end_date,
            )

        check_60_day_sced_disclosure(df_dict)

        for key, column in [
            (SCED_LOAD_RESOURCE_KEY, "SCED Timestamp"),
            (SCED_GEN_RESOURCE_KEY, "SCED Timestamp"),
            (SCED_SMNE_KEY, "Interval Time"),
        ]:
            dates = df_dict[key][column].dt.date.unique().tolist()
            assert dates == [start_date.date()]

    def _sced_disclosure_document(self, names: list[str]) -> io.BytesIO:
        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as zip_file:
            for name in names:
                zip_file.writestr(name, "")
        return buffer

    def _get_60_day_sced_disclosure(self, documents, parsed) -> dict[str, pd.DataFrame]:
        with (
            mock.patch.object(self.iso, "get_historical_data", return_value=documents),
            mock.patch(
                "gridstatus.ercot_api.ercot_api.Ercot._handle_60_day_sced_disclosure",
                side_effect=parsed,
            ),
        ):
            return self.iso.get_60_day_sced_disclosure("2025-12-05")

    SCED_DISCLOSURE_FILES = [
        "60d_Load_Resource_Data_in_SCED-05-FEB-26.csv",
        "60d_SCED_Gen_Resource_Data-05-FEB-26.csv",
        "60d_SCED_SMNE_GEN_RES-05-FEB-26.csv",
    ]

    def test_get_60_day_sced_disclosure_skips_supplemental_documents(self):
        """ERCOT posted a document with only corrected ESR files on 2026-02-05, the
        day it posted the disclosure for 2025-12-07."""
        df_dict = self._get_60_day_sced_disclosure(
            documents=[
                self._sced_disclosure_document(
                    [
                        "60d_ESR_Data_in_SCED-03-FEB-26_SUPPLEMENTAL_CORRECTION.csv",
                        "60d_ESR_Data_in_SCED-04-FEB-26_SUPPLEMENTAL_CORRECTION.csv",
                    ],
                ),
                self._sced_disclosure_document(self.SCED_DISCLOSURE_FILES),
            ],
            parsed=[{SCED_SMNE_KEY: pd.DataFrame({"Interval Value": [1.0]})}],
        )

        assert df_dict[SCED_SMNE_KEY]["Interval Value"].tolist() == [1.0]

    @pytest.mark.parametrize("newest_first", [True, False])
    def test_get_60_day_sced_disclosure_with_different_files(self, newest_first):
        """ERCOT added files to the disclosures over time, such as the ESR file."""
        parsed = [
            {
                SCED_SMNE_KEY: pd.DataFrame({"Interval Value": [2.0]}),
                SCED_ESR_KEY: pd.DataFrame({"SOC": [3.0]}),
            },
            {SCED_SMNE_KEY: pd.DataFrame({"Interval Value": [1.0]})},
        ]
        df_dict = self._get_60_day_sced_disclosure(
            documents=[
                self._sced_disclosure_document(self.SCED_DISCLOSURE_FILES)
                for _ in parsed
            ],
            parsed=parsed if newest_first else parsed[::-1],
        )

        assert sorted(df_dict[SCED_SMNE_KEY]["Interval Value"]) == [1.0, 2.0]
        assert df_dict[SCED_ESR_KEY]["SOC"].tolist() == [3.0]

    """get_historical_data"""

    @pytest.mark.integration
    def test_get_historical_data(self):
        start_date = datetime.date(2023, 1, 1)
        end_date = datetime.date(2023, 1, 3)

        data = self.iso.get_historical_data(
            "/np4-745-cd/spp_hrly_actual_fcast_geo",
            start_date=start_date,
            end_date=end_date,
        )

        assert data.columns.tolist() == [
            "DELIVERY_DATE",
            "HOUR_ENDING",
            "GEN_SYSTEM_WIDE",
            "COP_HSL_SYSTEM_WIDE",
            "STPPF_SYSTEM_WIDE",
            "PVGRPP_SYSTEM_WIDE",
            "GEN_CenterWest",
            "COP_HSL_CenterWest",
            "STPPF_CenterWest",
            "PVGRPP_CenterWest",
            "GEN_NorthWest",
            "COP_HSL_NorthWest",
            "STPPF_NorthWest",
            "PVGRPP_NorthWest",
            "GEN_FarWest",
            "COP_HSL_FarWest",
            "STPPF_FarWest",
            "PVGRPP_FarWest",
            "GEN_FarEast",
            "COP_HSL_FarEast",
            "STPPF_FarEast",
            "PVGRPP_FarEast",
            "GEN_SouthEast",
            "COP_HSL_SouthEast",
            "STPPF_SouthEast",
            "PVGRPP_SouthEast",
            "GEN_CenterEast",
            "COP_HSL_CenterEast",
            "STPPF_CenterEast",
            "PVGRPP_CenterEast",
            "DSTFlag",
        ]

        data["DELIVERY_DATE"] = pd.to_datetime(data["DELIVERY_DATE"], format="%m/%d/%Y")

        assert data["DELIVERY_DATE"].min().date() == datetime.date(2022, 12, 30)
        # This a forecast
        assert data["DELIVERY_DATE"].max().date() == datetime.date(2023, 1, 9)
        # Any change in the shape would be a regression since this is historical data
        assert data.shape == (10368, 31)

        start_date = datetime.date(2020, 12, 1)
        end_date = datetime.date(2020, 12, 2)

        data = self.iso.get_historical_data(
            "/np4-732-cd/wpp_hrly_avrg_actl_fcast",
            start_date=start_date,
            end_date=end_date,
        )

        assert data.columns.tolist() == [
            "DELIVERY_DATE",
            "HOUR_ENDING",
            "ACTUAL_SYSTEM_WIDE",
            "COP_HSL_SYSTEM_WIDE",
            "STWPF_SYSTEM_WIDE",
            "WGRPP_SYSTEM_WIDE",
            "ACTUAL_LZ_SOUTH_HOUSTON",
            "COP_HSL_LZ_SOUTH_HOUSTON",
            "STWPF_LZ_SOUTH_HOUSTON",
            "WGRPP_LZ_SOUTH_HOUSTON",
            "ACTUAL_LZ_WEST",
            "COP_HSL_LZ_WEST",
            "STWPF_LZ_WEST",
            "WGRPP_LZ_WEST",
            "ACTUAL_LZ_NORTH",
            "COP_HSL_LZ_NORTH",
            "STWPF_LZ_NORTH",
            "WGRPP_LZ_NORTH",
            "DSTFlag",
        ]

        data["DELIVERY_DATE"] = pd.to_datetime(data["DELIVERY_DATE"], format="%m/%d/%Y")
        assert data["DELIVERY_DATE"].min().date() == datetime.date(2020, 11, 29)
        assert data["DELIVERY_DATE"].max().date() == datetime.date(2020, 12, 8)

        # Since this is historical data, we do not except the shape to change. A change
        # would be a regression.
        assert data.shape == (5184, 19)

    """hit_ercot_api"""

    @pytest.mark.integration
    def test_hit_ercot_api(self):
        """
        First we test that entering a bad endpoint results in a keyerror
        """
        with pytest.raises(KeyError) as _:
            self.iso.hit_ercot_api("just a real bad endpoint right here")

        """
        Now a happy path test, using "actual system load by weather zone" endpoint.
        Two past operating days should result in every hour of them, and there are
            12 columns in the resulting dataframe.
        We are also testing here that datetime objects are correctly parsed into
            the desired date string format that the operatingDayFrom parameter expects.
        """
        start = self.local_start_of_today() - pd.DateOffset(days=4)
        end = start + pd.DateOffset(days=2)
        operating_days = {
            "operatingDayFrom": start,
            "operatingDayTo": end - pd.Timedelta(seconds=1),
        }
        actual_by_wzn_endpoint = "/np6-345-cd/act_sys_load_by_wzn"
        two_days_actual_by_wzn = self.iso.hit_ercot_api(
            actual_by_wzn_endpoint,
            **operating_days,
        )
        result_rows, result_cols = two_days_actual_by_wzn.shape
        assert result_rows == (end - start) // pd.Timedelta(hours=1)
        assert result_cols == 12

        """
        Now let's apply a value filter and test it.
        We start by taking the midpoint value between min and max of total load over
            the two days, then query with a filter of only values above that,
            using the totalFrom parameter. There should be fewer rows, and all
            values for total load should be greater than the threshold we put in.
        """
        min_load = two_days_actual_by_wzn["Total"].min()
        max_load = two_days_actual_by_wzn["Total"].max()
        in_between_load = (max_load + min_load) / 2
        higher_loads_result = self.iso.hit_ercot_api(
            actual_by_wzn_endpoint,
            **operating_days,
            totalFrom=in_between_load,
        )
        assert len(higher_loads_result["Total"]) < result_rows
        assert all(higher_loads_result["Total"] > in_between_load)

        """
        Now we test the page_size and max_pages arguments. We know that our two days
            query returns at least 47 results, so if we lower page_size to 10 and max_pages
            to 2, we should only get 20 rows total. We can also use this opportunity to
            test that invalid parameter names are silently ignored.
        """
        small_pages_result = self.iso.hit_ercot_api(
            actual_by_wzn_endpoint,
            page_size=10,
            max_pages=2,
            **operating_days,
            wowWhatAFakeParameter=True,
            thisOneIsAlsoFake=42,
        )
        assert small_pages_result.shape == (20, 12)

    """endpoints_map"""

    @pytest.mark.integration
    def test_get_public_endpoints_map(self):
        endpoints_map = self.iso._get_public_endpoints_map()

        # update this count as needed, if ercot api evolves to add/remove endpoints
        assert len(endpoints_map) == 106

        # detailed check of all endpoints, fields, and values
        issues = []
        for endpoint, endpoint_dict in endpoints_map.items():
            for issue in self._endpoints_map_check(endpoint_dict):
                issues.append([f"{endpoint} - {issue}"])
        assert len(issues) == 0

    @pytest.mark.integration
    def test_get_esr_endpoints_map(self):
        endpoints_map = self.iso._get_esr_endpoints_map()

        # update this count as needed, if ercot api evolves to add/remove endpoints
        assert len(endpoints_map) == 1

        # detailed check of all endpoints, fields, and values
        issues = []
        for endpoint, endpoint_dict in endpoints_map.items():
            for issue in self._endpoints_map_check(endpoint_dict):
                issues.append([f"{endpoint} - {issue}"])
        assert len(issues) == 0

    def _endpoints_map_check(self, endpoint_dict: dict) -> list[str]:
        """Applies unit test checks to a single endpoint in the endpoints map.

        Ensures that top-level fields are present, and each parameter has a valid
        "payload" of value_type and parser_method

        Returns empty list if the given endpoint passes the check,
        otherwise returns a list of everything that's wrong, for ease of debugging
        """
        issues = []

        if "summary" not in endpoint_dict:
            issues.append("missing summary")

        parameters = endpoint_dict.get("parameters")
        if parameters is None:
            issues.append("missing parameters")
        else:
            for param, param_dict in parameters.items():
                value_type = param_dict.get("value_type")
                if value_type is None:
                    issues.append(f"{param} is missing value_type")
                elif value_type not in VALID_VALUE_TYPES:
                    issues.append(f"{param} has invalid value_type {value_type}")
                parser_method = param_dict.get("parser_method")
                if parser_method is None:
                    issues.append(f"{param} is missing parser_method")
                elif not callable(parser_method):
                    issues.append(f"{param} has an invalid parser_method")
        return issues

    @pytest.mark.parametrize(
        "date, end",
        [
            ("2024-03-10 00:00:00", "2024-03-10 04:00:00"),
            ("2024-11-03 00:00:00", "2024-11-03 02:00:00"),
        ],
    )
    def test_get_indicative_lmp_by_settlement_point(self, date, end):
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
            assert df["Interval Start"].min() == pd.Timestamp(date).tz_localize(
                self.iso.default_timezone,
            )
            assert df["Interval End"].max() == pd.Timestamp(end).tz_localize(
                self.iso.default_timezone,
            ) + pd.Timedelta(minutes=50)

    """get_cop_adjustment_period_snapshot_60_day"""

    def _check_cop_adjustment_period_snapshot_60_day(self, df: pd.DataFrame) -> None:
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

    def test_get_cop_adjustment_period_snapshot_60_day_date(self):
        # Check the most recent date that data is available
        date = self.local_today() - pd.DateOffset(days=61)

        with api_vcr.use_cassette(
            f"test_get_cop_adjustment_period_snapshot_60_day_date_{date}.yaml",
        ):
            df = self.iso.get_cop_adjustment_period_snapshot_60_day(date)

        self._check_cop_adjustment_period_snapshot_60_day(df)
        assert df["Interval Start"].min() == self.local_start_of_day(date)

        assert df["Interval Start"].max() == self.local_start_of_day(
            date,
        ) + pd.DateOffset(days=1) - pd.Timedelta(hours=1)

        assert df["RRS"].isnull().all()

        for col in [
            "RRSPFR",
            "RRSFFR",
            "RRSUFR",
            "ECRS",
            "Minimum SOC",
            "Maximum SOC",
            "Hour Beginning Planned SOC",
        ]:
            assert df[col].notnull().all()

    def test_get_cop_adjustment_period_snapshot_60_day_historical_date_range(self):
        start_date = self.local_start_of_today() - pd.DateOffset(days=500)
        end_date = start_date + pd.DateOffset(days=2)

        with api_vcr.use_cassette(
            f"test_get_cop_adjustment_period_snapshot_60_day_historical_date_range_{start_date.date()}_{end_date.date()}.yaml",
        ):
            df = self.iso.get_cop_adjustment_period_snapshot_60_day(
                start_date,
                end_date,
            )

        self._check_cop_adjustment_period_snapshot_60_day(df)

        assert df["Interval Start"].min() == start_date
        assert df["Interval Start"].max() == end_date - pd.Timedelta(hours=1)

        # Column only present in older data. We add it as null to keep columns same
        assert df["RRS"].isnull().all()

    def test_get_cop_adjustment_period_snapshot_60_day_missing_columns_are_null(self):
        # This is an early date when many columns were not present
        date = "2015-01-01"

        with api_vcr.use_cassette(
            f"test_get_cop_adjustment_period_snapshot_60_day_missing_columns_are_null_{date}.yaml",
        ):
            df = self.iso.get_cop_adjustment_period_snapshot_60_day(date)

        self._check_cop_adjustment_period_snapshot_60_day(df)

        # Column not present in older data. We add it as null to keep columns same
        for col in [
            "RRSPFR",
            "RRSFFR",
            "RRSUFR",
            "ECRS",
            "Minimum SOC",
            "Maximum SOC",
            "Hour Beginning Planned SOC",
        ]:
            assert df[col].isnull().all()

        assert df["RRS"].notna().all()

        assert df["Interval Start"].min() == self.local_start_of_day(date)
        assert df["Interval Start"].max() == self.local_start_of_day(
            date,
        ) + pd.DateOffset(days=1) - pd.Timedelta(hours=1)

    """get_system_load_charging_4_seconds"""

    def _check_system_load_charging_4_seconds(self, df: pd.DataFrame) -> None:
        assert df.columns.tolist() == [
            "Time",
            "System Demand",
            "ESR Charging MW",
        ]

        assert df.dtypes["Time"] == "datetime64[ns, US/Central]"
        assert df.dtypes["System Demand"] == "float64"
        assert df.dtypes["ESR Charging MW"] == "float64"

    def test_get_system_load_charging_dst_end(self):
        # ERCOT's API returns nothing for recent dates, so the date is fixed
        start_date = pd.Timestamp("2025-11-02 00:00:00").tz_localize(
            self.iso.default_timezone,
        )
        end_date = start_date + pd.Timedelta(hours=6)

        with api_vcr.use_cassette("test_get_system_load_charging_dst_end.yaml"):
            data = self.iso.get_system_load_charging_4_seconds(start_date, end_date)

        self._check_system_load_charging_4_seconds(data)

        # Make sure the DST transition is handled correctly. There should be the same
        # time except with different offsets
        assert "2025-11-02 01:39:33-05:00" in list(data["Time"].astype(str))
        assert "2025-11-02 01:39:33-06:00" in list(data["Time"].astype(str))

        # No duplicates
        assert (data["Time"].value_counts() == 1).all()

        # This data is not exactly on even intervals
        assert start_date <= data["Time"].min() < start_date + pd.Timedelta(minutes=1)
        assert end_date - pd.Timedelta(minutes=1) < data["Time"].max() <= end_date
