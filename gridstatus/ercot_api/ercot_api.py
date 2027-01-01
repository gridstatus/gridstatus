import argparse
import io
import json
import os
import random
import time
from enum import StrEnum
from zipfile import ZipFile

import pandas as pd
import requests
from requests import status_codes
from tqdm import tqdm

from gridstatus import utils
from gridstatus.base import (
    LATEST_NOT_SUPPORTED,
    Markets,
    NoDataFoundException,
    NotSupported,
)
from gridstatus.decorators import support_date_range
from gridstatus.ercot import (
    CAPPED_TO_LEGACY_COLUMNS,
    ELECTRICAL_BUS_LOCATION_TYPE,
    SIXTY_DAY_DAM_DISCLOSURE_FILE_PREFIXES,
    Ercot,
)
from gridstatus.ercot_60d_utils import CurveOutputFormat
from gridstatus.ercot_api.api_parser import _timestamp_parser, parse_all_endpoints
from gridstatus.ercot_constants import (
    LOAD_FORECAST_BY_MODEL_COLUMNS,
    SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    SOLAR_ACTUAL_AND_FORECAST_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
    WIND_ACTUAL_AND_FORECAST_COLUMNS,
)
from gridstatus.gs_logging import logger

# API to hit with subscription key to get token
TOKEN_URL = "https://ercotb2c.b2clogin.com/ercotb2c.onmicrosoft.com/B2C_1_PUBAPI-ROPC-FLOW/oauth2/v2.0/token"

PUBLIC_BASE_URL = "https://api.ercot.com/api/public-reports"
ESR_BASE_URL = "https://api.ercot.com/api/public-data"


class APITypeEnum(StrEnum):
    PUBLIC_API = "public"
    ESR_API = "esr"


# How long a token lasts for before needing to be refreshed
TOKEN_EXPIRATION_SECONDS = 3600

# Timeout for API requests in seconds (connect, read)
CONNECT_TIMEOUT_SECONDS = 10
READ_TIMEOUT_SECONDS = 15
REQUEST_TIMEOUT = (CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS)
# ERCOT took 21 to 37 seconds to start sending a download of 582 documents
BULK_DOWNLOAD_READ_TIMEOUT_SECONDS = 90

# Number of historical links to fetch at once. The max is 1_000
DEFAULT_HISTORICAL_SIZE = 1_000
# The longest wait for a rate limit's Retry-After header to allow
MAX_RATE_LIMIT_WAIT_SECONDS = 60

# Number of results to fetch per page. It's not clear what the max is (1_000_000 works)
DEFAULT_PAGE_SIZE = 100_000

# Number of days in past when we should use the historical method
# NOTE: this seems to vary per dataset. If you get an error about no data available and
# your date is less than this many days in the past, try decreasing this number to
# search for historical data more recently.
HISTORICAL_DAYS_THRESHOLD = 90


# This file contains the full list of endpoints and their parameters
# "https://raw.githubusercontent.com/ercot/api-specs/main/pubapi/pubapi-apim-api.json"
# Get the directory containing the current file (ercot_api.py)
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PUBLIC_ENDPOINTS_MAP_FILE = os.path.join(CURRENT_DIR, "pubapi-apim-api.json")
ESR_ENDPOINTS_MAP_FILE = os.path.join(CURRENT_DIR, "esrapi-apim-api.json")

# https://data.ercot.com/data-product-archive/NP4-188-CD
AS_PRICES_ENDPOINT = "/np4-188-cd/dam_clear_price_for_cap"

# We only use the historical API for AS REPORTS because those downloads are easier
# to parse (all the files are included in one zip file)
# https://data.ercot.com/data-product-archive/NP3-911-ER
AS_REPORTS_DAM_EMIL_ID = "np3-911-er"

# https://data.ercot.com/data-product-archive/NP3-906-EX
AS_REPORTS_SCED_EMIL_ID = "np3-906-ex"

# https://data.ercot.com/data-product-archive/NP3-910-ER
TWO_DAY_RT_GEN_LOAD_REPORTS_EMIL_ID = "np3-910-er"

# https://data.ercot.com/data-product-archive/NP4-33-CD
AS_PLAN_ENDPOINT = "/np4-33-cd/dam_as_plan"

#  https://data.ercot.com/data-product-archive/NP6-788-CD
LMP_BY_SETTLEMENT_POINT_ENDPOINT = "/np6-788-cd/lmp_node_zone_hub"

# https://data.ercot.com/data-product-archive/NP6-787-CD
LMP_BY_BUS_ENDPOINT = "/np6-787-cd/lmp_electrical_bus"

# https://data.ercot.com/data-product-archive/NP3-233-CD
HOURLY_RESOURCE_OUTAGE_CAPACITY_REPORTS_ENDPOINT = "/np3-233-cd/hourly_res_outage_cap"

# https://data.ercot.com/data-product-archive/NP4-183-CD
DAM_LMP_ENDPOINT = "/np4-183-cd/dam_hourly_lmp"

# https://data.ercot.com/data-product-archive/NP4-191-CD
SHADOW_PRICES_DAM_ENDPOINT = "/np4-191-cd/dam_shadow_prices"

# https://data.ercot.com/data-product-archive/NP6-86-CD
SHADOW_PRICES_SCED_ENDPOINT = "/np6-86-cd/shdw_prices_bnd_trns_const"

# Wind Power Production - Hourly Averaged Actual and Forecasted Values
# https://data.ercot.com/data-product-archive/NP4-732-CD
HOURLY_WIND_POWER_PRODUCTION_ENDPOINT = "/np4-732-cd/wpp_hrly_avrg_actl_fcast"


# Wind Power Production - Hourly Averaged Actual and Forecasted Values by Geographical Region
# https://data.ercot.com/data-product-archive/NP4-742-CD
HOURLY_WIND_POWER_PRODUCTION_BY_GEOGRAPHICAL_REGION_ENDPOINT = (
    "/np4-742-cd/wpp_hrly_actual_fcast_geo"
)

# Solar Power Production - Hourly Averaged Actual and Forecasted Values
# https://data.ercot.com/data-product-archive/NP4-737-CD
HOURLY_SOLAR_POWER_PRODUCTION_ENDPOINT = "/np4-737-cd/spp_hrly_avrg_actl_fcast"


# Solar Power Production - Hourly Averaged Actual and Forecasted Values by Geographical Region
# https://data.ercot.com/data-product-archive/NP4-745-CD
HOURLY_SOLAR_POWER_PRODUCTION_BY_GEOGRAPHICAL_REGION_ENDPOINT = (
    "/np4-745-cd/spp_hrly_actual_fcast_geo"
)

# Load Distribution Factors
# https://data.ercot.com/data-product-archive/NP4-159-CD
LOAD_DISTRIBUTION_FACTORS_ENDPOINT = "/np4-159-cd/load_distribution_factors"

# Seven-Day Load Forecast by Model and Weather Zone
# https://data.ercot.com/data-product-archive/NP3-565-CD
LOAD_FORECAST_BY_MODEL_ENDPOINT = "/np3-565-cd/lf_by_model_weather_zone"

# Intra-Hour Load Forecast by Weather Zone
# https://data.ercot.com/data-product-archive/NP3-562-CD
INTRA_HOUR_LOAD_FORECAST_BY_WEATHER_ZONE_ENDPOINT = "/np3-562-cd/ih_load_fcast_by_wzn"
# The archive serves at most this many documents per bulk download request.
INTRA_HOUR_LOAD_FORECAST_BY_WEATHER_ZONE_DOWNLOAD_LIMIT = 50

# Actual System Load by Weather Zone
# https://data.ercot.com/data-product-archive/NP6-345-CD
ACTUAL_SYSTEM_LOAD_BY_WEATHER_ZONE_ENDPOINT = "/np6-345-cd/act_sys_load_by_wzn"

# Actual System Load by Forecast Zone
# https://data.ercot.com/data-product-archive/NP6-346-CD
ACTUAL_SYSTEM_LOAD_BY_FORECAST_ZONE_ENDPOINT = "/np6-346-cd/act_sys_load_by_fzn"


# Settlement Point Price for each Settlement Point, produced from SCED LMPs every 15 minutes.
# https://data.ercot.com/data-product-archive/NP6-905-CD
SETTLEMENT_POINT_PRICE_REAL_TIME_15_MIN = "/np6-905-cd/spp_node_zone_hub"

# Day ahead settlement point prices
# https://data.ercot.com/data-product-archive/NP4-190-CD
SPP_DAY_AHEAD_HOURLY = "/np4-190-cd/dam_stlmnt_pnt_prices"


# For the disclosure files, any of the files that are in the zipfile will return
# the same zipfile.
# DAM 60 Day Load Resource AS Offers
# https://data.ercot.com/data-product-archive/NP3-966-ER
DAM_60_DAY_LOAD_RESOURCES_AS_OFFERS_ENDPOINT = "/np3-966-er/60_dam_load_res_as_offers"

# DAM 60 Day Gen Resource AS Offers
# https://data.ercot.com/data-product-archive/NP3-966-ER
DAM_60_DAY_GEN_RESOURCES_AS_OFFERS_ENDPOINT = "/np3-966-er/60_dam_gen_res_as_offers"

# SCED 60 Day SCED SMNE
# https://data.ercot.com/data-product-archive/NP3-965-ER
SCED_60_DAY_SMNE_ENDPOINT = "/np3-965-er/60_sced_smne_gen_res"

# Indicative LMP
# https://data.ercot.com/data-product-archive/NP6-970-CD
INDICATIVE_LMP_BY_SETTLEMENT_POINT_ENDPOINT = "/np6-970-cd/rtd_lmp_node_zone_hub"

# https://data.ercot.com/data-product-archive/NP1-301
COP_ADJUSTMENT_PERIOD_SNAPSHOT_ENDPOINT = "/np1-301/60_cop_adj_period_snapshot"

# DAM Aggregated Ancillary Service Offer Curve
# https://data.ercot.com/data-product-archive/NP4-19-CD
# Not exposed as a delivery-date filterable public API endpoint; archive only.
DAM_ASDC_AGGREGATED_EMIL_ID = "np4-19-cd"
DAM_ASDC_AGGREGATED_ENDPOINT = f"/{DAM_ASDC_AGGREGATED_EMIL_ID}"

ESR_ENDPOINT = "/rptesr-m/4_sec_esr_charging_mw"


def is_60_day_dam_disclosure(zip_file: ZipFile) -> bool:
    """Whether the archive document holds every 60-day DAM disclosure file."""
    names = zip_file.namelist()
    return all(
        any(prefix in name for name in names)
        for prefix in SIXTY_DAY_DAM_DISCLOSURE_FILE_PREFIXES.values()
    )


def is_60_day_sced_disclosure(zip_file: ZipFile) -> bool:
    """Whether the archive document holds every file that all 60-day SCED disclosures
    have."""
    names = [name.replace(" ", "_") for name in zip_file.namelist()]
    return all(
        any(prefix in name for name in names)
        for prefix in [
            "60d_Load_Resource_Data_in_SCED",
            "60d_SCED_Gen_Resource_Data",
            "60d_SCED_SMNE_GEN_RES",
        ]
    )


class ErcotAPI:
    """
    Class to authenticate with and make requests to the ERCOT Data API (api.ercot.com)

    WARNING: the API appears to be a WIP and may change without notice.

    To authenticate, you need a username and password plus a subscription key.

    To register, create an account here: https://apiexplorer.ercot.com/
    To obtain a subscription key, follow the instructions here: https://developer.ercot.com/applications/pubapi/ERCOT%20Public%20API%20Registration%20and%20Authentication/
    """

    default_timezone = "US/Central"

    def __init__(
        self,
        username: str | None = None,
        password: str | None = None,
        public_subscription_key: str | None = None,
        esr_subscription_key: str | None = None,
        sleep_seconds: float = 0.2,
        max_retries: int = 3,
        batch_size: int = 1000,
    ):
        self.username = username or os.getenv("ERCOT_API_USERNAME")
        self.password = password or os.getenv("ERCOT_API_PASSWORD")
        self.public_subscription_key = public_subscription_key or os.getenv(
            "ERCOT_PUBLIC_API_SUBSCRIPTION_KEY",
        )
        self.esr_subscription_key = esr_subscription_key or os.getenv(
            "ERCOT_ESR_API_SUBSCRIPTION_KEY",
        )

        if not all(
            [
                self.username,
                self.password,
                self.public_subscription_key or self.esr_subscription_key,
            ],
        ):
            raise ValueError(
                "Username, password, and subscription key must be provided or set as environment variables",
            )

        self.client_id = "fec253ea-0d06-4272-a5e6-b478baeecd70"  # From the docs
        self.public_endpoints_map = self._get_public_endpoints_map()
        self.esr_endpoints_map = self._get_esr_endpoints_map()
        self.token_url = TOKEN_URL
        self.token = None
        self.token_expiry = None
        self.ercot = Ercot()

        self.sleep_seconds = sleep_seconds
        self.initial_delay = min(max(0.1, sleep_seconds), 60.0)
        self.max_retries = min(max(0, max_retries), 10)
        # maximum batch size support by ERCOT API is 1000
        self.batch_size = min(max(1, batch_size), 1_000)

    def _local_start_of_today(self):
        return pd.Timestamp("now", tz=self.default_timezone).floor("d")

    def _handle_end_date(self, date, end, days_to_add_if_no_end):
        """
        Handles a provided end date by either

        1. Using the provided end date converted to the default timezone
        2. Adding the number of days to the date and converting to the default timezone
        """
        if end:
            end = utils._handle_date(end, tz=self.default_timezone)
        else:
            end = date.normalize() + pd.DateOffset(days=days_to_add_if_no_end)

        return end

    def _daily_report_window(
        self,
        date: pd.Timestamp,
        end: pd.Timestamp | None,
        days_until_posted: int,
    ) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The range of post times that holds the reports for every operating day from
        date up to end, for a report posted once a day the given number of days after
        the operating day. Only the days matter, since the hour of the post has nothing
        to do with the hours that the report covers."""
        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)
        last_day = (end - pd.Timedelta(seconds=1)).normalize()
        return (
            date.normalize() + pd.DateOffset(days=days_until_posted),
            last_day + pd.DateOffset(days=days_until_posted + 1),
        )

    def _is_in_repeated_hour(self, timestamp: str | pd.Timestamp) -> bool:
        """Whether the clock shows this time twice, on the day clocks fall back."""
        if not isinstance(timestamp, pd.Timestamp) or timestamp.tz is None:
            return False
        wall_clock = timestamp.tz_convert(self.default_timezone).tz_localize(None)
        return pd.isna(wall_clock.tz_localize(self.default_timezone, ambiguous="NaT"))

    def _wall_clock_range(
        self,
        start: str | pd.Timestamp,
        end: str | pd.Timestamp,
    ) -> tuple[str | pd.Timestamp, str | pd.Timestamp]:
        """The range to ask ERCOT for, which filters on the wall clock without an
        offset. A range that covers part of both 1 AM hours has to ask for the whole
        hour. The answer then has rows outside of the range, which callers drop."""
        if self._is_in_repeated_hour(start) and start.dst():
            start = start.tz_convert("UTC").floor("h").tz_convert(start.tz)
        if self._is_in_repeated_hour(end) and not end.dst():
            end = end.tz_convert("UTC").floor("h").tz_convert(end.tz)
            end += pd.Timedelta(hours=1)
        return start, end

    def _get_by_sced_timestamp(
        self,
        endpoint: str,
        date: pd.Timestamp,
        end: pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        sced_timestamp_from, sced_timestamp_to = self._wall_clock_range(date, end)
        return self.hit_ercot_api(
            endpoint=endpoint,
            page_size=DEFAULT_PAGE_SIZE,
            verbose=verbose,
            SCEDTimestampFrom=sced_timestamp_from,
            SCEDTimestampTo=sced_timestamp_to,
        )

    def _keep_sced_timestamps(
        self,
        data: pd.DataFrame,
        date: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        in_range = (data["SCED Timestamp"] >= date) & (data["SCED Timestamp"] < end)
        if not in_range.any():
            raise NoDataFoundException(f"No SCED runs from {date} to {end}")
        return data[in_range].reset_index(drop=True)

    def get_token(self):
        payload = {
            "grant_type": "password",
            "username": self.username,
            "password": self.password,
            "response_type": "id_token",
            "scope": "openid fec253ea-0d06-4272-a5e6-b478baeecd70 offline_access",
            "client_id": self.client_id,
        }

        response = requests.post(
            self.token_url,
            data=payload,
            timeout=REQUEST_TIMEOUT,
        )
        # Only the status goes in the error, since the body can hold credentials
        error_message = f"Failed to obtain token (HTTP {response.status_code})"
        if response.status_code != status_codes.codes.OK:
            raise Exception(error_message)

        response_data = response.json()

        if "id_token" in response_data:
            self.token = response_data["id_token"]
            self.token_expiry = time.time() + TOKEN_EXPIRATION_SECONDS

        else:
            raise Exception(error_message)

    def refresh_token_if_needed(self):
        if not self.token or time.time() >= self.token_expiry:
            self.get_token()

    def headers(self, api: APITypeEnum = APITypeEnum.PUBLIC_API) -> dict[str, str]:
        self.refresh_token_if_needed()

        # Both forms of authentication are required
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Ocp-Apim-Subscription-Key": self.public_subscription_key
            if api == APITypeEnum.PUBLIC_API
            else self.esr_subscription_key,
        }

        return headers

    def make_api_call(
        self,
        url: str,
        api_params: dict | None = None,
        parse_json: bool = True,
        method: str = "GET",
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
        read_timeout: int = READ_TIMEOUT_SECONDS,
    ):
        logger.info(
            f"Requesting url: {url} with params: {api_params}",
        )

        # make request with exponential backoff retry strategy
        # Retries on rate limiting (HTTP 429), server errors (HTTP 5xx) and read
        # timeouts.
        # Connect timeouts raise immediately.
        retries = 0
        delay = self.initial_delay
        reason = ""
        while retries <= self.max_retries:
            # ERCOT says how long a rate limit lasts in the Retry-After header
            wait = None
            try:
                if method == "POST":
                    response = requests.post(
                        url,
                        headers=self.headers(api=api),
                        json=api_params,
                        timeout=(CONNECT_TIMEOUT_SECONDS, read_timeout),
                    )
                else:
                    response = requests.get(
                        url,
                        headers=self.headers(api=api),
                        params=api_params,
                        timeout=(CONNECT_TIMEOUT_SECONDS, read_timeout),
                    )

                if response.status_code == status_codes.codes.OK:
                    if parse_json:
                        return response.json()
                    else:
                        return response.content
                elif response.status_code == status_codes.codes.TOO_MANY_REQUESTS:
                    reason = "Rate-limited"
                    retry_after = response.headers.get("Retry-After", "")
                    if retry_after.isdigit():
                        wait = min(int(retry_after), MAX_RATE_LIMIT_WAIT_SECONDS)
                elif (
                    response.status_code >= status_codes.codes.INTERNAL_SERVER_ERROR
                    and retries < self.max_retries
                ):
                    reason = f"Server error {response.status_code}"
                else:
                    response.raise_for_status()

            except requests.exceptions.ReadTimeout:
                reason = "Read timeout"

            retries += 1
            if retries > self.max_retries:
                raise RuntimeError(
                    f"Error: Failed after {self.max_retries} retries for"
                    f" {url} with params {api_params}",
                )

            # Retry-After can say 1 second while a longer limit still applies, so
            # never wait less than the backoff delay
            wait = max(wait or 0, delay)
            logger.warning(
                f"Warn: {reason}: waiting {wait} seconds before retry"
                f" {retries}/{self.max_retries}"
                f" requesting url: {url} with params: {api_params}",
            )
            time.sleep(wait + random.uniform(0, wait * 0.1))
            delay *= 2

    def _download_zip(self, url: str) -> ZipFile:
        return ZipFile(io.BytesIO(self.make_api_call(url, parse_json=False)))

    def get_public_reports(self):
        # General information about the public reports
        return self.make_api_call(PUBLIC_BASE_URL)

    def get_wind_actual_and_forecast_hourly(self, date, end=None, verbose=False):
        """Get Wind Power Production - Hourly Averaged Actual and Forecasted Values

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with hourly wind power production reports
        """
        return self._get_wind_actual_and_forecast_hourly(
            endpoint=HOURLY_WIND_POWER_PRODUCTION_ENDPOINT,
            date=date,
            end=end,
            columns=WIND_ACTUAL_AND_FORECAST_COLUMNS,
            verbose=verbose,
        )

    def get_wind_actual_and_forecast_by_geographical_region_hourly(
        self,
        date,
        end=None,
        verbose=False,
    ):
        """Get Wind Power Production - Hourly Averaged Actual and Forecasted Values by
        Geographical Region

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with hourly wind power production reports
        """
        return self._get_wind_actual_and_forecast_hourly(
            endpoint=HOURLY_WIND_POWER_PRODUCTION_BY_GEOGRAPHICAL_REGION_ENDPOINT,
            date=date,
            end=end,
            columns=WIND_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
            verbose=verbose,
        )

    @support_date_range(frequency=None)
    def _get_wind_actual_and_forecast_hourly(
        self,
        endpoint: str,
        date,
        end=None,
        columns=None,
        verbose=False,
    ):
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        # Only use the historical API because it allows us to filter on posted time (
        # publish time)
        data = self.get_historical_data(
            endpoint=endpoint,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            include_source_filename=True,
        )

        return self._handle_wind_actual_and_forecast_hourly(
            data,
            columns=columns,
            verbose=verbose,
        )

    def _localize_publish_time(
        self,
        post_datetimes: pd.Series,
        source_filenames: pd.Series,
    ) -> pd.Series:
        """Localize posted datetimes. In the repeated hour after clocks fall back, ERCOT
        posts a second file with "xhr" in its name, sometimes at the same second. Those
        are in standard time."""
        posted_in_standard_time = source_filenames.astype(str).str.contains(
            "xhr",
            case=False,
            regex=False,
        )
        return pd.to_datetime(post_datetimes).dt.tz_localize(
            self.default_timezone,
            ambiguous=~posted_in_standard_time.to_numpy(),
        )

    def _handle_wind_actual_and_forecast_hourly(self, data, columns, verbose=False):
        data = Ercot().parse_doc(data, verbose=verbose)

        data["Publish Time"] = self._localize_publish_time(
            data["postDatetime"],
            data["_source_filename"],
        )

        data.columns = data.columns.str.replace("_", " ")

        data = (
            utils.move_cols_to_front(
                data,
                ["Interval Start", "Interval End", "Publish Time"],
            )
            .drop(columns=["Time", "postDatetime", "_source_filename"], errors="ignore")
            .sort_values(["Interval Start", "Publish Time"])
            .reset_index(drop=True)
        )

        data = Ercot()._rename_hourly_wind_or_solar_report(data)

        return data[columns]

    def get_solar_actual_and_forecast_hourly(self, date, end=None, verbose=False):
        """Get Solar Power Production - Hourly Averaged Actual and Forecasted Values

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with hourly solar power production reports
        """
        return self._get_solar_actual_and_forecast_hourly(
            endpoint=HOURLY_SOLAR_POWER_PRODUCTION_ENDPOINT,
            date=date,
            end=end,
            columns=SOLAR_ACTUAL_AND_FORECAST_COLUMNS,
            verbose=verbose,
        )

    def get_solar_actual_and_forecast_by_geographical_region_hourly(
        self,
        date,
        end=None,
        verbose=False,
    ):
        """Get Solar Power Production - Hourly Averaged Actual and Forecasted Values by
        Geographical Region

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with hourly wind power production reports
        """
        return self._get_solar_actual_and_forecast_hourly(
            endpoint=HOURLY_SOLAR_POWER_PRODUCTION_BY_GEOGRAPHICAL_REGION_ENDPOINT,
            date=date,
            end=end,
            columns=SOLAR_ACTUAL_AND_FORECAST_BY_GEOGRAPHICAL_REGION_COLUMNS,
            verbose=verbose,
        )

    @support_date_range(frequency=None)
    def _get_solar_actual_and_forecast_hourly(
        self,
        endpoint,
        date,
        end=None,
        columns=None,
        verbose=False,
    ):
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        # Only use the historical API because it allows us to filter on posted time (
        # publish time)
        data = self.get_historical_data(
            endpoint=endpoint,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            include_source_filename=True,
        )

        return self._handle_solar_actual_and_forecast_hourly(
            data,
            columns=columns,
            verbose=verbose,
        )

    def _handle_solar_actual_and_forecast_hourly(self, data, columns, verbose=False):
        data = Ercot().parse_doc(data, verbose=verbose)

        data["Publish Time"] = self._localize_publish_time(
            data["postDatetime"],
            data["_source_filename"],
        )

        data.columns = data.columns.str.replace("_", " ")

        data = (
            utils.move_cols_to_front(
                data,
                ["Interval Start", "Interval End", "Publish Time"],
            )
            .drop(columns=["Time", "postDatetime", "_source_filename"], errors="ignore")
            .sort_values(["Interval Start", "Publish Time"])
            .reset_index(drop=True)
        )

        data = Ercot()._rename_hourly_wind_or_solar_report(data)

        return data[columns]

    @support_date_range(frequency=None)
    def get_load_distribution_factors(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Load Distribution Factors.

        Hourly load forecast distribution factors for each load at each
        substation, from which Load at the Electrical Bus level can be calculated.
        ERCOT posts a new report only when the values change (seasonally or
        manually), and each report covers the seven days after it is posted.

        Arguments:
            date: the start of the publish time range to fetch reports for.
            end: the end of the publish time range to fetch reports for.
                Defaults to the start of the day after date.
            verbose: print verbose output. Defaults to False.

        Returns:
            A DataFrame with load distribution factors

        Source:
            https://www.ercot.com/mp/data-products/data-product-details?id=NP4-159-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=LOAD_DISTRIBUTION_FACTORS_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            # Only empty fields are missing. Older reports have a substation named NA,
            # which pandas would otherwise read as missing.
            read_csv_kwargs={"keep_default_na": False, "na_values": [""]},
        )

        # A report has about 1.5 million rows but only 169 distinct hours, so parse
        # each distinct hour once and map the results back to the rows
        hour_index = pd.MultiIndex.from_frame(data[["LdfDate", "LdfHour", "DSTFlag"]])
        distinct_hours = hour_index.unique()
        parsed_hours = self.ercot.parse_doc(
            distinct_hours.to_frame(index=False).rename(
                columns={"LdfDate": "DeliveryDate", "LdfHour": "HourEnding"},
            ),
            verbose=verbose,
        ).sort_index()
        hour_positions = distinct_hours.get_indexer(hour_index)
        data["Interval Start"] = parsed_hours["Interval Start"].array.take(
            hour_positions,
        )
        data["Interval End"] = parsed_hours["Interval End"].array.take(hour_positions)

        # Assume daylight time for a report posted during the repeated hour
        data["Publish Time"] = pd.to_datetime(data["postDatetime"]).dt.tz_localize(
            self.default_timezone,
            ambiguous=True,
        )

        # Reports posted before December 2016 name the factor LoadDistributionFactor,
        # so a range spanning the rename has both columns, each null for the other
        if "LoadDistributionFactor" in data.columns:
            data["DistributionFactor"] = (
                data["DistributionFactor"].fillna(data["LoadDistributionFactor"])
                if "DistributionFactor" in data.columns
                else data["LoadDistributionFactor"]
            )

        data = data.rename(
            columns={
                "SubStation": "Substation",
                "LoadID": "Load ID",
                "DistributionFactor": "Distribution Factor",
                "MVARDistributionFactor": "MVAR Distribution Factor",
                "MRIDLoad": "MRID Load",
            },
        )

        return (
            data[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "Substation",
                    "Load ID",
                    "Distribution Factor",
                    "MVAR Distribution Factor",
                    "MRID Load",
                ]
            ]
            .sort_values(["Interval Start", "Publish Time", "Substation", "Load ID"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_load_forecast_by_model(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Seven-Day Load Forecast by Model and Weather Zone.

        Forecasted hourly demand by Model and Weather Zone as reported by ERCOT.
        Released every hour for the current day and the next 7.

        Arguments:
            date: the date to fetch reports for.
            end: the end date to fetch reports for. Defaults to None.
            verbose: print verbose output. Defaults to False.

        Returns:
            A DataFrame with load forecast by model data

        Source:
            https://www.ercot.com/mp/data-products/data-product-details?id=NP3-565-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=LOAD_FORECAST_BY_MODEL_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            include_source_filename=True,
        )

        data = Ercot().parse_doc(data, verbose=verbose)

        data["Publish Time"] = self._localize_publish_time(
            data["postDatetime"],
            data["_source_filename"],
        )
        data = Ercot()._handle_load_forecast_by_model(data)

        return (
            utils.move_cols_to_front(
                data,
                ["Interval Start", "Interval End", "Publish Time", "Model"],
            )
            .drop(columns=["Time", "postDatetime"], errors="ignore")
            .sort_values(["Interval Start", "Publish Time", "Model"])
            .reset_index(drop=True)
        )[LOAD_FORECAST_BY_MODEL_COLUMNS]

    @support_date_range(frequency=None)
    def get_load_forecast_by_weather_zone_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the Intra-Hour Load Forecast by Weather Zone from the archive.

        Five-minute load forecast by weather zone for the next two hours from two
        models, E and A6. Returns every forecast published from `date` up to `end`,
        or through the end of the day when `end` is not given. The archive starts
        on March 26, 2026.

        Arguments:
            date: start of the publish time range.
            end: end of the publish time range. Defaults to None.
            verbose: print verbose output. Defaults to False.

        Returns:
            A DataFrame with five-minute load forecasts by weather zone and model.

        Source:
            https://www.ercot.com/mp/data-products/data-product-details?id=NP3-562-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=INTRA_HOUR_LOAD_FORECAST_BY_WEATHER_ZONE_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            include_source_filename=True,
            bulk_download_limit=INTRA_HOUR_LOAD_FORECAST_BY_WEATHER_ZONE_DOWNLOAD_LIMIT,
        )

        data["Publish Time"] = self._localize_publish_time(
            data["postDatetime"],
            data["_source_filename"],
        )

        return self.ercot._handle_load_forecast_by_weather_zone_5_min(
            data,
        ).sort_values(["Interval Start", "Publish Time", "Model"], ignore_index=True)

    @support_date_range(frequency=None)
    def get_load_by_weather_zone(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Actual System Load by Weather Zone.

        Hourly actual load by ERCOT weather zone, published once per operating
        day on the following day.

        Arguments:
            date: the operating day to fetch reports for.
            end: the end operating day (exclusive). Defaults to one day after date.
            verbose: print verbose output. Defaults to False.

        Returns:
            A DataFrame with hourly load by weather zone.

        Source:
            https://www.ercot.com/mp/data-products/data-product-details?id=NP6-345-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        if self._should_use_historical(date):
            # The archive is filtered by posted date, which runs the day after the
            # operating day
            posted_from, posted_to = self._daily_report_window(
                date,
                end,
                days_until_posted=1,
            )
            data = self.get_historical_data(
                endpoint=ACTUAL_SYSTEM_LOAD_BY_WEATHER_ZONE_ENDPOINT,
                start_date=posted_from,
                end_date=posted_to,
                verbose=verbose,
            )
        else:
            api_params = {
                "operatingDayFrom": date,
                # Subtract off one second to avoid including the end date
                "operatingDayTo": end - pd.Timedelta(seconds=1),
            }
            data = self.hit_ercot_api(
                endpoint=ACTUAL_SYSTEM_LOAD_BY_WEATHER_ZONE_ENDPOINT,
                page_size=DEFAULT_PAGE_SIZE,
                verbose=verbose,
                **api_params,
            )

        # Normalize the date column name to what Ercot.parse_doc expects.
        data = data.rename(columns={"OperatingDay": "DeliveryDate"})

        data = Ercot().parse_doc(data, verbose=verbose)

        # The live API returns camelCase columns capitalized to e.g. "FarWest",
        # while the historical archive returns "FAR_WEST" — normalize both.
        data = data.rename(
            columns={
                "Coast": "Coast",
                "East": "East",
                "FarWest": "Far West",
                "North": "North",
                "NorthC": "North Central",
                "SouthC": "South Central",
                "Southern": "Southern",
                "West": "West",
                "Total": "System Total",
                "COAST": "Coast",
                "EAST": "East",
                "FAR_WEST": "Far West",
                "NORTH": "North",
                "NORTH_C": "North Central",
                "SOUTH_C": "South Central",
                "SOUTHERN": "Southern",
                "WEST": "West",
                "TOTAL": "System Total",
            },
        )

        columns = (
            ["Time", "Interval Start", "Interval End"]
            + Ercot()._weather_zone_column_name_order()
            + ["System Total"]
        )

        return (
            utils.move_cols_to_front(data, columns)
            .sort_values("Interval Start")
            .reset_index(drop=True)[columns]
        )

    @support_date_range(frequency=None)
    def get_load_by_forecast_zone(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Actual System Load by Forecast Zone.

        Hourly actual load by ERCOT forecast zone (North, South, West, Houston),
        published once per operating day on the following day.

        Arguments:
            date: the operating day to fetch reports for.
            end: the end operating day (exclusive). Defaults to one day after date.
            verbose: print verbose output. Defaults to False.

        Returns:
            A DataFrame with hourly load by forecast zone.

        Source:
            https://www.ercot.com/mp/data-products/data-product-details?id=NP6-346-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        if self._should_use_historical(date):
            # The archive is filtered by posted date, which runs the day after the
            # operating day
            posted_from, posted_to = self._daily_report_window(
                date,
                end,
                days_until_posted=1,
            )
            data = self.get_historical_data(
                endpoint=ACTUAL_SYSTEM_LOAD_BY_FORECAST_ZONE_ENDPOINT,
                start_date=posted_from,
                end_date=posted_to,
                verbose=verbose,
            )
        else:
            api_params = {
                "operatingDayFrom": date,
                # Subtract off one second to avoid including the end date
                "operatingDayTo": end - pd.Timedelta(seconds=1),
            }
            data = self.hit_ercot_api(
                endpoint=ACTUAL_SYSTEM_LOAD_BY_FORECAST_ZONE_ENDPOINT,
                page_size=DEFAULT_PAGE_SIZE,
                verbose=verbose,
                **api_params,
            )

        # Normalize the date column name to what Ercot.parse_doc expects.
        data = data.rename(columns={"OperatingDay": "DeliveryDate"})

        data = Ercot().parse_doc(data, verbose=verbose)

        # The live API returns capitalized columns like "North", while the
        # historical archive returns "NORTH" — normalize both to uppercase
        # to match Ercot.get_load_by_forecast_zone.
        data = data.rename(
            columns={
                "North": "NORTH",
                "South": "SOUTH",
                "West": "WEST",
                "Houston": "HOUSTON",
                "Total": "TOTAL",
            },
        )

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

        return (
            utils.move_cols_to_front(data, columns)
            .sort_values("Interval Start")
            .reset_index(drop=True)[columns]
        )

    def get_as_prices(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Ancillary Services Prices

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with ancillary services prices as the columns
        """
        data = self.get_mcpc_data(date, end=end, verbose=verbose)
        return self._handle_as_prices(data, verbose=verbose)

    @support_date_range(frequency=None)
    def get_mcpc_data(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        if self._should_use_historical(date):
            # The historical API filters by posted date and this data is day-ahead
            posted_from, posted_to = self._daily_report_window(
                date,
                end,
                days_until_posted=-1,
            )
            data = self.get_historical_data(
                endpoint=AS_PRICES_ENDPOINT,
                start_date=posted_from,
                end_date=posted_to,
                verbose=verbose,
            )
        else:
            api_params = {
                "deliveryDateFrom": date,
                # Subtract off one second to avoid including the end date
                "deliveryDateTo": end - pd.Timedelta(seconds=1),
            }

            data = self.hit_ercot_api(
                endpoint=AS_PRICES_ENDPOINT,
                page_size=DEFAULT_PAGE_SIZE,
                verbose=verbose,
                # We do not need to add 1 day because this API filters by
                # delivery date
                **api_params,
            )

        return data

    def _handle_as_prices(
        self,
        data: pd.DataFrame,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if data.empty:
            raise NoDataFoundException("No ancillary services prices found")

        data = self.ercot.parse_doc(data, verbose=verbose)
        data = self.ercot._finalize_as_price_df(data, pivot=True)

        return (
            data.sort_values(["Interval Start"])
            .drop(columns=["Time"])
            .reset_index(
                drop=True,
            )
        )

    def get_mcpc_dam(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Market Clearing Price for Capacity (MCPC) Day-Ahead Market

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with MCPC prices in a long format (column for
             AS Type)
        """
        data = self.get_mcpc_data(date, end=end, verbose=verbose)
        return self._handle_mcpc_data(data, verbose=True)

    def _handle_mcpc_data(
        self,
        data: pd.DataFrame,
        verbose: bool = False,
    ) -> pd.DataFrame:
        data = self.ercot.parse_doc(data, verbose=verbose)
        return self.ercot._handle_mcpc_dam_df(data)

    @support_date_range(frequency=None)
    def get_dam_asdc_aggregated(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get DAM Aggregated Ancillary Service Offer Curve (NP4-19-CD).

        Contains the aggregated offer curve (price/quantity pairs) per
        ancillary service type for each hour of the next day's delivery,
        published once per DAM run. Covers REGDN, REGUP, RRSPF, RRSFF, RRSUF,
        ECRSS, and ECRSM.

        This dataset is only available via the ERCOT data archive (not as a
        delivery-date filterable public API endpoint), so the archive is
        filtered by the DAM posted date, which runs the day before delivery.

        Arguments:
            date (str): the delivery date to fetch offer curves for.
            end (str, optional): the end delivery date. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with columns Interval Start,
            Interval End, AS Type, Price, and Quantity.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        # The archive filters by posted datetime, which is the day before the
        # delivery date (DAM runs the day before).
        posted_from, posted_to = self._daily_report_window(
            date,
            end,
            days_until_posted=-1,
        )
        data = self.get_historical_data(
            endpoint=DAM_ASDC_AGGREGATED_ENDPOINT,
            start_date=posted_from,
            end_date=posted_to,
            verbose=verbose,
        )

        return self.ercot._handle_dam_asdc_aggregated(data)

    @support_date_range(frequency=None)
    def get_as_reports(self, date, end=None, verbose=False):
        """Get Ancillary Services Reports. Data contains 48 hours disclosures

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with ancillary services reports
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # This method is not supported starting with the file published on 2025-12-08
        # (with data for 2025-12-06)
        if date >= pd.Timestamp("2025-12-06", tz=self.default_timezone):
            raise ValueError(
                "This method is not supported starting with the file published on 2025-12-08 (with data for 2025-12-06) because the data significantly changed with the launch of ERCOT RTC+B. Please use get_as_reports_dam on or after this date.",
            )

        # Published with a 2-day delay
        report_date, end = self._daily_report_window(date, end, days_until_posted=2)

        links_and_posted_datetimes = self._get_historical_data_links(
            emil_id=AS_REPORTS_DAM_EMIL_ID,
            start_date=report_date,
            end_date=end,
            verbose=verbose,
        )

        urls = [tup[0] for tup in links_and_posted_datetimes]

        dfs = [
            self.ercot._handle_as_reports_file(
                self._download_zip(url),
                verbose=verbose,
            )
            for url in urls
        ]

        if not dfs:
            raise NoDataFoundException(
                f"No {AS_REPORTS_DAM_EMIL_ID} archives found for {report_date} to {end}",
            )

        return (
            pd.concat(dfs)
            .reset_index(drop=True)
            .drop(columns=["Time"])
            .sort_values("Interval Start")
        )

    @support_date_range(frequency=None)
    def get_as_reports_dam(self, date, end=None, verbose=False):
        """Get Day-Ahead Market Ancillary Services Reports.

        Published with a 2 day delay around 3am central.

        Contains cleared, self-arranged, and bid curve data for each AS product.

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with DAM ancillary services reports
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Published with a 2-day delay
        report_date, end = self._daily_report_window(date, end, days_until_posted=2)

        links_and_posted_datetimes = self._get_historical_data_links(
            emil_id=AS_REPORTS_DAM_EMIL_ID,
            start_date=report_date,
            end_date=end,
            verbose=verbose,
        )

        urls = [tup[0] for tup in links_and_posted_datetimes]

        dfs = [
            self.ercot._handle_as_reports_dam_file(
                self._download_zip(url),
                verbose=verbose,
            )
            for url in urls
        ]

        if not dfs:
            raise NoDataFoundException(
                f"No {AS_REPORTS_DAM_EMIL_ID} archives found for {report_date} to {end}",
            )

        return (
            pd.concat(dfs)
            .reset_index(drop=True)
            .drop(columns=["Time"])
            .sort_values("Interval Start")
        )

    @support_date_range(frequency=None)
    def get_as_reports_sced(self, date, end=None, verbose=False):
        """Get 2-Day SCED Ancillary Service Disclosure Reports.

        Published with a 2 day delay around 3am central.

        Contains offer curves (MW offered and price) for each AS product
        at each SCED timestamp.

        Output columns: SCED Timestamp, AS Type, Offer Curve

        Arguments:
            date (str): the date to fetch reports for.
            end (str, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with SCED ancillary services offers
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Published with a 2-day delay
        report_date, end = self._daily_report_window(date, end, days_until_posted=2)

        links_and_posted_datetimes = self._get_historical_data_links(
            emil_id=AS_REPORTS_SCED_EMIL_ID,
            start_date=report_date,
            end_date=end,
            verbose=verbose,
        )

        urls = [tup[0] for tup in links_and_posted_datetimes]

        dfs = [
            self.ercot._handle_as_reports_sced_file(
                self._download_zip(url),
                verbose=verbose,
            )
            for url in urls
        ]

        if not dfs:
            raise NoDataFoundException(
                f"No {AS_REPORTS_SCED_EMIL_ID} archives found for {report_date} to {end}",
            )

        return pd.concat(dfs).reset_index(drop=True).sort_values("SCED Timestamp")

    def _get_2_day_rt_gen_load_reports(
        self,
        date,
        end=None,
        product: str = "gen",
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Published with a 2-day delay
        report_date, end = self._daily_report_window(date, end, days_until_posted=2)

        links_and_posted_datetimes = self._get_historical_data_links(
            emil_id=TWO_DAY_RT_GEN_LOAD_REPORTS_EMIL_ID,
            start_date=report_date,
            end_date=end,
            verbose=verbose,
        )

        urls = [tup[0] for tup in links_and_posted_datetimes]

        dfs = []
        for url in urls:
            content = self.make_api_call(url, parse_json=False)
            dfs.append(
                self.ercot._handle_2_day_rt_gen_load_reports_file(
                    content,
                    product=product,
                    verbose=verbose,
                ),
            )
            time.sleep(self.sleep_seconds)

        if not dfs:
            raise NoDataFoundException(
                f"No NP3-910-ER archives found for {report_date} to {end}",
            )

        return (
            pd.concat(dfs)
            .reset_index(drop=True)
            .sort_values(["SCED Timestamp", "Area"])
        )

    @support_date_range(frequency=None)
    def get_aggregate_gen_summary_2_day(self, date, end=None, verbose=False):
        """Get 2-Day Aggregate Generation Summary by disclosure area.

        Published with a 2 day delay around 3-4am central from NP3-910-ER.
        """
        return self._get_2_day_rt_gen_load_reports(
            date=date,
            end=end,
            product="gen",
            verbose=verbose,
        )

    @support_date_range(frequency=None)
    def get_aggregate_load_summary_2_day(self, date, end=None, verbose=False):
        """Get 2-Day Aggregate Load Summary by disclosure area.

        Published with a 2 day delay around 3-4am central from NP3-910-ER.
        """
        return self._get_2_day_rt_gen_load_reports(
            date=date,
            end=end,
            product="load",
            verbose=verbose,
        )

    @support_date_range(frequency=None)
    def get_aggregate_output_schedule_2_day(self, date, end=None, verbose=False):
        """Get 2-Day Aggregate Output Schedules by disclosure area.

        Published with a 2 day delay around 3-4am central from NP3-910-ER.
        """
        return self._get_2_day_rt_gen_load_reports(
            date=date,
            end=end,
            product="output_schedule",
            verbose=verbose,
        )

    @support_date_range(frequency=None)
    def get_as_plan(self, date, end=None, verbose=False):
        """Get Ancillary Service requirements by type and quantity for each hour of the
        current day plus the next 6 days.

        Arguments:
            date (str): the date to fetch plans for.
            end (str, optional): the end date to fetch plans for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with ancillary services plans
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if not end:
            end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=AS_PLAN_ENDPOINT,
            start_date=date,
            end_date=end,
            add_post_datetime=True,
            verbose=verbose,
        )

        df = Ercot().parse_doc(data)
        # Assume daylight time for a plan posted during the repeated hour
        df["Publish Time"] = pd.to_datetime(df["postDatetime"]).dt.tz_localize(
            self.default_timezone,
            ambiguous=True,
        )

        return Ercot()._handle_as_plan(df)

    @support_date_range(frequency=None)
    def get_lmp_by_settlement_point(self, date, end=None, verbose=False):
        """Get Locational Marginal Prices by Settlement Point

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with locational marginal prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        use_historical = self._should_use_historical(date)

        if use_historical:
            data = self.get_historical_data(
                endpoint=LMP_BY_SETTLEMENT_POINT_ENDPOINT,
                start_date=date,
                end_date=end,
                verbose=verbose,
            )
        else:
            data = self._get_by_sced_timestamp(
                endpoint=LMP_BY_SETTLEMENT_POINT_ENDPOINT,
                date=date,
                end=end,
                verbose=verbose,
            )

        if data.empty:
            raise NoDataFoundException(
                f"No settlement point prices from {date} to {end}",
            )

        data = self.ercot._handle_lmp_df(df=data, verbose=verbose)

        if not use_historical:
            data = self._keep_sced_timestamps(data, date, end)

        return data.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_indicative_lmp_by_settlement_point(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if not end:
            end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        df = self.get_historical_data(
            endpoint=INDICATIVE_LMP_BY_SETTLEMENT_POINT_ENDPOINT,
            start_date=date,
            end_date=end,
            bulk_download=True,
            verbose=verbose,
        )
        return self.ercot._handle_indicative_lmp_by_settlement_point(df)

    @support_date_range(frequency=None)
    def get_hourly_resource_outage_capacity(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get Hourly Resource Outage Capacity Reports. Fetches all reports
        published on the given date. Reports extend out 168 hours from the
        start of the day.

        Arguments:
            date (str, pd.Timestamp): the date to fetch reports for.
            end (str, pd.Timestamp, optional): the end date to fetch reports for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with hourly resource outage capacity reports
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=HOURLY_RESOURCE_OUTAGE_CAPACITY_REPORTS_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            add_post_datetime=True,
            include_source_filename=True,
            bulk_download=True,
        )

        data["Publish Time"] = self._localize_publish_time(
            data["postDatetime"],
            data["_source_filename"],
        )

        data = self.ercot.parse_doc(
            data,
            # there is no DST flag column and the data set ignores DST
            # so, we will default to assuming it is DST. We will also
            # set nonexistent times to NaT and drop them
            dst_ambiguous_default=True,
            nonexistent="NaT",
            verbose=verbose,
        ).dropna(subset=["Interval Start"])

        data = utils.move_cols_to_front(
            data,
            ["Interval Start", "Interval End", "Publish Time"],
        )

        return (
            self.ercot._handle_hourly_resource_outage_capacity_df(df=data)
            .sort_values(["Interval Start", "Publish Time"])
            .reset_index(drop=True)
            .drop(columns=["Time", "postDatetime", "_source_filename"])
        )

    @support_date_range(frequency=None)
    def get_lmp_by_bus(self, date, end=None, verbose=False):
        """Get the Locational Marginal Price for each Electrical Bus, normally produced
            by SCED every five minutes.

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
        Returns:
            pandas.DataFrame: A DataFrame with lmps by bus

        Data from https://data.ercot.com/data-product-archive/NP6-787-CD
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        use_historical = self._should_use_historical(date)

        if use_historical:
            data = self.get_historical_data(
                endpoint=LMP_BY_BUS_ENDPOINT,
                start_date=date,
                end_date=end,
                verbose=verbose,
            )
        else:
            data = self._get_by_sced_timestamp(
                endpoint=LMP_BY_BUS_ENDPOINT,
                date=date,
                end=end,
                verbose=verbose,
            )

        data = self._handle_lmp_by_bus(data, verbose=verbose)

        if not use_historical:
            data = self._keep_sced_timestamps(data, date, end)

        return data

    def _handle_lmp_by_bus(self, data, verbose=False):
        data = data.rename(columns=CAPPED_TO_LEGACY_COLUMNS)

        data = self.ercot._handle_sced_timestamp(data, verbose=verbose)

        data = data.rename(
            columns={
                "ElectricalBus": "Location",
                "UncappedLMP": "Uncapped LMP",
            },
        )
        data["Location Type"] = ELECTRICAL_BUS_LOCATION_TYPE
        data["Market"] = Markets.REAL_TIME_SCED.value

        # Only published from 2026-08-27 onward. Older data has no uncapped value.
        if "Uncapped LMP" not in data.columns:
            data["Uncapped LMP"] = pd.NA

        data["Uncapped LMP"] = pd.to_numeric(
            data["Uncapped LMP"],
            errors="coerce",
        ).astype("float64")

        data = utils.move_cols_to_front(
            data,
            [
                "Interval Start",
                "Interval End",
                "SCED Timestamp",
                "Market",
                "Location",
                "Location Type",
                "LMP",
                "Uncapped LMP",
            ],
        )

        return data.sort_values(["SCED Timestamp", "Location"]).reset_index(
            drop=True,
        )

    @support_date_range(frequency=None)
    def get_lmp_by_bus_dam(self, date, end=None, verbose=False):
        """
        Retrieves the hourly Day Ahead Market (DAM) Location Marginal Prices (LMPs)
        for the given date range.

        Data source: https://data.ercot.com/data-product-archive/NP4-183-CD
        (requires login)
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # The Ercot API needs to have a start and end filter date, so we must set it.
        # To ensure we get all the data for the given date, we set the end date to the
        # date plus one if it is not provided.
        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        # Historical data is filtered by posted date and this is day-ahead data
        posted_from, posted_to = self._daily_report_window(
            date,
            end,
            days_until_posted=-1,
        )
        data = self.get_historical_data(
            endpoint=DAM_LMP_ENDPOINT,
            start_date=posted_from,
            end_date=posted_to,
            verbose=verbose,
        )

        return self.parse_dam_doc(data)

    def parse_dam_doc(self, data: pd.DataFrame) -> pd.DataFrame:
        data = self.ercot.parse_doc(
            data.rename(
                columns={
                    "deliveryDate": "DeliveryDate",
                    "hourEnding": "HourEnding",
                    "busName": "BusName",
                },
            ),
        )

        return self.ercot._handle_lmp_by_bus_dam_df(data)

    @support_date_range(frequency=None)
    def get_shadow_prices_dam(self, date, end=None, verbose=False):
        """Get Day-Ahead Market Shadow Prices

        Arguments:
            date (str): the date to fetch shadow prices for.
            end (str, optional): the end date to fetch shadow prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with day-ahead market shadow prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # The Ercot API needs to have a start and end filter date, so we must set it.
        # To ensure we get all the data for the given date, we set the end date to the
        # date plus one if it is not provided.
        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        if self._should_use_historical(date):
            # The historical data is filtered by posted date, a day ahead
            posted_from, posted_to = self._daily_report_window(
                date,
                end,
                days_until_posted=-1,
            )
            data = self.get_historical_data(
                endpoint=SHADOW_PRICES_DAM_ENDPOINT,
                start_date=posted_from,
                end_date=posted_to,
                verbose=verbose,
            )
        else:
            # For non-historical data, we do not need to subtract a day because filter
            # by delivery date
            api_params = {
                "deliveryDateFrom": date,
                # Subtract off one second to avoid including the end date
                "deliveryDateTo": end - pd.Timedelta(seconds=1),
            }

            data = self.hit_ercot_api(
                endpoint=SHADOW_PRICES_DAM_ENDPOINT,
                page_size=DEFAULT_PAGE_SIZE,
                verbose=verbose,
                **api_params,
            )

        return self._handle_shadow_prices_dam(data, verbose=verbose)

    def _handle_shadow_prices_dam(self, data, verbose=False):
        data = self.ercot.parse_doc(data, verbose=verbose)
        return self.ercot._handle_shadow_prices_dam_df(data)

    @support_date_range(frequency=None)
    def get_shadow_prices_sced(self, date, end=None, verbose=False):
        """Get Real-Time Market Shadow Prices

        Arguments:
            date (str): the date to fetch shadow prices for.
            end (str, optional): the end date to fetch shadow prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with real-time market shadow prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # The Ercot API needs to have a start and end filter date, so we must set it.
        # To ensure we get all the data for the given date, we set the end date to the
        # date plus one if it is not provided.
        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        if self._should_use_historical(date):
            # Each file in the archive has the SCED runs of one hour and is posted
            # five minutes after that hour ends
            last_hour_end = end.tz_convert("UTC").ceil("h").tz_convert(end.tz)
            data = self.get_historical_data(
                endpoint=SHADOW_PRICES_SCED_ENDPOINT,
                start_date=date,
                end_date=last_hour_end + pd.Timedelta(hours=1),
                verbose=verbose,
            )
        else:
            data = self._get_by_sced_timestamp(
                endpoint=SHADOW_PRICES_SCED_ENDPOINT,
                date=date,
                end=end,
                verbose=verbose,
            )

        data = self._handle_shadow_prices_sced(data, verbose=verbose)
        return self._keep_sced_timestamps(data, date, end)

    def _handle_shadow_prices_sced(
        self,
        data: pd.DataFrame,
        verbose=False,
    ) -> pd.DataFrame:
        data = self.ercot._handle_sced_timestamp(data, verbose=verbose)
        data = data.rename(
            columns=self.ercot._shadow_prices_column_name_mapper(),
        )
        data = self.ercot._construct_limiting_facility_column(data)
        # Fill all empty strings in the dataframe with NaN
        data = data.replace("", pd.NA)

        data = utils.move_cols_to_front(
            data,
            [
                "Interval Start",
                "Interval End",
                "SCED Timestamp",
                "Constraint ID",
                "Constraint Name",
                "Contingency Name",
                "Limiting Facility",
            ],
        )

        return data.sort_values(["SCED Timestamp", "Constraint ID"]).reset_index(
            drop=True,
        )

    @support_date_range(frequency=None)
    def get_spp_real_time_15_min(self, date, end=None, verbose=False):
        """Get Real Time 15-Minute Settlement Point Prices

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with settlement point prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        data = self.get_historical_data(
            endpoint=SETTLEMENT_POINT_PRICE_REAL_TIME_15_MIN,
            # These offsets are necessary so the start and end records are correct
            start_date=date + pd.Timedelta(minutes=15),
            end_date=end + pd.Timedelta(minutes=15),
            verbose=verbose,
        )

        data = Ercot().parse_doc(data, verbose=verbose)

        data = Ercot()._finalize_spp_df(
            data,
            market=Markets.REAL_TIME_15_MIN,
            locations="ALL",
            location_type="ALL",
            verbose=verbose,
        )

        return data.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_spp_day_ahead_hourly(self, date, end=None, verbose=False):
        """Get Day Ahead Hourly Settlement Point Prices

        Arguments:
            date (str): the date to fetch prices for.
            end (str, optional): the end date to fetch prices for. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with settlement point prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)

        # This is published day-ahead
        posted_from, posted_to = self._daily_report_window(
            date,
            end,
            days_until_posted=-1,
        )

        data = self.get_historical_data(
            endpoint=SPP_DAY_AHEAD_HOURLY,
            start_date=posted_from,
            end_date=posted_to,
            verbose=verbose,
        )

        data = Ercot().parse_doc(data, verbose=verbose)

        data = Ercot()._finalize_spp_df(
            data,
            market=Markets.DAY_AHEAD_HOURLY,
            locations="ALL",
            location_type="ALL",
            verbose=verbose,
        )

        return data.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_60_day_dam_disclosure(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
        output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
    ) -> dict[str, pd.DataFrame]:
        """
        Get the 60-day DAM disclosure reports from ERCOT.

        Args:
            date (datetime-like): Start date for the query
            end (datetime-like, optional): End date for the query.
                Defaults to date + 1 day
            verbose (bool, optional): Whether to print progress messages. Defaults to
                False
            output_format: CurveOutputFormat.LIST (default) returns Python
                list-of-lists per curve cell. CurveOutputFormat.PG_ARRAY_AS_STRING returns
                PG array strings, using ~3x less peak memory.

        Returns:
            dict: Dictionary containing dataframes as values and keys:
                - "dam_gen_resource"
                - "dam_gen_resource_as_offers"
                - "dam_load_resource"
                - "dam_load_resource_as_offers"
                - "dam_energy_only_offer_awards"
                - "dam_energy_only_offers"
                - "dam_ptp_obligation_bid_awards"
                - "dam_ptp_obligation_bids"
                - "dam_energy_bid_awards"
                - "dam_energy_bids"
                - "dam_ptp_obligation_option"
                - "dam_ptp_obligation_option_awards"
                - "dam_esr" (when available, starting 2025-12-06)
                - "dam_esr_as_offers" (when available, starting 2025-12-06)
                - "dam_as_only_awards" (when available, starting 2025-12-06)
                - "dam_as_only_offers" (when available, starting 2025-12-06)

        NOTE: because data is delayed by 60 days, requesting data in the past 60 days
        will return no data.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Reports are delayed by 60 days
        date, end = self._daily_report_window(date, end, days_until_posted=60)

        df_list = []

        # Get data once since both endpoints return the same zipfile
        data_bytes = self.get_historical_data(
            endpoint=DAM_60_DAY_LOAD_RESOURCES_AS_OFFERS_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            read_as_csv=False,
        )

        # Process individual files from each zipfile
        for bytes in data_bytes:
            zip_file = ZipFile(bytes)

            # The archive also has supplemental documents that repost only some
            # files, such as the ones posted 2015-03-03 and 2017-05-23.
            if not is_60_day_dam_disclosure(zip_file):
                logger.info(
                    "Skipping a document without every 60-day DAM disclosure file: "
                    f"{sorted(zip_file.namelist())}",
                )
                continue

            # Process load resources
            processed_files = Ercot()._handle_60_day_dam_disclosure(
                z=zip_file,
                process=True,
                verbose=verbose,
                output_format=output_format,
            )
            df_list.append(processed_files)

        if not df_list:
            raise NoDataFoundException(
                f"No 60-day DAM disclosure found for {date} to {end}",
            )

        return self._concat_disclosures(df_list)

    def _concat_disclosures(
        self,
        disclosures: list[dict[str, pd.DataFrame]],
    ) -> dict[str, pd.DataFrame]:
        """Concat the dataframes for each key. ERCOT added files over time, so
        disclosures in the same range can have different keys."""
        keys = dict.fromkeys(key for disclosure in disclosures for key in disclosure)
        return {
            key: pd.concat(
                [disclosure[key] for disclosure in disclosures if key in disclosure],
            )
            for key in keys
        }

    @support_date_range(frequency=None)
    def get_60_day_sced_disclosure(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
        process: bool = True,
        output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
    ) -> dict[str, pd.DataFrame]:
        """
        Get the 60-day SCED disclosure reports from ERCOT.

        Args:
            date (datetime-like): Start date for the query
            end (datetime-like, optional): End date for the query.
                Defaults to date + 1 day
            verbose (bool, optional): Whether to print progress messages. Defaults to
                False
            output_format: CurveOutputFormat.LIST (default) returns Python
                list-of-lists per curve cell. CurveOutputFormat.PG_ARRAY_AS_STRING returns
                PG array strings, using ~3x less peak memory.

        Returns:
            dict: Dictionary containing dataframes as values and keys:
                - "sced_gen_resource"
                - "sced_load_resource"
                - "sced_smne"
                - "sced_esr" (when available)

        NOTE: because data is delayed by 60 days, requesting data in the past 60 days
        will return no data.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Reports are delayed by 60 days
        date, end = self._daily_report_window(date, end, days_until_posted=60)

        df_list = []

        # Get data once since both endpoints return the same zipfile
        data_bytes = self.get_historical_data(
            endpoint=SCED_60_DAY_SMNE_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            read_as_csv=False,
        )

        # Process individual files from each zipfile
        for bytes in data_bytes:
            zip_file = ZipFile(bytes)

            # The archive also has supplemental documents that repost only some
            # files, such as the ones posted 2026-02-05 and 2026-02-23.
            if not is_60_day_sced_disclosure(zip_file):
                logger.info(
                    "Skipping a document without every 60-day SCED disclosure file: "
                    f"{sorted(zip_file.namelist())}",
                )
                continue

            # Process load resources
            processed_files = Ercot()._handle_60_day_sced_disclosure(
                z=zip_file,
                process=process,
                verbose=verbose,
                output_format=output_format,
            )
            df_list.append(processed_files)

        if not df_list:
            raise NoDataFoundException(
                f"No 60-day SCED disclosure found for {date} to {end}",
            )

        return self._concat_disclosures(df_list)

    @support_date_range(frequency=None)
    def get_cop_adjustment_period_snapshot_60_day(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Reports are delayed by 60 days
        date, end = self._daily_report_window(date, end, days_until_posted=60)

        raw_data = self.get_historical_data(
            endpoint=COP_ADJUSTMENT_PERIOD_SNAPSHOT_ENDPOINT,
            start_date=date,
            end_date=end,
            verbose=verbose,
            read_as_csv=True,
            add_post_datetime=False,
        )

        data = Ercot().parse_doc(raw_data)

        return Ercot()._process_cop_adjustment_period_snapshot_60_day_data(data)

    @support_date_range(frequency=None)
    def get_system_load_charging_4_seconds(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._handle_end_date(date, end, days_to_add_if_no_end=1)
        api_params = {"AGCExecTimeFrom": date, "AGCExecTimeTo": end}

        data = self.hit_ercot_api(
            endpoint=ESR_ENDPOINT,
            api=APITypeEnum.ESR_API,
            **api_params,
        )

        # During the DST end transition, ERCOT publishes duplicate values like this:
        # AGCExecTime         DSTFlag AGCExecTimeUTC       SystemDemand ESRChargingMW
        # 2025-11-02T01:13:33 False   2025-11-02T07:13:33  42476.2188   2192.14233
        # 2025-11-02T01:13:33 True    2025-11-02T07:13:33  41154.0469   1275.81592
        # 2025-11-02T01:13:33 False   2025-11-02T06:13:33  42476.2188   2192.14233
        # Even though the UTC times are different between rows 1 and 3, they have the
        # same system demand and charging values and must be duplicates because the odds
        # of these values being the same one hour apart is infinitesimal. So, we drop
        # one of rows 1 and 3 and don't use the UTC time.
        data = data.drop_duplicates(
            subset=["AGCExecTime", "DSTFlag", "SystemDemand"],
        )

        data["AGCExecTime"] = pd.to_datetime(data["AGCExecTime"]).dt.tz_localize(
            self.default_timezone,
            ambiguous=Ercot().ambiguous_based_on_dstflag(data),
        )

        data = data.rename(
            columns={
                "AGCExecTime": "Time",
                "SystemDemand": "System Demand",
                "ESRChargingMW": "ESR Charging MW",
            },
        )

        data = (
            data.drop(columns=["DSTFlag", "AGCExecTimeUTC"])
            .sort_values("Time")
            .reset_index(drop=True)
        )

        return data

    def get_historical_data(
        self,
        endpoint: str,
        start_date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end_date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        read_as_csv: bool = True,
        add_post_datetime: bool = False,
        verbose: bool = False,
        bulk_download: bool = True,
        include_source_filename: bool = False,
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
        read_csv_kwargs: dict | None = None,
        bulk_download_limit: int | None = None,
    ) -> pd.DataFrame | bytes:
        """Retrieves historical data from the given emil_id from start to end date.
        The historical data endpoint only allows filtering by the postDatetimeTo and
        postDatetimeFrom parameters. The retrieval process has two steps:

        1. Get the links to download the historical data
        2. Download the historical data from the links

        NOTE: this message is exclusive of the end date. For example, if you want to
        get data for 2021-01-01 to 2021-01-02, you should set the end date to
        2021-01-03.

        Arguments:
            endpoint [str]: a string representing a specific ERCOT API endpoint.
            start_date [datetime]: the start datetime for the historical data. Used
                as the postDatetimeFrom query parameter.
            end_date [datetime]: the end date for the historical data. Used as the
                postDatetimeTo query parameter. Defaults to one day after start_date.
            read_as_csv [bool]: if True, will read the data as a csv. Otherwise, will
                return the bytes.
            add_post_datetime [bool]: if True, will add the postDatetime to the
                dataframe. This is used for getting publish times.
            verbose [bool]: if True, will print out status messages
            bulk_download [bool]: if True, will download the data in batches
                docIds. This is useful for avoiding rate limiting.
            include_source_filename [bool]: if True, the returned dataframe will
                include a column with the filename each row came from. Defaults to
                False.
            read_csv_kwargs [dict]: extra keyword arguments passed to pd.read_csv
                for each file. Defaults to None.
            bulk_download_limit [int]: the most documents the report's archive
                serves per bulk download request, when lower than the batch size.
                Defaults to None.

        Returns:
            [pandas.DataFrame]: a dataframe of historical data when read_as_csv is
                True. Otherwise, returns the bytes.
        """
        if end_date is None:
            start = utils._handle_date(start_date, tz=self.default_timezone)
            end_date = self._handle_end_date(start, None, days_to_add_if_no_end=1)

        emil_id = endpoint.split("/")[1]
        logger.debug(
            f"Getting historical data for {emil_id} from {start_date} to {end_date}",
        )
        links_and_post_datetimes = self._get_historical_data_links(
            emil_id,
            start_date,
            end_date,
            verbose,
            api=api,
        )
        if not links_and_post_datetimes:
            raise NoDataFoundException(
                f"No historical data links found for {endpoint} with "
                f"time range {start_date} to {end_date}",
            )

        links = [link for link, _ in links_and_post_datetimes]
        doc_ids = [link.split("=")[-1] for link in links]
        posted_datetimes = [posted for _, posted in links_and_post_datetimes]

        if bulk_download:
            logger.debug("Bulk downloading historical data")
            files = self._bulk_download_documents(
                doc_ids=doc_ids,
                emil_id=emil_id,
                api=api,
                bulk_download_limit=bulk_download_limit,
            )
        else:
            logger.debug("Individually downloading historical data")
            files = self._individually_download_documents(
                links=links,
                verbose=verbose,
            )

        if not read_as_csv:
            # Only return the bytes (not the filenames)
            return [f[0] for f in files if f is not None]

        dfs = []
        for file_data, posted_datetime, link in zip(files, posted_datetimes, links):
            # A document the archive can't serve
            if file_data is None:
                continue
            # Handle both tuple (bytes, filename) and plain bytes for backward compatibility
            if isinstance(file_data, tuple):
                bytes_data, filename = file_data
            else:
                bytes_data = file_data
                filename = None

            df = pd.read_csv(bytes_data, compression="zip", **(read_csv_kwargs or {}))
            if add_post_datetime:
                df["postDatetime"] = posted_datetime
            if include_source_filename:
                # Store filename for xhr detection (prefer filename from zip, fallback to link)
                df["_source_filename"] = filename if filename else link
            dfs.append(df)

        if not dfs:
            raise NoDataFoundException(
                f"The {emil_id} archive can't serve any document posted from "
                f"{start_date} to {end_date}",
            )

        return pd.concat(dfs)

    def _individually_download_documents(
        self,
        links: list[str],
        verbose: bool = False,
    ) -> list[tuple[pd.io.common.BytesIO, None] | None]:
        max_retries = 3
        documents = []
        for link in tqdm(
            links,
            desc="Fetching historical data",
            ncols=80,
            disable=not verbose,
            total=len(links),
        ):
            retries = 0
            while retries < max_retries:
                try:
                    response = self.make_api_call(
                        link,
                        parse_json=False,
                    )

                    bytes = pd.io.common.BytesIO(response)

                    # The response doesn't give the document's filename
                    documents.append((bytes, None))
                    time.sleep(self.sleep_seconds)
                    break

                except Exception as e:
                    if (
                        isinstance(e, requests.exceptions.HTTPError)
                        and e.response is not None
                        and e.response.status_code == status_codes.codes.BAD_REQUEST
                    ):
                        # The archive answers 400 for a document it can't serve.
                        # Keep the documents aligned with the links.
                        logger.warning(
                            f"Skipping {link}, which the archive can't serve",
                        )
                        documents.append(None)
                        break

                    retries += 1
                    if retries == max_retries:
                        # Skipping the document would return the other documents
                        # as if the range were complete.
                        e.add_note(
                            f"Link: {link} failed after {max_retries} attempts",
                        )
                        raise

                    if "429 Client Error" in str(e):
                        logger.info(
                            f"Rate limited. Sleeping {self.sleep_seconds * 10} seconds",
                        )
                        time.sleep(self.sleep_seconds * 10)
                    else:
                        logger.error(f"Link: {link} failed with error: {e}")
                        time.sleep(self.sleep_seconds)

        return documents

    def _bulk_download_documents(
        self,
        doc_ids: list[str],
        emil_id: str,
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
        bulk_download_limit: int | None = None,
    ) -> list[tuple[pd.io.common.BytesIO, str] | None]:
        documents = []
        batch_size = min(self.batch_size, bulk_download_limit or self.batch_size)
        doc_id_batches = [
            doc_ids[i : i + batch_size] for i in range(0, len(doc_ids), batch_size)
        ]
        # empty list that is the length of the doc_ids
        # we will fill this list with the documents in the correct order
        documents = [None] * len(doc_ids)
        unavailable_doc_ids = []
        while doc_id_batches:
            batch = doc_id_batches.pop(0)
            payload = {"docIds": batch}
            try:
                response = self.make_api_call(
                    f"{PUBLIC_BASE_URL if api == APITypeEnum.PUBLIC_API else ESR_BASE_URL}/archive/{emil_id}/download",
                    api_params=payload,
                    parse_json=False,
                    method="POST",
                    read_timeout=BULK_DOWNLOAD_READ_TIMEOUT_SECONDS,
                )
            except requests.exceptions.HTTPError as error:
                if error.response.status_code != status_codes.codes.BAD_REQUEST:
                    raise
                # The archive answers 400 for a whole request when it can't serve
                # one of its documents, so split the request to skip that document.
                if len(batch) == 1:
                    logger.warning(
                        f"Skipping document {batch[0]}, which the {emil_id} "
                        "archive can't serve",
                    )
                    unavailable_doc_ids.append(batch[0])
                else:
                    middle = len(batch) // 2
                    doc_id_batches[:0] = [batch[:middle], batch[middle:]]
                continue

            with ZipFile(pd.io.common.BytesIO(response)) as outer_zip:
                file_list = outer_zip.namelist()
                logger.debug(
                    f"Received zip file with {len(file_list)} files",
                )

                for inner_zip_name in file_list:
                    # place the document in the correct index
                    # based of the supplied doc_ids order
                    # since downstream code expects this
                    doc_id = inner_zip_name.split(".")[0]
                    doc_index = doc_ids.index(doc_id)
                    with outer_zip.open(inner_zip_name) as inner_zip_file:
                        documents[doc_index] = (
                            pd.io.common.BytesIO(inner_zip_file.read()),
                            inner_zip_name,  # Store filename for xhr detection
                        )

        # Only documents the archive can't serve may be missing
        missing = [
            doc_id
            for doc_id, document in zip(doc_ids, documents)
            if document is None and doc_id not in unavailable_doc_ids
        ]
        assert not missing, f"Missing documents in bulk download: {missing}"
        return documents

    def _get_historical_data_links(
        self,
        emil_id: str,
        start_date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end_date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
    ) -> list[tuple[str, str]]:
        """Retrieves links to download historical data for the given emil_id from
        start to end date.

        Returns:
            [list]: a list of links to download historical data
        """
        urlstring = (
            f"{PUBLIC_BASE_URL}/archive/{emil_id}"
            if api == APITypeEnum.PUBLIC_API
            else f"{ESR_BASE_URL}/archive/{emil_id}"
        )

        page_num = 1

        posted_from, posted_to = self._wall_clock_range(start_date, end_date)

        api_params = {
            "postDatetimeFrom": _timestamp_parser(posted_from),
            "postDatetimeTo": _timestamp_parser(posted_to),
            "size": DEFAULT_HISTORICAL_SIZE,
            "page": page_num,
        }

        response = self.make_api_call(urlstring, api_params=api_params)

        meta = response["_meta"]
        total_pages = meta["totalPages"]
        # A listing with no documents has no "archives" key
        archives = response.get("archives", [])

        with self._create_progress_bar(
            total_pages,
            "Fetching historical links",
            verbose=verbose,
        ) as pbar:
            while page_num < total_pages:
                page_num += 1
                api_params["page"] = page_num

                response = self.make_api_call(
                    urlstring,
                    api_params=api_params,
                )
                archives.extend(response["archives"])

                pbar.update(1)

        if self._is_in_repeated_hour(start_date) or self._is_in_repeated_hour(end_date):
            start = utils._handle_date(start_date, tz=self.default_timezone)
            end = utils._handle_date(end_date, tz=self.default_timezone)
            # ERCOT names documents posted in standard time in this hour "xhr"
            archives = [
                archive
                for archive in archives
                if start
                <= pd.Timestamp(archive["postDatetime"]).tz_localize(
                    self.default_timezone,
                    ambiguous="xhr" not in archive["friendlyName"].lower(),
                )
                < end
            ]

        links_and_post_datetimes = [
            (
                archive.get("_links").get("endpoint").get("href"),
                archive.get("postDatetime"),
            )
            for archive in archives
        ]

        logger.info(f"Found {len(links_and_post_datetimes)} archives")

        return links_and_post_datetimes

    def hit_ercot_api(
        self,
        endpoint: str,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_pages: int | None = None,
        verbose: bool = False,
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
        **api_params,
    ) -> pd.DataFrame:
        """Retrieves data from the given endpoint of the ERCOT API

        Arguments:
            endpoint: a string representing a specific ERCOT API endpoint.
                examples:
                - "/np6-345-cd/act_sys_load_by_wzn",
                - "/np6-787-cd/lmp_electrical_bus"
            page_size: specifies the number of results to return per page, defaulting
                to DEFAULT_PAGE_SIZE because otherwise this will be very slow when
                fetching large datasets.
            max_pages: if provided, will stop paginating after reaching this number.
                Useful in testing to avoid long-running queries, but may result in
                incomplete data.
            verbose: if True, will print out status messages
            api_params: additional arguments and values to pass along to the endpoint.
                These are generally filters that limit the data returned.

        Raises:
            KeyError if the given endpoint does not exist

        Returns:
            a dataframe of results
        """
        api_params = {k: v for k, v in api_params.items() if v is not None}
        parsed_api_params = self._parse_api_params(
            endpoint,
            page_size,
            api_params,
            api=api,
        )

        urlstring = (
            f"{PUBLIC_BASE_URL}{endpoint}"
            if api == APITypeEnum.PUBLIC_API
            else f"{ESR_BASE_URL}{endpoint}"
        )

        current_page = 1
        # Make a first request to get the total number of pages and first data
        parsed_api_params["page"] = current_page
        response = self.make_api_call(
            urlstring,
            api_params=parsed_api_params,
            api=api,
        )
        # The data comes back as a list of lists. We get the columns to
        # create a dataframe after we have all the data
        columns = [f["name"] for f in response["fields"]]

        # ensure that there is data before proceeding
        if "data" not in response or "_meta" not in response:
            raise NoDataFoundException(
                f"No data found for {endpoint} with params {api_params}",
            )

        data_results = response["data"]
        total_pages = response["_meta"]["totalPages"]
        pages_to_retrieve = total_pages

        # determine total number of pages to be retrieved
        if max_pages is not None:
            pages_to_retrieve = min(total_pages, max_pages)

            if pages_to_retrieve < total_pages:
                # User requested fewer pages than total
                logger.warning(
                    f"Only retrieving {max_pages} pages out of {total_pages} total",
                )

        with self._create_progress_bar(
            pages_to_retrieve,
            "Fetching data",
            verbose=verbose,
        ) as pbar:
            while current_page < total_pages:
                if max_pages is not None and current_page >= max_pages:
                    break

                current_page += 1
                parsed_api_params["page"] = current_page

                logger.info(
                    f"Requesting url: {urlstring} with params {parsed_api_params}",
                )

                response = self.make_api_call(
                    urlstring,
                    api_params=parsed_api_params,
                    api=api,
                )

                data_results.extend(response["data"])

                pbar.update(1)

        # Capitalize the first letter of each column name but leave the rest alone
        columns = [col[:1].upper() + col[1:] for col in columns]

        if not data_results:
            raise NoDataFoundException(
                f"No data found for {endpoint} with params {api_params}",
            )

        # Strip the extra whitespace from the data
        data = pd.DataFrame(data=data_results, columns=columns)
        data = data.apply(lambda x: x.str.strip() if x.dtype == "object" else x)

        return data

    def _should_use_historical(self, date: str | pd.Timestamp) -> bool:
        return utils._handle_date(
            date,
            tz=self.default_timezone,
        ) < self._local_start_of_today() - pd.Timedelta(
            days=HISTORICAL_DAYS_THRESHOLD,
        )

    def list_all_public_endpoints(self) -> None:
        """Prints all available public endpoints"""
        for endpoint, contents in sorted(self.public_endpoints_map.items()):
            print(endpoint)
            print(f"    {contents['summary']}")

    def list_all_esr_endpoints(self) -> None:
        """Prints all available ESR endpoints"""
        for endpoint, contents in sorted(self.esr_endpoints_map.items()):
            print(endpoint)
            print(f"    {contents['summary']}")

    def describe_one_public_endpoint(self, endpoint: str) -> None:
        """Prints details about a given public endpoint"""
        endpoint_contents = self.public_endpoints_map.get(endpoint, None)

        self._display_endpoint_details(endpoint, endpoint_contents)

    def describe_one_esr_endpoint(self, endpoint: str) -> None:
        """Prints details about a given ESR endpoint"""
        endpoint_contents = self.esr_endpoints_map.get(endpoint, None)

        self._display_endpoint_details(endpoint, endpoint_contents)

    def _display_endpoint_details(self, endpoint: str, endpoint_contents: dict) -> None:
        if endpoint_contents is None:
            print(f"{endpoint} is not a valid ERCOT API endpoint")
            return

        print(f"Endpoint: {endpoint}")
        print(f"Summary:  {endpoint_contents['summary']}")
        print("Parameters:")
        for param, details in sorted(endpoint_contents["parameters"].items()):
            print(f"    {param} - {details['value_type']}")

    def _parse_api_params(
        self,
        endpoint,
        page_size,
        api_params,
        api: APITypeEnum = APITypeEnum.PUBLIC_API,
    ) -> dict:
        # validate endpoint string
        endpoint_contents = (
            self.public_endpoints_map.get(endpoint, None)
            if api == APITypeEnum.PUBLIC_API
            else self.esr_endpoints_map.get(endpoint, None)
        )

        if endpoint_contents is None:
            raise KeyError(f"{endpoint} is not a valid ERCOT API endpoint")

        # determine parameters and types for endpoint, validate and parse api_params
        parsed_api_params = {"size": page_size}

        for arg, value in api_params.items():
            parser = endpoint_contents["parameters"].get(arg, {}).get("parser_method")
            if parser is not None:
                parsed_api_params[arg] = parser(value)

        return parsed_api_params

    def _get_public_endpoints_map(self) -> dict:
        with open(PUBLIC_ENDPOINTS_MAP_FILE) as endpoints_file:
            endpoints = json.load(endpoints_file)
        endpoints = parse_all_endpoints(apijson=endpoints)

        return endpoints

    def _get_esr_endpoints_map(self) -> dict:
        with open(ESR_ENDPOINTS_MAP_FILE) as esr_endpoints_file:
            esr_endpoints = json.load(esr_endpoints_file)
        esr_endpoints = parse_all_endpoints(apijson=esr_endpoints)

        return esr_endpoints

    def _create_progress_bar(
        self,
        total_pages: int,
        desc: str,
        verbose: bool,
    ) -> tqdm:
        return tqdm(
            total=total_pages,
            desc=desc,
            ncols=80,
            disable=not verbose,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["list", "describe"])
    parser.add_argument("--endpoint", required=False)

    args = parser.parse_args()
    if args.action == "list":  # TODO avoid case match because lower python version
        ErcotAPI(sleep_seconds=2.0).list_all_public_endpoints()
    elif args.action == "describe":
        ErcotAPI(sleep_seconds=2.0).describe_one_public_endpoint(args.endpoint)
    else:
        print(f"{args.action} is not a valid action")
        print("Try 'list' or 'describe'")
