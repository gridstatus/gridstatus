import copy
import io
import logging
import re
import time
import warnings
from typing import Any, Literal
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile

import numpy as np
import pandas as pd
import pdfplumber
import requests
from tabulate import tabulate
from termcolor import colored

from gridstatus import utils
from gridstatus.base import (
    LATEST_NOT_SUPPORTED,
    GridStatus,
    ISOBase,
    Markets,
    NoDataFoundException,
    NotSupported,
)
from gridstatus.caiso import caiso_utils, daily_energy_storage
from gridstatus.caiso.caiso_constants import (
    AS_TYPE_MAP,
    CURRENT_BASE,
    HISTORY_BASE,
    OASIS_DATASET_CONFIG,
    get_dataframe_config_for_renewables_report,
)
from gridstatus.decorators import support_date_range
from gridstatus.gs_logging import logger
from gridstatus.lmp_config import lmp_config

# pdfminer warns "CropBox missing from /Page" for every page of every curtailment
# report, which is thousands of lines for a long date range
logging.getLogger("pdfminer.pdfpage").setLevel(logging.ERROR)

# The PRC_CORR_GRP summary lists every market/correction-method combination for a
# trade date; combinations with no corrections carry this sentinel in the reason
# column and are dropped during parsing.
PRICE_CORRECTION_NO_RECORDS_REASON = "No records found for report."

# A correction with several reasons puts an unquoted newline between them.
PRICE_CORRECTION_REASON_BREAK = re.compile(rb"\r?\n(?!\d{4}-\d{2}-\d{2},|$)")

# Length of one PRC_CORR_GRP interval for each market. INTERVAL counts these
# within the hour ending (1 for hourly markets, 1-4 for RTPD, 1-12 for RTD).
PRICE_CORRECTION_INTERVAL_LENGTHS = {
    "DAM": pd.Timedelta(hours=1),
    "RUC": pd.Timedelta(hours=1),
    "HASP": pd.Timedelta(minutes=15),
    "RTPD": pd.Timedelta(minutes=15),
    "RTD": pd.Timedelta(minutes=5),
}

# OASIS numbers the repeated hour on the fall-back day as hour ending 25: it is
# the second 01:00-02:00, after hour ending 2 and before hour ending 3.
REPEATED_HOUR_ENDING = 25

PRICE_CORRECTION_ATTEMPTS = 4

# Splits a date range at each local midnight, also on the 23 and 25-hour days. Unlike
# "DAY_START", each part keeps its end.
LOCAL_MIDNIGHT = pd.DateOffset(days=1, hour=0, minute=0, second=0, microsecond=0)

# The trading hubs that make up CAISO. OASIS also lists other balancing areas as hubs.
CAISO_TRADING_HUBS = ["NP15", "SP15", "ZP26"]

# OASIS answers a request it can't serve with an XML document holding an error code
# and description, such as 1000 (no data) or 1015 (the group file is still being
# built).
OASIS_ERROR = re.compile(
    rb"<m:ERR_CODE>(.*?)</m:ERR_CODE>\s*<m:ERR_DESC>(.*?)</m:ERR_DESC>",
    re.DOTALL,
)


def _read_price_corrections_csv(contents: bytes) -> pd.DataFrame:
    return pd.read_csv(
        io.BytesIO(PRICE_CORRECTION_REASON_BREAK.sub(b"; ", contents)),
    )


def _oasis_error_message(contents: bytes) -> str:
    match = OASIS_ERROR.search(contents)
    if match is None:
        return f"unrecognized OASIS response: {contents[:300]!r}"
    code, description = (group.decode() for group in match.groups())
    return f"OASIS error {code}: {description}"


def _determine_lmp_frequency(args: dict) -> str | pd.DateOffset:
    """if querying all must use 1d frequency"""
    locations = args.get("locations", "")
    market = args.get("market", "")
    # due to limitations of OASIS api
    if isinstance(locations, str) and locations.lower() in ["all", "all_ap_nodes"]:
        if market == Markets.REAL_TIME_5_MIN or market == Markets.REAL_TIME_15_MIN:
            return "1h"
        elif market == Markets.DAY_AHEAD_HOURLY:
            return LOCAL_MIDNIGHT
        else:
            raise NotSupported(f"Market {market} not supported")
    else:
        return "31D"


def _collapse_group_to_array(
    df: pd.DataFrame,
    group_cols: list[str],
) -> pd.DataFrame:
    """Collapse multiple rows with different Group values into a single row
    with a Groups list column. The non-group columns must be identical across
    groups for a given combination of group_cols."""
    df = df.groupby(group_cols, as_index=False, sort=False).agg(
        Groups=("Group", lambda x: sorted(x.dropna().astype(int).tolist())),
    )
    return df


def _determine_oasis_frequency(args: dict) -> str | pd.DateOffset:
    dataset_config = copy.deepcopy(OASIS_DATASET_CONFIG[args["dataset"]])
    # A group request returns only the operating day that holds its start
    if dataset_config["query"]["path"] == "GroupZip":
        return LOCAL_MIDNIGHT

    # get meta if it exists. and then max_query_frequency if it exists
    meta = dataset_config.get("meta", {})
    max_query_frequency = meta.get("max_query_frequency", None)
    if max_query_frequency is not None:
        return max_query_frequency

    return "31D"


def _get_historical(
    file: str,
    date: str | pd.Timestamp,
    column: str,
    verbose: bool = False,
) -> pd.DataFrame:
    """Get the historical data file from CAISO given a data series name, formats, and returns a pandas dataframe.

    Args:
        file (str): The name of the data we are wanting, which is equivalent to the file to get from CAISO
        date (str | pd.Timestamp): The date of the data to get from CAISO
        column (str): The column to check for the latest value time
        verbose (bool, optional): Whether to print out the URL being fetched, defaults to False

    Returns:
        pd.DataFrame: A pandas dataframe of the data
    """
    # NOTE: The cache buster is necessary because CAISO will serve cached data from cloudfront on the same url if the url has not changed.
    cache_buster = int(pd.Timestamp.now(tz=CAISO.default_timezone).timestamp())
    if utils.is_today(date, CAISO.default_timezone):
        url: str = f"{CURRENT_BASE}/{file}.csv?_={cache_buster}"
        latest = True
    else:
        date_str: str = date.strftime("%Y%m%d")
        url: str = f"{HISTORY_BASE}/{date_str}/{file}.csv?_={cache_buster}"
        latest = False
    logger.info(f"Fetching URL: {url}")
    # NOTE: Use requests instead of pd.read_csv(url); urllib fails SSL verify on CAISO's Sectigo R46 chain with macOS system CAs.
    r = requests.get(url, timeout=120)
    if r.status_code == 404:
        raise NoDataFoundException(f"No {file} data found for {date.date()}")
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))

    # sometimes there are extra rows at the end, so this lets us ignore them
    df = df.dropna(subset=["Time"])

    # drop every column after Time where values
    # are all null. this happens during spring DST
    # change and caiso keeps the non-existent hour
    # but has nulls for all other columns
    df = df.dropna(subset=df.columns[1:], how="all")

    # Some files end with midnight of the next day. Drop it before reading the time of
    # the latest value, because it looks like the first interval of the day.
    if len(df) > 1 and df["Time"].iloc[-1] == "00:00":
        df = df.iloc[:-1]

    # for the latest data, we want to check if the data is actually from the previous day and update the date accordingly
    if latest and df[column].notna().any():
        latest_file_time = caiso_utils.check_latest_value_time(df, column)
        current_caiso_time = pd.Timestamp.now(tz=CAISO.default_timezone)

        if latest_file_time > current_caiso_time:
            date = date - pd.DateOffset(days=1)

    df["Time"] = df["Time"].apply(
        caiso_utils.make_timestamp,
        today=date,
        timezone=CAISO.default_timezone,
    )
    # Some files hold zeros in the hour that does not exist when DST starts
    df = df.dropna(subset=["Time"])

    # insert interval start/end columns
    df.insert(1, "Interval Start", df["Time"])

    # be careful if this is ever not 5 minutes
    df.insert(2, "Interval End", df["Time"] + pd.Timedelta(minutes=5))

    return df


def _caiso_handle_start_end(
    date: str | pd.Timestamp,
    end: str | pd.Timestamp | None = None,
) -> tuple[str, str]:
    if date == "latest":
        raise NotSupported(LATEST_NOT_SUPPORTED)

    start = date.tz_convert("UTC")

    if end:
        end = end.tz_convert("UTC")
    elif date == date.normalize():
        end = (date + pd.DateOffset(days=1)).tz_convert("UTC")
    else:
        end = start + pd.Timedelta(days=1)

    start = start.strftime("%Y%m%dT%H:%M-0000")
    end = end.strftime("%Y%m%dT%H:%M-0000")

    return start, end


class CAISO(ISOBase):
    """California Independent System Operator (CAISO)"""

    name = "California ISO"
    iso_id = "caiso"
    default_timezone = "US/Pacific"

    status_homepage = "https://www.caiso.com/TodaysOutlook/Pages/default.aspx"
    interconnection_homepage = "https://rimspub.caiso.com/rimsui/logon.do"

    # Markets PRC_INTVL_LMP, PRC_RTPD_LMP, PRC_LMP
    markets = [
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_15_MIN,
        Markets.DAY_AHEAD_HOURLY,
    ]

    trading_hub_locations = [
        "TH_NP15_GEN-APND",
        "TH_SP15_GEN-APND",
        "TH_ZP26_GEN-APND",
    ]

    def _current_day(self):
        # get current date from stats api
        return self.get_status(date="latest").time.date()

    def get_stats(self, verbose: bool = False) -> dict:
        stats_url = CURRENT_BASE + "/stats.txt"
        r = self._get_json(stats_url, verbose=verbose)
        return r

    def get_status(self, date: str = "latest", verbose: bool = False) -> str:
        """Get Current Status of the Grid. Only date="latest" is supported

        Known possible values: Normal, Restricted Maintenance Operations, Flex Alert
        """

        if date == "latest":
            # todo is it possible for this to return more than one element?
            r = self.get_stats(verbose=verbose)

            time = pd.to_datetime(r["slotDate"]).tz_localize("US/Pacific")
            # can only store one value for status so we concat them together
            status = ", ".join(r["gridstatus"])
            reserves = r["Current_reserve"]

            return GridStatus(time=time, status=status, reserves=reserves, iso=self)
        else:
            raise NotSupported()

    def list_oasis_datasets(self, dataset: str | None = None):
        """List all available OASIS datasets and their parameters.

        Args:
            dataset (str, optional): dataset to return data for. If None, returns all datasets.
        """

        for dataset_name, config in OASIS_DATASET_CONFIG.items():
            if dataset is not None and dataset_name != dataset:
                continue
            print(colored(f"Dataset: {dataset_name}", "cyan"))
            if len(config["params"]) == 0:
                print("    No parameters")
            else:
                table_data = []
                for k, v in config["params"].items():
                    default = v[0] if isinstance(v, list) else v
                    possible_values = (
                        ", ".join(str(val) for val in v)
                        if isinstance(v, list)
                        else "N/A"
                    )
                    table_data.append([k, default, possible_values])

                print(
                    tabulate(
                        table_data,
                        headers=[
                            "Parameter",
                            "Default",
                            "Possible Values",
                        ],
                        tablefmt="grid",
                    ),
                )

            print("\n")

    @support_date_range(frequency=_determine_oasis_frequency)
    def get_oasis_dataset(
        self: "CAISO",
        dataset: str,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        params: dict | None = None,
        raw_data: bool = True,
        sleep: int = 5,
        verbose: bool = False,
        raise_on_oasis_error: bool = False,
    ) -> pd.DataFrame:
        """Return data from OASIS for a given dataset

        Args:
            dataset (str): dataset to return data for. See CAISO.list_oasis_datasets
                for supported datasets
            date (str, pd.Timestamp): date to return data
            end (str, pd.Timestamp, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            params (dict): dictionary of parameters to pass to dataset.
                See CAISO.list_oasis_datasets for supported parameters
            raw_data (bool, optional): return raw data from OASIS. Defaults to True.
            sleep (int, optional): number of seconds to sleep between
                requests. Defaults to 5.
            verbose (bool, optional): print out url being fetched. Defaults to False.
            raise_on_oasis_error (bool): propagate HTTP and OASIS error responses.
                OASIS code 1000 (empty selection) still yields an empty frame.
                For date ranges, pass error="raise" to propagate chunk failures.

        Raises:
            ValueError: if parameter is not supported for dataset
            ValueError: if parameter value is not supported for dataset

        Returns:
            pd.DataFrame: A DataFrame of data from OASIS
        """

        # deepcopy to avoid modifying original
        dataset_config = copy.deepcopy(OASIS_DATASET_CONFIG[dataset])
        logger.debug(f"Dataset config: {dataset_config}")

        if params is None:
            params = {}

        for p in params:
            if p not in dataset_config["params"]:
                raise ValueError(
                    f"Parameter {p} not supported for dataset {dataset}",
                )

            # if it's a list, make sure param value is in list
            if (
                isinstance(dataset_config["params"][p], list)
                and params[p] not in dataset_config["params"][p]
            ):
                raise ValueError(
                    f"Parameter {p} not supported for dataset {dataset}",
                )

            dataset_config["params"][p] = params[p]

        # if any dataset_config values are list,
        # take first as default
        for k, v in dataset_config["params"].items():
            if isinstance(v, list):
                dataset_config["params"][k] = v[0]

        # combine kv from query and params
        config_flat = {
            **dataset_config["query"],
            **dataset_config["params"],
        }

        # filter out null values
        config_flat = {k: v for k, v in config_flat.items() if v is not None}

        df = self._get_oasis(
            config=config_flat,
            start=date,
            end=end,
            raw_data=raw_data,
            verbose=verbose,
            sleep=sleep,
            raise_on_oasis_error=raise_on_oasis_error,
        )

        if df is None:
            if end:
                logger.warning(f"No data for {date} to {end}")
            else:
                logger.warning(f"No data for {date}")
            return pd.DataFrame()

        return df

    def _get_oasis_dataset_or_raise(
        self,
        dataset: str,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        """Return a parsed OASIS dataset, or raise if OASIS has no data for it. A rate
        limit or another OASIS error raises its own error, so it isn't taken for no
        data."""
        df = self.get_oasis_dataset(
            dataset=dataset,
            date=date,
            end=end,
            raw_data=False,
            raise_on_oasis_error=True,
            **kwargs,
        )
        if df.empty:
            raise NoDataFoundException(
                f"No {dataset} data found for start date: {date} and end date: {end}",
            )
        return df

    @staticmethod
    def _zip_holds_an_error_document(content: bytes) -> bool:
        """Whether an OASIS answer is an error document, which is an XML file in a zip.

        Looks at the file names in the zip. The compressed bytes of a large CSV can
        contain ".xml" by chance.
        """
        try:
            names = ZipFile(io.BytesIO(content)).namelist()
        except BadZipFile:
            return b".xml" in content
        return any(name.lower().endswith(".xml") for name in names)

    def _get_oasis(
        self: "CAISO",
        config: dict,
        start: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        raw_data: bool = False,
        verbose: bool = False,
        sleep: int = 5,
        max_retries: int = 3,
        raise_on_oasis_error: bool = False,
    ) -> pd.DataFrame | None:
        start, end = _caiso_handle_start_end(start, end)
        config = copy.deepcopy(config)
        config["startdatetime"] = start
        config["enddatetime"] = end

        base_url = f"https://oasis.caiso.com/oasisapi/{config.pop('path')}?"

        url = base_url + "&".join(
            [f"{k}={v}" for k, v in config.items()],
        )

        logger.info(f"Fetching URL: {url}")

        retry_num = 0
        while retry_num < max_retries:
            r = requests.get(url, verify=True)

            if r.status_code == 200:
                break

            retry_num += 1
            logger.info(
                f"Failed to get data from CAISO. Error: {r.status_code}. Retrying...{retry_num} / {max_retries}",
            )

            time.sleep(sleep)
            sleep *= retry_num

        if raise_on_oasis_error:
            # An unsuccessful window must not disappear from a historical range.
            r.raise_for_status()
        elif r.status_code == 429:
            logger.warning(f"CAISO rate limit exceeded. Tried {retry_num} times.")
            return None
        elif (
            "Content-Disposition" not in r.headers
            or ".xml.zip;" in r.headers["Content-Disposition"]
            or self._zip_holds_an_error_document(r.content)
        ):
            # avoid rate limiting
            time.sleep(sleep)
            return None

        z = ZipFile(io.BytesIO(r.content))

        # parse and concat all files
        dfs = []
        logger.debug(f"Found {len(z.namelist())} files: {z.namelist()}")
        for f in z.namelist():
            logger.debug(f"Parsing file: {f}")
            if raise_on_oasis_error and f.lower().endswith(".xml"):
                contents = z.read(f)
                error = OASIS_ERROR.search(contents)
                if error and error.group(1) == b"1000":
                    time.sleep(sleep)
                    return None
                raise RuntimeError(_oasis_error_message(contents))
            df = pd.read_csv(z.open(f))
            dfs.append(df)

        df = pd.concat(dfs)

        # if col ends in _GMT, then try to parse as UTC
        for col in df.columns:
            if col.endswith("_GMT"):
                df[col] = pd.to_datetime(
                    df[col],
                    utc=True,
                )

        # handle different column names
        # across different datasets
        start_cols = [
            "INTERVALSTARTTIME_GMT",
            "INTERVAL_START_GMT",
            "STARTTIME_GMT",
            "START_DATE_GMT",
        ]
        end_cols = [
            "INTERVALENDTIME_GMT",
            "INTERVAL_END_GMT",
            "ENDTIME_GMT",
            "END_DATE_GMT",
            "STOPTIME_GMT",
        ]
        start_col = None
        end_col = None
        for col in start_cols:
            if col in df.columns:
                start_col = col
                df = df.sort_values(by=start_col)
                break
        for col in end_cols:
            if col in df.columns:
                end_col = col
                break

        if not raw_data and start_col in df.columns:
            df[start_col] = df[start_col].dt.tz_convert(
                CAISO.default_timezone,
            )

            df[end_col] = df[end_col].dt.tz_convert(
                CAISO.default_timezone,
            )

            df.rename(
                columns={
                    start_col: "Interval Start",
                    end_col: "Interval End",
                },
                inplace=True,
            )

            df.insert(0, "Time", df["Interval Start"])

        # avoid rate limiting
        time.sleep(sleep)

        return df

    @support_date_range(frequency="DAY_START")
    def get_fuel_mix(
        self,
        date: str | pd.Timestamp,
        start: str | pd.Timestamp | None = None,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get fuel mix in 5 minute intervals for a provided day.

        Args:
            date: "today" or an object that can be parsed as a
                datetime for the day to return data.
            start: Start of date range to return. Alias for ``date`` parameter.
                Only specify one of ``date`` or ``start``.
            end: "today" or an object that can be parsed as a datetime for the
                day to return data. Only used if requesting a range of dates.
            verbose: Print verbose output. Defaults to False.

        Returns:
            A DataFrame with columns for Time and each fuel type.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_historical_fuel_mix(date, verbose=verbose)

    def _get_historical_fuel_mix(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        df = _get_historical("fuelsource", date, column="Solar", verbose=verbose)

        # rename some inconsistent columns names to standardize across dates
        df = df.rename(
            columns={
                "Small hydro": "Small Hydro",
                "Natural gas": "Natural Gas",
                "Large hydro": "Large Hydro",
            },
        )

        # when day light savings time switches, there are na rows
        # maybe better way to do this in case there are other cases
        # where there are all na rows
        # ignore Time, Interval Start, Interval End columns
        subset = set(df.columns) - {"Time", "Interval Start", "Interval End"}
        df = df.dropna(axis=0, how="all", subset=subset)

        return df

    @support_date_range(frequency="DAY_START")
    def get_load(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return load at a previous date in 5 minute intervals"""

        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_historical_load(date, verbose=verbose)

    def _get_historical_load(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        df = _get_historical("demand", date, column="Current demand", verbose=verbose)

        df = df[["Time", "Interval Start", "Interval End", "Current demand"]]
        df = df.rename(columns={"Current demand": "Load"})
        df = df.dropna(subset=["Load"])
        return df

    @support_date_range(frequency="DAY_START")
    def get_seven_day_resource_adequacy_outlook(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Seven-day resource adequacy outlook in 5-minute intervals.

        Source: ``/outlook/history/{{yyyymmdd}}/rtm_forecast_7day.csv`` (historical)
        or current outlook for today.

        The CSV ``Time`` column marks interval end; ``Interval Start`` is five minutes
        prior. ``Publish Time`` is midnight Pacific on the publication date encoded in
        the URL path.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        publish_day = utils._handle_date(date, self.default_timezone).normalize()
        raw = self._fetch_rtm_forecast_7day_csv(publish_day, verbose=verbose)
        # The current file is still the previous day's just after midnight
        first_day = pd.to_datetime(raw["Time"].iloc[0], format="%m/%d/%Y %H:%M")
        if first_day.date() < publish_day.date():
            raise NoDataFoundException(
                f"No seven-day resource adequacy outlook data found for {publish_day.date()}",
            )
        df = self._parse_rtm_forecast_7day_csv(raw, publish_day)
        if df.empty:
            raise NoDataFoundException(
                f"No seven-day resource adequacy outlook data found for {publish_day.date()}",
            )
        return df

    def _fetch_rtm_forecast_7day_csv(
        self,
        date: pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        tz = self.default_timezone
        file_stem = "rtm_forecast_7day"
        cache_buster = int(pd.Timestamp.now(tz=tz).timestamp())
        if utils.is_today(date, tz):
            url = f"{CURRENT_BASE}/{file_stem}.csv?_={cache_buster}"
        else:
            date_str = date.strftime("%Y%m%d")
            url = f"{HISTORY_BASE}/{date_str}/{file_stem}.csv?_={cache_buster}"
        logger.info(f"Fetching URL: {url}")

        try:
            r = requests.get(url, timeout=120)
            if r.status_code == 404:
                raise NoDataFoundException(
                    f"No seven-day resource adequacy outlook data found for {date.date()}",
                )
            r.raise_for_status()
            return pd.read_csv(io.StringIO(r.text))

        except ValueError as e:
            raise NoDataFoundException(
                f"No seven-day resource adequacy outlook data found for {date.date()}: {e}",
            ) from e

    def _parse_rtm_forecast_7day_csv(
        self,
        df: pd.DataFrame,
        publish_day_pt: pd.Timestamp,
    ) -> pd.DataFrame:
        df = df.dropna(subset=["Time"])
        value_cols = [c for c in df.columns if c != "Time"]
        df = df.dropna(subset=value_cols, how="all")
        interval_end = pd.to_datetime(df["Time"], format="%m/%d/%Y %H:%M")
        interval_end = interval_end.dt.tz_localize(
            self.default_timezone,
            ambiguous=True,
            nonexistent="shift_forward",
        )
        df = df.copy()
        df["Interval End"] = interval_end
        df = df.dropna(subset=["Interval End"])
        df["Interval Start"] = df["Interval End"] - pd.Timedelta(minutes=5)
        publish_ts = publish_day_pt.tz_convert(self.default_timezone).normalize()
        df["Publish Time"] = publish_ts
        df = df.rename(
            columns={
                "Day-ahead demand forecast": "Day Ahead Demand Forecast",
                "Day-ahead net demand forecast": "Day Ahead Net Demand Forecast",
                "Resource adequacy capacity forecast": "Resource Adequacy Capacity Forecast",
                "Net resource adequacy capacity forecast": "Net Resource Adequacy Capacity Forecast",
                "Reserve requirement": "Reserve Requirement",
                "Reserve requirement forecast": "Reserve Requirement Forecast",
                "Resource adequacy credits": "Resource Adequacy Credits",
            },
        )
        df = df.drop(columns=["Time"])
        df = df[
            [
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
        ]
        numeric_cols = [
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
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        df = df.sort_values(
            by=["Interval Start", "Publish Time"],
            kind="mergesort",
        ).reset_index(drop=True)
        return df

    # Deprecated in favor of the vintage-based functions, e.g. get_load_forecast_5_min
    @support_date_range(frequency="31D")
    def get_load_forecast(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if date == "today":
            date = pd.Timestamp.now(tz=self.default_timezone).normalize()
        df = self.get_load_forecast_day_ahead(date, end=end)
        df["Time"] = df["Interval Start"]
        df = df[df["TAC Area Name"] == "CA ISO-TAC"]
        df = df.drop(columns=["TAC Area Name"])
        return df

    @support_date_range(frequency="31D")
    def get_load_forecast_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns 5-minute load forecast from the Real-Time Market

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with load forecast data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "RTM", "execution_type": "RTD"},
        )

        df = df.rename(
            columns={"MW": "Load Forecast", "TAC_AREA_NAME": "TAC Area Name"},
        )

        df["Publish Time"] = df["Interval Start"] - pd.Timedelta(
            minutes=2.5,
        )

        df.sort_values(by="Interval Start", inplace=True)
        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "TAC Area Name",
                "Load Forecast",
            ]
        ]

        return df

    @support_date_range(frequency="31D")
    def get_load_forecast_15_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns 15-minute load forecast from the Real-Time Pre-Dispatch Market

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with load forecast data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "RTM", "execution_type": "RTPD"},
        )
        df = df.rename(
            columns={"MW": "Load Forecast", "TAC_AREA_NAME": "TAC Area Name"},
        )

        df["Publish Time"] = df["Interval Start"] - pd.Timedelta(
            minutes=22.5,
        )

        df.sort_values(by="Interval Start", inplace=True)
        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "TAC Area Name",
                "Load Forecast",
            ]
        ]

        return df

    @support_date_range(frequency="31D")
    def get_load_forecast_day_ahead(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns hourly day-ahead load forecast

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return data.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with load forecast data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "DAM"},
        )

        df = df.rename(
            columns={"MW": "Load Forecast", "TAC_AREA_NAME": "TAC Area Name"},
        )
        df = self._add_load_forecast_publish_time(df, day_offset=1)
        df.sort_values(by="Interval Start", inplace=True)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "TAC Area Name",
                "Load Forecast",
            ]
        ]

        return df

    @support_date_range(frequency="31D")
    def get_load_forecast_two_day_ahead(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns hourly two-day-ahead load forecast

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return data.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with load forecast data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "2DA"},
        )

        df = df.rename(
            columns={"MW": "Load Forecast", "TAC_AREA_NAME": "TAC Area Name"},
        )

        df = self._add_load_forecast_publish_time(df, day_offset=2)
        df.sort_values(by="Interval Start", inplace=True)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "TAC Area Name",
                "Load Forecast",
            ]
        ]

        return df

    @support_date_range(frequency="31D")
    def get_load_forecast_seven_day_ahead(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns hourly seven-day-ahead load forecast

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return data.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with load forecast data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "7DA"},
        )

        df = df.rename(
            columns={"MW": "Load Forecast", "TAC_AREA_NAME": "TAC Area Name"},
        )

        df = self._add_load_forecast_publish_time(df, day_offset=7)
        df.sort_values(by="Interval Start", inplace=True)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "TAC Area Name",
                "Load Forecast",
            ]
        ]

        return df

    def _add_load_forecast_publish_time(self, df: pd.DataFrame, day_offset: int):
        """Adds a publish time to the load forecast data

        Args:
            df (pd.DataFrame): load forecast data
            day_offset (int): number of days before the forecast date that it was published

        Returns:
            pd.DataFrame: load forecast data with publish time
        """
        df["date"] = df["Interval Start"].dt.date
        unique_dates = sorted(df["date"].unique())

        # All daily forecasts are published at the same time each day, 9:10 AM PT
        # http://oasis.caiso.com/mrioasis/logon.do > Atlas Reference > Publications > OASIS Publications Schedule
        for forecast_date in unique_dates:
            publish_time = (
                pd.Timestamp(forecast_date, tz=self.default_timezone)
                - pd.DateOffset(days=day_offset)
            ).replace(
                hour=9,
                minute=10,
            )
            df.loc[df["date"] == forecast_date, "Publish Time"] = publish_time

        df = df.drop(columns=["date"])
        return df

    @support_date_range(frequency="31D")
    def get_load_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns actual load values

        Arguments:
            date (str | pd.Timestamp): day to return
            end (str | pd.Timestamp, optional): end of date range to return.
                If None, returns only date. Defaults to None.
            sleep (int): seconds to sleep before returning to avoid rate limit. Defaults to 4.
            verbose (bool): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: DataFrame with actual load data
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="demand_forecast",
            date=date,
            end=end,
            verbose=verbose,
            sleep=sleep,
            params={"market_run_id": "ACTUAL"},
        )

        df = df.rename(
            columns={"MW": "Load", "TAC_AREA_NAME": "TAC Area Name"},
        )

        df.sort_values(by="Interval Start", inplace=True)
        df = df[
            [
                "Interval Start",
                "Interval End",
                "TAC Area Name",
                "Load",
            ]
        ]

        return df

    # 30 days and the extra hour asked for below fit in one OASIS request
    @support_date_range(frequency="30D")
    def get_renewables_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get wind and solar hourly actuals from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of wind and solar hourly actuals
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._end_of_requested_day(date, end)
        # OASIS reads the window an hour late for some days, such as 2025-11-24 and
        # 2026-11-01, and leaves out the first hour
        df = self._get_oasis_dataset_or_raise(
            dataset="renewables",
            date=date - pd.Timedelta(hours=1),
            end=end,
            verbose=verbose,
        )
        df = df[(df["Interval Start"] >= date) & (df["Interval Start"] < end)]
        if df.empty:
            raise NoDataFoundException(
                f"No renewables data found for start date: {date} and end date: {end}",
            )
        return self._process_renewables_hourly(df)

    def get_renewables_forecast_dam(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return DAM renewable forecast in hourly intervals

        Data at: http://oasis.caiso.com/mrioasis/logon.do  at System Demand >
        DAM Renewable Forecast
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        current_time = pd.Timestamp.now(tz=self.default_timezone)

        data = self._get_oasis_dataset_or_raise(
            dataset="renewables_forecast_dam",
            date=date,
            end=end,
            verbose=verbose,
        )

        return self._process_renewables_hourly(
            data,
            current_time,
            # Day-ahead hourly wind and solar forecast is published at 7:00 AM according
            # to OASIS.
            publish_time_offset_from_day_start=pd.Timedelta(hours=7),
        )

    def _process_renewables_hourly(
        self,
        data: pd.DataFrame,
        current_time: pd.Timestamp | None = None,
        publish_time_offset_from_day_start: pd.Timedelta | None = None,
    ):
        df = data[
            [
                "Interval Start",
                "Interval End",
                "TRADING_HUB",
                "RENEWABLE_TYPE",
                "MW",
            ]
        ]

        # Totals across CAISO's trading hubs for each renewable type at each interval
        totals = (
            df[df["TRADING_HUB"].isin(CAISO_TRADING_HUBS)]
            .groupby(
                ["RENEWABLE_TYPE", "Interval Start", "Interval End"],
            )["MW"]
            .sum()
            .reset_index()
        )

        totals["TRADING_HUB"] = "CAISO"

        df = pd.concat([df, totals])

        df = df.pivot_table(
            columns=["RENEWABLE_TYPE"],
            index=["Interval Start", "Interval End", "TRADING_HUB"],
            values="MW",
        ).reset_index()

        if publish_time_offset_from_day_start:
            df = self._add_forecast_publish_time(
                df,
                current_time=current_time,
                # Day-ahead hourly wind and solar forecast is published at 7:00 AM according
                # to OASIS.
                publish_time_offset_from_day_start=publish_time_offset_from_day_start,
            )

            df = utils.move_cols_to_front(
                df.rename(
                    columns={
                        "TRADING_HUB": "Location",
                        "Solar": "Solar MW",
                        "Wind": "Wind MW",
                    },
                ),
                ["Interval Start", "Interval End", "Publish Time", "Location"],
            )

            df.columns.name = None

            return df.sort_values(
                ["Interval Start", "Publish Time", "Location"],
            ).reset_index(drop=True)

        else:
            df = utils.move_cols_to_front(
                df.rename(
                    columns={
                        "TRADING_HUB": "Location",
                    },
                ),
                ["Interval Start", "Interval End", "Location"],
            )

            df.columns.name = None

            return df.sort_values(
                ["Interval Start", "Location"],
            ).reset_index(drop=True)

    def _add_forecast_publish_time(
        self,
        data: pd.DataFrame,
        current_time: pd.Timestamp,
        publish_time_offset_from_day_start: pd.Timedelta | None = None,
    ) -> pd.DataFrame:
        """Labels forecasts with a publish time.

        The logic is:

        - If tomorrow or further in the future, the publish time is today's
          publish time (if current time is after it) or yesterday's publish time
          (if current time is before it).
        - If today or earlier, the publish time is the previous day's publish time.

        We assume the forecast was published the day before the forecasted day unless
        the forecast is in the future to avoid having publish times in the future.
        """
        hour_offset = publish_time_offset_from_day_start.components.hours
        minute_offset = publish_time_offset_from_day_start.components.minutes

        # Use replace to avoid DST issues
        todays_publish_time = current_time.normalize().replace(
            hour=hour_offset,
            minute=minute_offset,
        )
        if current_time > todays_publish_time:
            future_forecasts_publish_time = todays_publish_time
        else:
            future_forecasts_publish_time = todays_publish_time - pd.DateOffset(
                days=1,
            )

            # Forecasts tomorrow and later get the future forecasts publish time
            # Forecasts today and earlier get a publish time of the previous day at the
            # publish time offset

        # Default to existing DAM behavior for backward compatibility
        data["Publish Time"] = np.where(
            data["Interval Start"].dt.date > future_forecasts_publish_time.date(),
            future_forecasts_publish_time,
            data["Interval Start"].apply(
                lambda x: (
                    x.floor("D").replace(
                        hour=hour_offset,
                        minute=minute_offset,
                    )
                    - pd.DateOffset(days=1)
                ),
            ),
        )

        return data

    def _handle_renewables_forecast(
        self,
        df: pd.DataFrame,
        publish_time_offset: pd.Timedelta,
    ) -> pd.DataFrame:
        df = df.rename(
            columns={
                "TRADING_HUB": "Location",
                "RENEWABLE_TYPE": "Renewable Type",
            },
        )

        df = df.pivot_table(
            index=[
                "Interval Start",
                "Interval End",
                "Location",
            ],
            columns="Renewable Type",
            values="MW",
            aggfunc="first",
        ).reset_index()

        df.columns.name = None
        df["Publish Time"] = df["Interval Start"] - publish_time_offset
        return df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Location",
                "Solar",
                "Wind",
            ]
        ]

    def get_renewables_forecast_hasp(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get solar and wind generation HASP hourly data from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of solar and wind generation HASP hourly data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="renewables_forecast_hasp",
            date=date,
            end=end,
            verbose=verbose,
        )
        return self._handle_renewables_forecast(
            df,
            publish_time_offset=pd.Timedelta(minutes=90),
        )

    def get_renewables_forecast_rtd(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get RTD renewable forecast from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of RTD renewable forecast
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="renewables_forecast_rtd",
            date=date,
            end=end,
            verbose=verbose,
        )
        return self._handle_renewables_forecast(
            df,
            publish_time_offset=pd.Timedelta(minutes=2.5),
        )

    def get_renewables_forecast_rtpd(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get RTPD renewable forecast from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of RTPD renewable forecast
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="renewables_forecast_rtpd",
            date=date,
            end=end,
            verbose=verbose,
        )
        return self._handle_renewables_forecast(
            df,
            publish_time_offset=pd.Timedelta(minutes=22.5),
        )

    @support_date_range(frequency="DAY_START")
    def get_edam_wind_solar_forecast(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Day-ahead, hourly, BAA-level wind and solar forecasts for balancing
        areas participating in the extended day-ahead market (EDAM).

        Data at: http://oasis.caiso.com/mrioasis/logon.do at Energy >
        EDAM > Wind and Solar Forecast.

        Per the OASIS Publications Schedule, the report is published every
        30 minutes between 6:00 and 10:00 AM Pacific. The Publish Time on
        each row is the actual publish timestamp pulled from the
        ``MessageHeader.TimeDate`` of the corresponding XML report, not a
        derived offset.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: hourly EDAM wind and solar forecasts by BAA
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        rows = self._fetch_edam_wind_solar_forecast_xml(
            date=date,
            end=end,
            verbose=verbose,
        )
        df = pd.DataFrame(rows)
        df["Solar"] = pd.to_numeric(df["Solar"])
        df["Wind"] = pd.to_numeric(df["Wind"])
        df["Interval Start"] = df["Interval Start"].dt.tz_convert(
            self.default_timezone,
        )
        df["Interval End"] = df["Interval End"].dt.tz_convert(
            self.default_timezone,
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "BAA",
                    "Solar",
                    "Wind",
                ]
            ]
            .sort_values(["Interval Start", "BAA"])
            .reset_index(drop=True)
        )

    def _fetch_edam_wind_solar_forecast_xml(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> list[dict]:
        """Fetch the OASIS XML version of the EDAM Wind and Solar Forecast
        and return a list of row dicts that include the publish timestamp
        from each daily file's ``MessageHeader.TimeDate``.
        """
        start = utils._handle_date(date, self.default_timezone)
        if end is not None:
            end = utils._handle_date(end, self.default_timezone)
        start_str, end_str = _caiso_handle_start_end(start, end)

        url = (
            "http://oasis.caiso.com/oasisapi/GroupZip"
            f"?resultformat=5&version=1&groupid=EDAM_WND_SLR_FORECAST_GRP"
            f"&startdatetime={start_str}&enddatetime={end_str}"
        )
        logger.info(f"Fetching URL: {url}")

        # NOTE: OASIS rate-limits ~1 request per 5s; pace daily chunks to stay under it.
        # Matches the _get_oasis retry-on-429 pattern
        time.sleep(5)
        r = requests.get(url, verify=True)
        r.raise_for_status()

        rows: list[dict] = []
        ns = "{http://www.caiso.com/soa/EDAMWindAndSolarForecast_v1.xsd}"
        with ZipFile(io.BytesIO(r.content)) as z:
            for fname in z.namelist():
                contents = z.read(fname)
                if OASIS_ERROR.search(contents):
                    raise NoDataFoundException(
                        f"No EDAM wind and solar forecast for {date}: "
                        f"{_oasis_error_message(contents)}",
                    )
                root = ElementTree.fromstring(contents)
                publish_time = pd.Timestamp(
                    root.find(f"./{ns}MessageHeader/{ns}TimeDate").text,
                )
                for record in root.iter(f"{ns}REPORT_DATA"):
                    fields = {child.tag.replace(ns, ""): child.text for child in record}
                    rows.append(
                        {
                            "Interval Start": pd.to_datetime(
                                fields["INTERVAL_START_GMT"],
                                utc=True,
                            ),
                            "Interval End": pd.to_datetime(
                                fields["INTERVAL_END_GMT"],
                                utc=True,
                            ),
                            "Publish Time": publish_time,
                            "BAA": fields["BAA_GRP_ID"],
                            "Solar": fields["SOLAR"],
                            "Wind": fields["WIND"],
                        },
                    )

        return rows

    def get_aggregated_pricing_nodes(
        self: "CAISO",
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Aggregated pricing nodes effective during the requested OASIS window.

        Effective dates are UTC. OASIS does not report when it published a row.
        """
        return self._get_pricing_node_report(
            "aggregated_pricing_nodes",
            date,
            end,
            verbose,
        )

    def get_pricing_nodes(
        self: "CAISO",
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Pricing nodes effective during the requested OASIS window.

        Effective dates are UTC. OASIS does not report when it published a row.
        """
        return self._get_pricing_node_report("pricing_nodes", date, end, verbose)

    def _get_pricing_node_report(
        self: "CAISO",
        dataset: str,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None,
        verbose: bool,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported("Pass an effective date or a date range.")
        if end is None and not isinstance(date, tuple):
            date = utils._handle_date(date, self.default_timezone)
            if date == date.normalize():
                end = date + pd.DateOffset(days=1)
        df = self.get_oasis_dataset(
            dataset=dataset,
            date=date,
            end=end,
            verbose=verbose,
            raise_on_oasis_error=True,
            error="raise",
        )
        if df.empty:
            raise NoDataFoundException(f"No {dataset} data for {date}.")

        if dataset == "pricing_nodes":
            columns = {"PNODE_ID": "PNode ID"}
        else:
            columns = {
                "APNODE_ID": "APNode ID",
                "APNODE_TYPE": "APNode Type",
                "DESCRIPTION": "Description",
            }
        columns.update(
            {
                "CB_NODE_FLAG": "CB Node Flag",
                "EFF_START_DT_GMT": "Effective Start Date",
                "EFF_END_DT_GMT": "Effective End Date",
            },
        )
        # OASIS repeats effective records across consecutive 31-day query windows.
        df = df[list(columns)].drop_duplicates(ignore_index=True)
        for column in columns:
            if not column.endswith("_GMT"):
                df[column] = df[column].astype("string")
        return df.rename(columns=columns)

    def get_pnodes(self, verbose: bool = False) -> pd.DataFrame:
        start = utils._handle_date("today")

        df = self.get_oasis_dataset(
            dataset="pnode_map",
            start=start,
            end=start + pd.Timedelta(days=1),
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "APNODE_ID": "Aggregate PNode ID",
                "PNODE_ID": "PNode ID",
            },
        )
        return df

    @lmp_config(
        supports={
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
            Markets.REAL_TIME_15_MIN: ["today", "historical"],
            Markets.REAL_TIME_5_MIN: ["today", "historical"],
        },
    )
    @support_date_range(frequency=_determine_lmp_frequency)
    def _get_lmp(
        self,
        date: str | pd.Timestamp,
        market: str,
        locations: list | None = None,
        sleep: int = 5,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ):
        """Get LMP pricing starting at supplied date for a list of locations.

        Arguments:
            date (datetime.date, str): date to return data

            market: market to return from. supports:

            locations (list): list of locations to get data from.
                If no locations are provided, defaults to NP15,
                SP15, and ZP26, which are the trading hub locations.
                USE "ALL_AP_NODES" for all Aggregate Pricing Node.
                Use "ALL" to get all nodes. For a list of locations,
                call ``CAISO.get_pnodes()``

            sleep (int): number of seconds to sleep before returning to
                avoid hitting rate limit in regular usage. Defaults to 5 seconds.

        Returns:
            pandas.DataFrame: A DataFrame of pricing data
        """
        if locations is None:
            locations = self.trading_hub_locations

        assert isinstance(locations, list) or locations.lower() in [
            "all",
            "all_ap_nodes",
        ], "locations must be a list, 'ALL_AP_NODES', or 'ALL'"

        if market == Markets.DAY_AHEAD_HOURLY:
            dataset = "lmp_day_ahead_hourly"
            PRICE_COL = "MW"
        elif market == Markets.REAL_TIME_15_MIN:
            dataset = "lmp_real_time_15_min"
            PRICE_COL = "PRC"
        elif market == Markets.REAL_TIME_5_MIN:
            dataset = "lmp_real_time_5_min"
            PRICE_COL = "VALUE"
        else:
            raise RuntimeError("LMP Market is not supported")

        if isinstance(locations, list):
            nodes_str = ",".join(locations)
            params = {
                "node": nodes_str,
            }
        elif locations.lower() == "all":
            params = {
                "grp_type": "ALL",
            }
        elif locations.lower() == "all_ap_nodes":
            params = {
                "grp_type": "ALL_APNODES",
            }

        if (
            end is None
            and market in [Markets.REAL_TIME_15_MIN, Markets.REAL_TIME_5_MIN]
            and not isinstance(locations, list)
            and locations.lower() in ["all", "all_ap_nodes"]
        ):
            warnings.warn(
                "Only 1 hour of data will be returned for real time markets if end is "
                "not specified and all nodes are requested",
            )

        df = self.get_oasis_dataset(
            dataset=dataset,
            start=date,
            end=end,
            params=params,
            sleep=sleep,
            raw_data=False,
            verbose=verbose,
        )

        if df.empty:
            raise NoDataFoundException(
                f"No data found for start date: {date} and end date: {end}",
            )

        df = df.pivot_table(
            index=["Time", "Interval Start", "Interval End", "NODE"],
            columns="LMP_TYPE",
            values=PRICE_COL,
            aggfunc="first",
        )

        # Older day-ahead files for all nodes leave out this component, which was zero
        if market == Markets.DAY_AHEAD_HOURLY and "MGHG" not in df.columns:
            df["MGHG"] = 0.0

        df = df.reset_index().rename(
            columns={
                "NODE": "Location",
                "LMP": "LMP",
                "MCE": "Energy",
                "MCC": "Congestion",
                "MCL": "Loss",
                "MGHG": "GHG",
            },
        )

        # OASIS leaves the GHG component out of the day-ahead all-node file for older
        # days. It stays missing, because the file does not say what it was.
        if "GHG" not in df.columns:
            df["GHG"] = np.nan

        df["Market"] = market.value
        df["Location Type"] = "Node"

        # if -APND in location then "APND" Location Type

        df.loc[
            df["Location"].str.endswith("-APND"),
            "Location Type",
        ] = "AP Node"

        df.loc[
            df["Location"].isin(self.trading_hub_locations),
            "Location Type",
        ] = "Trading Hub"

        # if starts with "DLAP_" then "DLAP" Location Type
        df.loc[
            df["Location"].str.startswith("DLAP_"),
            "Location Type",
        ] = "DLAP"

        df = df[
            [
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
        ]

        # data = utils.filter_lmp_locations(df, locations=location_filter)
        data = df

        # clean up pivot name in header
        data.columns.name = None

        return data

    @lmp_config(
        supports={
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
            Markets.REAL_TIME_15_MIN: ["today", "historical"],
            Markets.REAL_TIME_5_MIN: ["today", "historical"],
        },
    )
    def get_lmp(
        self,
        date: str | pd.Timestamp,
        market: str,
        locations: list | None = None,
        sleep: int = 5,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ):
        """Deprecated. Use the per-dataset methods instead:
        :meth:`get_lmp_real_time_5_min`, :meth:`get_lmp_real_time_15_min`,
        :meth:`get_lmp_day_ahead_hourly`.
        """
        warnings.warn(
            "CAISO.get_lmp is deprecated; use the per-dataset methods "
            "get_lmp_real_time_5_min, get_lmp_real_time_15_min, or "
            "get_lmp_day_ahead_hourly instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._get_lmp(
            date,
            market=market,
            locations=locations,
            sleep=sleep,
            end=end,
            verbose=verbose,
        )

    def get_lmp_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        sleep: int = 5,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time 5-minute LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.REAL_TIME_5_MIN,
            locations="ALL",
            sleep=sleep,
            end=end,
            verbose=verbose,
        )

    def get_lmp_real_time_15_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        sleep: int = 5,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time 15-minute LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.REAL_TIME_15_MIN,
            locations="ALL",
            sleep=sleep,
            end=end,
            verbose=verbose,
        )

    def get_lmp_day_ahead_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        sleep: int = 5,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get day-ahead hourly LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.DAY_AHEAD_HOURLY,
            locations="ALL",
            sleep=sleep,
            end=end,
            verbose=verbose,
        )

    def get_price_corrections(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return CAISO price corrections (OASIS ``PRC_CORR_GRP`` summary).

        CAISO reprices an operating day when it detects an error in published
        prices and posts a structured summary of every correction to the
        ``PRC_CORR_GRP`` report group. Each row describes a single corrected
        interval: the trade date (operating day) and market that were
        corrected, the hour ending and interval, the correction method and
        reason, and the time the correction was generated.

        The report is keyed by trade date and serves one day per request, so a
        range is fetched one day at a time. A correction is typically generated
        several days to two weeks after the trade date, so ``Report Generated``
        is the column to use when selecting recently issued corrections.

        Arguments:
            date (datetime.date, str): start of the trade-date range.

            end (datetime.date, str): end of the trade-date range. If None,
                returns only ``date``. Defaults to None.

            sleep (int): seconds to sleep between requests to avoid the OASIS
                rate limit. Defaults to 4.

            verbose (bool, optional): print out url being fetched. Defaults to
                False.

        Returns:
            pandas.DataFrame: one row per corrected interval with columns
            ``Interval Start`` and ``Interval End`` (the corrected interval),
            ``Trade Date`` (the corrected operating day), ``Hour Ending``,
            ``Interval``, ``Market`` (e.g. ``DAM``, ``RTD``, ``RTPD``),
            ``Affected Area``, ``Correction Method``, ``Correction Count``,
            ``Energy Type``, ``Correction Reason`` and ``Report Generated``
            (when the correction was issued). All timestamps are
            Pacific-localized. An interval corrected more than once has one
            row per correction.

        Raises:
            NoDataFoundException: if no corrections were issued for the range.
        """
        raw = self._get_price_corrections_raw(
            date=date,
            end=end,
            sleep=sleep,
            verbose=verbose,
        )

        result = self._parse_price_corrections(raw)

        if result.empty:
            raise NoDataFoundException(
                f"No CAISO price corrections for trade dates between {date} and {end}",
            )

        return result

    @support_date_range(frequency="DAY_START")
    def _get_price_corrections_raw(
        self,
        date: pd.Timestamp,
        end: pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Fetch the ``PRC_CORR_GRP`` summary for one trade date; the decorator
        iterates and concatenates a range. A "no data" response (the group is
        not generated for the date yet, or a transient rate limit) is retried,
        then returns an empty frame.
        """
        start, _ = _caiso_handle_start_end(date)
        url = (
            "http://oasis.caiso.com/oasisapi/GroupZip?resultformat=6"
            f"&groupid=PRC_CORR_GRP&version=1&startdatetime={start}"
        )
        if verbose:
            print(f"Fetching URL: {url}")
        logger.info(f"Fetching URL: {url}")

        for attempt in range(1, PRICE_CORRECTION_ATTEMPTS + 1):
            response = requests.get(url, verify=True)
            if response.status_code != 200:
                failure = f"HTTP {response.status_code}"
            else:
                archive = ZipFile(io.BytesIO(response.content))
                contents = archive.read(archive.namelist()[0])
                # A data response is a CSV; "no data" is an XML error document.
                if b"ERR_CODE" not in contents[:600]:
                    return _read_price_corrections_csv(contents)
                failure = _oasis_error_message(contents)
            logger.info(
                f"PRC_CORR_GRP for {start} failed on attempt {attempt} of "
                f"{PRICE_CORRECTION_ATTEMPTS}: {failure}",
            )
            time.sleep(sleep)

        return pd.DataFrame()

    def _parse_price_corrections(self, df: pd.DataFrame) -> pd.DataFrame:
        """Rename and type the ``PRC_CORR_GRP`` columns, dropping the placeholder
        rows that mark market/method combinations with no correction for the day.
        """
        if df.empty:
            return df

        reason = df["CORRECTION_REASON"].fillna("").astype(str).str.strip()
        df = df.assign(CORRECTION_REASON=reason.where(reason != ""))
        df = df[df["CORRECTION_REASON"] != PRICE_CORRECTION_NO_RECORDS_REASON]
        if df.empty:
            return df

        unknown_markets = set(df["MARKET"]) - set(PRICE_CORRECTION_INTERVAL_LENGTHS)
        if unknown_markets:
            raise ValueError(
                f"Unknown CAISO price correction markets: {sorted(unknown_markets)}",
            )

        trade_date = pd.to_datetime(df["TRADE_DATE"])
        hour_ending = df["HOUR_ENDING"].astype(int)
        is_repeated_hour = hour_ending == REPEATED_HOUR_ENDING
        # Hour ending H starts at wall-clock H-1:00, except the repeated hour,
        # which is the standard-time 01:00. Hour ending 2 on the fall-back day is
        # the daylight-time 01:00, so only the repeated hour is not daylight time.
        hour_start = trade_date + pd.to_timedelta(
            hour_ending.where(~is_repeated_hour, 2) - 1,
            unit="h",
        )
        interval_length = df["MARKET"].map(PRICE_CORRECTION_INTERVAL_LENGTHS)
        interval_start = (
            hour_start.dt.tz_localize(
                self.default_timezone,
                ambiguous=(~is_repeated_hour).to_numpy(),
            )
            + (df["INTERVAL"].astype(int) - 1) * interval_length
        )

        result = pd.DataFrame(
            {
                "Interval Start": interval_start,
                "Interval End": interval_start + interval_length,
                "Trade Date": trade_date.dt.tz_localize(self.default_timezone),
                "Hour Ending": df["HOUR_ENDING"].astype("Int64"),
                "Interval": df["INTERVAL"].astype("Int64"),
                "Market": df["MARKET"],
                "Affected Area": df["AFFECTED_AREA"],
                "Correction Method": df["CORRECTION_METHOD"],
                "Correction Count": df["CORRECTION_COUNT"].astype("Int64"),
                "Energy Type": df["ENERGY_TYPECODE"],
                "Correction Reason": df["CORRECTION_REASON"],
                # REPORT_GENERATED is UTC, unlike the Pacific trade date.
                "Report Generated": pd.to_datetime(df["REPORT_GENERATED"])
                .dt.tz_localize("UTC")
                .dt.tz_convert(self.default_timezone),
            },
        )

        # OASIS sometimes repeats a correction row with a blank reason; keep the
        # row that has the reason.
        correction_columns = [
            "Interval Start",
            "Market",
            "Affected Area",
            "Correction Method",
            "Energy Type",
            "Report Generated",
        ]
        return (
            result.sort_values("Correction Reason", na_position="last", kind="stable")
            .drop_duplicates(subset=correction_columns)
            .sort_values(correction_columns)
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_storage(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return storage charging or discharging for today in 5 minute intervals

        Negative means charging, positive means discharging

        Arguments:
            date (datetime.date, str): date to return data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = _get_historical("storage", date, column="Total batteries", verbose=verbose)

        # Older files have only the total, in a column named Batteries
        df = df.rename(columns={"Batteries": "Total batteries"})
        for column in ["Stand-alone batteries", "Hybrid batteries"]:
            if column not in df.columns:
                df[column] = np.nan

        rename = {
            "Total batteries": "Supply",
            "Stand-alone batteries": "Stand-alone Batteries",
            "Hybrid batteries": "Hybrid Batteries",
        }

        # need to cast back to int since
        # _get_historical sometimes returns as float
        # because during DST switch there are nans
        # in the data that get dropped
        for column in rename:
            if df[column].notna().any():
                df[column] = df[column].astype(int)

        df = df.rename(
            columns=rename,
        )
        df = df[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Supply",
                "Stand-alone Batteries",
                "Hybrid Batteries",
            ]
        ]

        return df

    @support_date_range(frequency="31D")
    def get_gas_prices(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        fuel_region_id: str | list = "ALL",
        sleep: int = 4,
        verbose: bool = False,
    ):
        """Return gas prices at a previous date

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            fuel_region_id(str, or list): single fuel region id or list of fuel
                region ids to return data for. Defaults to ALL, which returns
                all fuel regions.

        Returns:
            pandas.DataFrame: A DataFrame of gas prices
        """

        if isinstance(fuel_region_id, list):
            fuel_region_id = ",".join(fuel_region_id)

        df = self._get_oasis_dataset_or_raise(
            dataset="fuel_prices",
            date=date,
            end=end,
            params={
                "fuel_region_id": fuel_region_id,
            },
            sleep=sleep,
        )

        df = df.rename(
            columns={
                "FUEL_REGION_ID": "Fuel Region Id",
                "PRC": "Price",
            },
        )
        df = (
            df.sort_values("Time")
            .sort_values(
                ["Fuel Region Id", "Time"],
            )
            .reset_index(drop=True)
        )

        df = df[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Fuel Region Id",
                "Price",
            ]
        ]
        return df

    def get_fuel_regions(self, verbose: bool = False) -> pd.DataFrame:
        """Retrieves the (mostly static) list of fuel regions with associated data.
        This file can be joined to the gas prices on Fuel Region Id"""
        url = (
            "https://www.caiso.com/documents/fuelregion_electricregiondefinitions.xlsx"
        )

        logger.info(f"Fetching {url}")

        response = requests.get(url)
        response.raise_for_status()

        # Only want the "GPI_Fuel_Region" sheet
        return pd.read_excel(
            io.BytesIO(response.content),
            sheet_name="GPI_Fuel_Region",
        ).rename(
            columns={
                "Fuel Region": "Fuel Region Id",
                "Cap & Trade Credit": "Cap and Trade Credit",
            },
        )

    @support_date_range(frequency="31D")
    def get_ghg_allowance(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ):
        """Return ghg allowance at a previous date

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.
        """

        df = self._get_oasis_dataset_or_raise(
            dataset="ghg_allowance",
            date=date,
            end=end,
            sleep=sleep,
        )

        df = df.rename(
            columns={
                "GHG_PRC_IDX": "GHG Allowance Price",
            },
        )

        # OASIS ends the day an hour off midnight on the days clocks change
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)

        df = df[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "GHG Allowance Price",
            ]
        ]

        return df

    def get_raw_interconnection_queue(self, verbose: bool = False) -> pd.DataFrame:
        url = "http://www.caiso.com/PublishedDocuments/PublicQueueReport.xlsx"

        logger.info(f"Downloading interconnection queue from {url}")
        response = requests.get(url)
        return utils.get_response_blob(response)

    def get_interconnection_queue(self, verbose: bool = False) -> pd.DataFrame:
        raw_data = self.get_raw_interconnection_queue(verbose)

        sheets = pd.read_excel(raw_data, skiprows=3, sheet_name=None)

        # remove legend at the bottom
        queued_projects = sheets["Grid GenerationQueue"][:-8]
        completed_projects = sheets["Completed Generation Projects"][:-2]
        withdrawn_projects = sheets["Withdrawn Generation Projects"][:-2].rename(
            columns={"Project Name - Confidential": "Project Name"},
        )

        queue = pd.concat(
            [queued_projects, completed_projects, withdrawn_projects],
        )

        queue = queue.rename(
            columns={
                "Interconnection Request\nReceive Date": (
                    "Interconnection Request Receive Date"
                ),
                "Actual\nOn-line Date": "Actual On-line Date",
                "Current\nOn-line Date": "Current On-line Date",
                "Interconnection Agreement \nStatus": (
                    "Interconnection Agreement Status"
                ),
                "Study\nProcess": "Study Process",
                "Proposed\nOn-line Date\n(as filed with IR)": (
                    "Proposed On-line Date (as filed with IR)"
                ),
                "System Impact Study or \nPhase I Cluster Study": (
                    "System Impact Study or Phase I Cluster Study"
                ),
                "Facilities Study (FAS) or \nPhase II Cluster Study": (
                    "Facilities Study (FAS) or Phase II Cluster Study"
                ),
                "Optional Study\n(OS)": "Optional Study (OS)",
            },
        )

        type_columns = ["Type-1", "Type-2", "Type-3"]
        queue["Generation Type"] = queue[type_columns].apply(
            lambda x: " + ".join(x.dropna()),
            axis=1,
        )

        rename = {
            "Queue Position": "Queue ID",
            "Project Name": "Project Name",
            "Generation Type": "Generation Type",
            "Queue Date": "Queue Date",
            "County": "County",
            "State": "State",
            "Application Status": "Status",
            "Current On-line Date": "Proposed Completion Date",
            "Actual On-line Date": "Actual Completion Date",
            "Reason for Withdrawal": "Withdrawal Comment",
            "Withdrawn Date": "Withdrawn Date",
            "Utility": "Transmission Owner",
            "Station or Transmission Line": "Interconnection Location",
            "Net MWs to Grid": "Capacity (MW)",
        }

        extra_columns = [
            "Type-1",
            "Type-2",
            "Type-3",
            "Fuel-1",
            "Fuel-2",
            "Fuel-3",
            "MW-1",
            "MW-2",
            "MW-3",
            "Interconnection Request Receive Date",
            "Interconnection Agreement Status",
            "Study Process",
            "Proposed On-line Date (as filed with IR)",
            "System Impact Study or Phase I Cluster Study",
            "Facilities Study (FAS) or Phase II Cluster Study",
            "Optional Study (OS)",
            "Full Capacity, Partial or Energy Only (FC/P/EO)",
            "Off-Peak Deliverability and Economic Only",
            "Feasibility Study or Supplemental Review",
        ]

        missing = [
            "Interconnecting Entity",
            "Summer Capacity (MW)",
            "Winter Capacity (MW)",
        ]

        queue = utils.format_interconnection_df(
            queue=queue,
            rename=rename,
            extra=extra_columns,
            missing=missing,
        )

        return queue

    @support_date_range(frequency="DAY_START")
    def get_curtailment_legacy(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return curtailment data for a given date.

        Note:
            Data available from June 30, 2016 to May 31, 2025. For current data,
            please use ``get_curtailment``.

        Args:
            date: Date to return data.
            verbose: Print out url being fetched. Defaults to False.

        Returns:
            A DataFrame of curtailment data.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        date = date.normalize()

        if date > pd.Timestamp("2025-05-31", tz=self.default_timezone):
            raise ValueError(
                "Curtailment data is only available until May 31, 2025. "
                "Please use `get_curtailment` for current data.",
            )

        # TODO: handle not always just 4th pge
        date_str = date.strftime("%b-%d-%Y").lower()

        if date < pd.Timestamp("2024-05-31", tz=date.tzinfo):
            base_url = "https://www.caiso.com/documents/wind_solarreal-timedispatchcurtailmentreport"
            date_str = date.strftime("%b%d_%Y").lower()
        else:
            base_url = "http://www.caiso.com/documents/wind-solar-real-time-dispatch-curtailment-report-"

        # Handle specific case where dec 02, 2021 has wrong year in file name
        if date_str == "dec02_2021":
            date_str = "02dec_2020"

        url = f"{base_url}{date_str}.pdf"
        logger.info(f"Fetching URL: {url}")

        r = requests.get(url)
        if r.status_code == 404:
            raise NoDataFoundException(f"Could not find curtailment PDF for {date}")

        pdf = io.BytesIO(r.content)
        if pdf is None:
            raise ValueError(f"Could not find curtailment PDF for {date}")

        tables = []
        header = None
        with pdfplumber.open(pdf) as pdf_doc:
            for page in pdf_doc.pages:
                extracted_tables = page.extract_tables()
                for table in extracted_tables:
                    if not table:
                        continue

                    # First page - get header and data
                    if any("FUEL TYPE" in str(col) for col in table[0]):
                        header = table[0]
                        df = pd.DataFrame(table[1:], columns=header)
                        tables.append(df)
                    # Subsequent pages - use saved header
                    elif header is not None:
                        df = pd.DataFrame(table, columns=header)
                        tables.append(df)

        if len(tables) == 0:
            raise ValueError("No tables found")

        df = pd.concat(tables).reset_index(drop=True)

        rename = {
            "DATE": "Date",
            "HOU\nR": "Hour",
            "HOUR": "Hour",
            "CURT TYPE": "Curtailment Type",
            "REASON": "Curtailment Reason",
            "FUEL TYPE": "Fuel Type",
            "CURTAILED MWH": "Curtailment (MWh)",
            "CURTAILED\rMWH": "Curtailment (MWh)",
            "CURTAILED MW": "Curtailment (MW)",
            "CURTAILED\rMW": "Curtailment (MW)",
        }

        df = df.rename(columns=rename)

        # convert from hour ending to hour beginning. The hours are wall-clock hours,
        # also on the days daylight saving time starts and ends
        df["Hour"] = df["Hour"].astype(int) - 1
        df["Time"] = (
            date.tz_localize(None) + pd.to_timedelta(df["Hour"], unit="h")
        ).dt.tz_localize(self.default_timezone, ambiguous=True)

        df["Interval Start"] = df["Time"]
        df["Interval End"] = df["Time"] + pd.Timedelta(hours=1)

        df = df.drop(columns=["Date", "Hour"])

        df["Fuel Type"] = df["Fuel Type"].map(
            {
                "SOLR": "Solar",
                "WIND": "Wind",
            },
        )

        df = df[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Curtailment Type",
                "Curtailment Reason",
                "Fuel Type",
                "Curtailment (MWh)",
                "Curtailment (MW)",
            ]
        ]
        df = df.replace("", np.nan)
        for column in ["Curtailment (MWh)", "Curtailment (MW)"]:
            df[column] = df[column].astype(float)
        return df

    def _pivot_aggregated_generation_outages(
        self,
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        df = df.copy()
        df["Fuel Category"] = df["Fuel Category"].replace(
            {"Not Avail": "Not Available"},
        )

        df = df.pivot_table(
            index=[
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Trading Hub",
            ],
            columns="Fuel Category",
            values="MW",
            aggfunc="first",
        ).reset_index()

        df.columns.name = None

        for column in [
            "Aggregated",
            "Hydro",
            "Not Available",
            "Renewable",
            "Thermal",
        ]:
            if column not in df.columns:
                df[column] = np.nan

        component_sum = df[["Hydro", "Not Available", "Renewable", "Thermal"]].sum(
            axis=1,
            min_count=1,
        )
        df["Aggregated"] = df["Aggregated"].combine_first(component_sum)

        return df[
            [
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
        ]

    @support_date_range(frequency="DAY_START")
    def get_aggregated_generation_outages(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return hourly aggregated generator outages by trading hub.

        Outage MW is reported with an ``Aggregated`` hub-total column plus
        fuel-category breakdown columns where CAISO provides them. Some hubs
        (e.g. ZP26) publish only the aggregate; others publish Thermal,
        Renewable, Hydro, and sometimes Not Available. ``Aggregated`` uses the
        published value when present, otherwise the sum of the breakdown
        columns.

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            sleep (int, optional): seconds to sleep between requests.
                Defaults to 4.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with one row per
            (Interval Start, Publish Time, Trading Hub), with outage MW by
            fuel category in separate columns.
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="aggregated_generation_outages",
            date=date,
            end=end,
            sleep=sleep,
            verbose=verbose,
        )

        df["Publish Time"] = pd.to_datetime(
            df["REPORT_DATE_GMT"],
            utc=True,
        ).dt.tz_convert(self.default_timezone)

        df = df.rename(
            columns={
                "FUEL_CATEGORY": "Fuel Category",
                "TRADING_HUB": "Trading Hub",
            },
        )

        df["MW"] = pd.to_numeric(df["MW"])

        return (
            self._pivot_aggregated_generation_outages(df)
            .sort_values(["Interval Start", "Trading Hub"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_as_prices(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        market: str = "DAM",
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return AS prices for a given date for each region

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            market (str): DAM or HASP. Defaults to DAM.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of AS prices
        """

        params = {
            "market_run_id": market,
        }

        df = self.get_oasis_dataset(
            dataset="as_clearing_prices",
            start=date,
            end=end,
            params=params,
            sleep=sleep,
            verbose=verbose,
            raw_data=False,
        )

        df = df.rename(
            columns={
                "ANC_REGION": "Region",
                "MARKET_RUN_ID": "Market",
            },
        )

        df["ANC_TYPE"] = df["ANC_TYPE"].map(AS_TYPE_MAP)

        df = df.pivot_table(
            index=[
                "Time",
                "Interval Start",
                "Interval End",
                "Region",
                "Market",
            ],
            columns="ANC_TYPE",
            values="MW",
        ).reset_index()

        df = df.fillna(0)

        df.columns.name = None

        return df

    def get_as_prices_real_time_15_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        sleep: int = 5,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return real-time 15-minute AS prices for each region.

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of real-time 15-minute AS prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if end is None and not isinstance(date, tuple):
            date_ts = utils._handle_date(date, self.default_timezone)
            end = date_ts + pd.DateOffset(days=1)

        df = self._get_oasis_dataset_or_raise(
            dataset="as_clearing_prices_real_time_15_min",
            date=date,
            end=end,
            sleep=sleep,
            verbose=verbose,
        )

        columns = [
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

        df = df.rename(
            columns={
                "ANC_REGION": "Region",
            },
        )

        df["ANC_TYPE"] = df["ANC_TYPE"].map(AS_TYPE_MAP)

        df = df.pivot_table(
            index=[
                "Interval Start",
                "Interval End",
                "Region",
            ],
            columns="ANC_TYPE",
            values="MW",
        ).reset_index()

        df = df.fillna(0)

        df.columns.name = None

        df = df.reindex(
            columns=columns,
            fill_value=0,
        )

        return df

    @support_date_range(frequency="DAY_START")
    def get_ir_rc_prices(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return day-ahead nodal Imbalance Reserve and Reliability Capacity prices.

        The Marginal Clearing Price for Reliability Capacity (RCU/RCD) is comprised
        of Capacity, Congestion, and Loss components, while Imbalance Reserves
        (IRU/IRD) only have Capacity and Congestion components (Loss is NaN).

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of IR/RC prices with one row per
            (Interval Start, Location, Product). Earliest available date is
            May 1, 2026.
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="ir_rc_prices_day_ahead_hourly",
            date=date,
            end=end,
            sleep=sleep,
            verbose=verbose,
        )

        columns = [
            "Interval Start",
            "Interval End",
            "Location",
            "Product",
            "MCP",
            "Capacity",
            "Congestion",
            "Loss",
        ]

        df = df.rename(
            columns={
                "NODE": "Location",
                "PRODUCT": "Product",
                "MARGINAL_CLEARING_PRICE": "MCP",
                "CAPACITY_PRICE": "Capacity",
                "CONGESTION_PRICE": "Congestion",
                "LOSS_PRICE": "Loss",
            },
        )

        df = df[columns]

        df = df.sort_values(
            ["Interval Start", "Location", "Product"],
        ).reset_index(drop=True)

        return df

    def _parse_ir_rc_requirements_awards(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "BAA_GRP_ID": "BAA",
                "PRODUCT_TYPE": "Product",
            },
        )

        df = df.melt(
            id_vars=[
                "Interval Start",
                "Interval End",
                "BAA",
                "Product",
            ],
            value_vars=["REQ_MW", "AGG_AWD_MW"],
            var_name="Type",
            value_name="MW",
        )

        df["Type"] = df["Type"].map(
            {
                "REQ_MW": "Requirement",
                "AGG_AWD_MW": "Award",
            },
        )

        df["MW"] = pd.to_numeric(df["MW"], errors="coerce")
        df = df.dropna(subset=["MW"])

        columns = [
            "Interval Start",
            "Interval End",
            "BAA",
            "Product",
            "Type",
            "MW",
        ]

        return (
            df[columns]
            .sort_values(["Interval Start", "BAA", "Product", "Type"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_ir_rc_requirements_awards_dam(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return day-ahead hourly Imbalance Reserve requirements and
        Imbalance Reserve and Reliability Capacity awards by BAA.

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with one row per
            (Interval Start, BAA, Product, Type). Earliest available date is
            May 1, 2026.
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="ir_rc_requirements_awards",
            date=date,
            end=end,
            params={"groupid": "DAM_CAP_REQ_AWRD_GRP"},
            sleep=sleep,
            verbose=verbose,
        )

        return self._parse_ir_rc_requirements_awards(df)

    @support_date_range(frequency="DAY_START")
    def get_ir_rc_requirements_awards_2da(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return two-day-ahead hourly Imbalance Reserve requirements by BAA.

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with one row per
            (Interval Start, BAA, Product, Type). Earliest available date is
            May 1, 2026.
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="ir_rc_requirements_awards",
            date=date,
            end=end,
            params={"groupid": "2DA_CAP_REQ_AWRD_GRP"},
            sleep=sleep,
            verbose=verbose,
        )

        return self._parse_ir_rc_requirements_awards(df)

    @support_date_range(frequency="DAY_START")
    def get_ir_rc_requirements_awards_3da(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return three-day-ahead hourly Imbalance Reserve requirements by BAA.

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with one row per
            (Interval Start, BAA, Product, Type). Earliest available date is
            May 1, 2026.
        """
        df = self._get_oasis_dataset_or_raise(
            dataset="ir_rc_requirements_awards",
            date=date,
            end=end,
            params={"groupid": "3DA_CAP_REQ_AWRD_GRP"},
            sleep=sleep,
            verbose=verbose,
        )

        return self._parse_ir_rc_requirements_awards(df)

    def _localize_curtailment_times(self, df: pd.DataFrame) -> pd.DataFrame:
        """Localize the curtailment times of the curtailed generator report.

        The report doesn't say which 1 AM hour a time is in on the day daylight saving
        time ends. A curtailment that ends at or before its own start on the clock runs
        from the first into the second. The curtailments of that outage that lead up to
        it are in the first hour, and its others are in the second.
        """
        start = pd.to_datetime(df["CURTAILMENT START DATE TIME"])
        end = pd.to_datetime(df["CURTAILMENT END DATE TIME"])

        def is_repeated(times: pd.Series) -> pd.Series:
            localized = times.dt.tz_localize(self.default_timezone, ambiguous="NaT")
            return times.notna() & localized.isna()

        start_is_repeated = is_repeated(start)
        end_is_repeated = is_repeated(end)
        crosses_hours = start_is_repeated & end_is_repeated & (end <= start)
        start_is_second = pd.Series(False, index=df.index)

        for crossing in df.index[crosses_hours]:
            same_outage = df["OUTAGE MRID"] == df.loc[crossing, "OUTAGE MRID"]
            in_second_hour = same_outage & start_is_repeated & ~crosses_hours
            previous_start = start[crossing]
            while (leads_up := in_second_hour & (end == previous_start)).any():
                previous = leads_up.idxmax()
                in_second_hour[previous] = False
                previous_start = start[previous]
            start_is_second |= in_second_hour

        end_is_second = end_is_repeated & (crosses_hours | start_is_second)
        df["CURTAILMENT START DATE TIME"] = start.dt.tz_localize(
            self.default_timezone,
            ambiguous=(~start_is_second).to_numpy(),
        )
        df["CURTAILMENT END DATE TIME"] = end.dt.tz_localize(
            self.default_timezone,
            ambiguous=(~end_is_second).to_numpy(),
        )
        return df

    @support_date_range(frequency="DAY_START")
    def get_curtailed_non_operational_generator_report(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return curtailed non-operational generator report for a given date.
           Earliest available date is June 17, 2021.

        Arguments:
            date (str, pd.Timestamp): date to return data
            end (str, pd.Timestamp, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of curtailed non-operational generator report

        Notes:
            Column glossary:
            http://www.caiso.com/market/Pages/OutageManagement/Curtailed-OperationalGeneratorReportGlossary.aspx

            If requesting multiple days, you may want to run the following
            to remove outages that get reported across multiple days::

                df.drop_duplicates(
                    subset=["OUTAGE MRID", "CURTAILMENT START DATE TIME"],
                    keep="last",
                )
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # date must on or be after june 17, 2021
        if date.date() < pd.Timestamp("2021-06-17").date():
            raise ValueError(
                "Date must be on or after June 17, 2021",
            )

        # Between May 31, 2024 and Jan 13, 2025, the date format is
        # %b-%d-%Y.lower() (jun-01-2024)
        date_str = date.strftime("%b-%d-%Y").lower()

        # May 31, 2024 uses a unique format (2024-05-31)
        if date.date() == pd.Timestamp("2024-05-31").date():
            date_str = date.strftime("%Y-%m-%d").lower()
        # Before May 31, 2024 and after Jan 12, 2025 date format is %Y%m%d (20240530)
        elif (date < pd.Timestamp("2024-05-31", tz=date.tzinfo)) or (
            date > pd.Timestamp("2025-01-12", tz=date.tzinfo)
        ):
            date_str = date.strftime("%Y%m%d")

        url = f"https://www.caiso.com/documents/curtailed-non-operational-generator-prior-trade-date-report-{date_str}.xlsx"

        # Jun 1, 2024 has an extra "and" in the url
        if date.date() == pd.Timestamp("2024-06-01").date():
            url = f"https://www.caiso.com/documents/curtailed-and-non-operational-generator-prior-trade-date-report-{date_str}.xlsx"

        logger.info(f"Fetching {url}")
        # fetch this way to avoid having to
        # make request twice
        response = requests.get(url)
        if response.status_code == 404:
            raise NoDataFoundException(
                f"No curtailed non-operational generator report found for {date.date()}",
            )
        content_io = io.BytesIO(response.content)

        # find index of OUTAGE MRID
        test_parse = pd.read_excel(
            content_io,
            usecols="B:M",
            sheet_name="PREV_DAY_OUTAGES",
            engine="openpyxl",
        )
        first_col = test_parse[test_parse.columns[0]]
        outage_mrid_index = first_col[first_col == "OUTAGE MRID"].index[0] + 1

        # load again, but skip rows up to outage mrid
        df = pd.read_excel(
            content_io,
            usecols="B:M",
            skiprows=outage_mrid_index,
            sheet_name="PREV_DAY_OUTAGES",
            engine="openpyxl",
        )

        # drop columns where the name is nan
        # artifact of the excel file
        df = df.dropna(axis=1, how="all")

        # published day after
        publish_time = date.normalize() + pd.DateOffset(days=1)
        df.insert(0, "Publish Time", publish_time)

        df = self._localize_curtailment_times(df)

        # only some dates have this
        if "OUTAGE STATUS" in df.columns:
            df = df.drop(columns=["OUTAGE STATUS"])

        df = df.rename(
            columns={
                "OUTAGE MRID": "Outage MRID",
                "RESOURCE NAME": "Resource Name",
                "RESOURCE ID": "Resource ID",
                "OUTAGE TYPE": "Outage Type",
                "NATURE OF WORK": "Nature of Work",
                "CURTAILMENT START DATE TIME": "Curtailment Start Time",
                "CURTAILMENT END DATE TIME": "Curtailment End Time",
                "CURTAILMENT MW": "Curtailment MW",
                "RESOURCE PMAX MW": "Resource PMAX MW",
                "NET QUALIFYING CAPACITY MW": "Net Qualifying Capacity MW",
            },
        )

        # if there are duplicates, set trce
        if df.duplicated(subset=["Outage MRID", "Curtailment Start Time"]).any():
            # drop where start and end are the same and end time isnt null
            # this appears to fix
            df = df[
                ~(
                    (df["Curtailment Start Time"] == df["Curtailment End Time"])
                    & (df["Curtailment End Time"].notnull())
                )
            ]

            assert not df.duplicated(
                subset=["Outage MRID", "Curtailment Start Time"],
            ).any(), "There are still duplicates"

        return df

    @support_date_range(frequency=lambda _: LOCAL_MIDNIGHT)
    def get_tie_flows_real_time(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return real time tie flow data.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pd.DataFrame: A DataFrame of real time tie flow data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="tie_flows_real_time",
            date=date,
            end=end,
            verbose=verbose,
        )

        return self._process_tie_flows_data(df)

    def get_tie_flows_real_time_15_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="tie_flows_real_time_15_min",
            date=date,
            end=end,
            verbose=verbose,
        )

        return self._process_tie_flows_data(df)

    def _process_tie_flows_data(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.drop(
            columns=[
                "Time",
                "DATA_ITEM",
                "OPR_DT",
                "OPR_HR",
                "OPR_INTERVAL",
                "OASIS_REC_STAT",
                "UPD_DATE",
                "UPD_BY",
                "GROUP",
                # Same as FROM_BAA
                "BAA_GRP_ID",
            ],
        ).rename(columns={"MARKET_TYPE": "MARKET", "VALUE": "MW"})

        # Multiply imports by -1 to match convention of imports being negative
        df["MW"] = np.where(df["DIRECTION"] == "I", df["MW"] * -1, df["MW"])

        # Sum MW by Interval Start, TIE_NAME, FROM_BAA, TO_BAA so we can remove
        # the direction column
        df = (
            df.groupby(
                [
                    "Interval Start",
                    "Interval End",
                    "TIE_NAME",
                    "FROM_BAA",
                    "TO_BAA",
                    "MARKET",
                ],
            )["MW"]
            .sum()
            .reset_index()
        )

        df.columns = df.columns.map(
            lambda x: (
                x.title().replace("_", " ").replace("Baa", "BAA").replace("Mw", "MW")
            ),
        )

        # Create an identifier column (separated by hyphens because some of the tie
        # names have underscores in them) to use for indexing
        df["Interface ID"] = df["Tie Name"] + "-" + df["From BAA"] + "-" + df["To BAA"]

        df = utils.move_cols_to_front(
            df,
            [
                "Interval Start",
                "Interval End",
                "Interface ID",
                "Tie Name",
                "From BAA",
                "To BAA",
                "Market",
                "MW",
            ],
        )

        return df.sort_values(
            ["Interval Start", "Interface ID"],
        )

    @support_date_range(frequency="31D")
    def get_as_procurement(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        market: str = "DAM",
        sleep: int = 4,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get ancillary services procurement data from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            market (str, optional): DAM or RTM. Defaults to "DAM".
            sleep (int, optional): number of seconds to sleep between requests. Defaults to 4.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of ancillary services data
        """

        assert market in ["DAM", "RTM"], "market must be DAM or RTM"

        df = self.get_oasis_dataset(
            dataset="as_results",
            start=date,
            end=end,
            params={
                "market_run_id": market,
            },
            sleep=sleep,
            verbose=verbose,
            raw_data=False,
        )

        df = df.rename(
            columns={
                "ANC_REGION": "Region",
                "MARKET_RUN_ID": "Market",
            },
        )

        df["ANC_TYPE"] = df["ANC_TYPE"].map(AS_TYPE_MAP)

        result_type_map = {
            "AS_BUY_MW": "Procured (MW)",
            "AS_SELF_MW": "Self-Provided (MW)",
            "AS_MW": "Total (MW)",
            "AS_COST": "Total Cost",
        }
        df["RESULT_TYPE"] = df["RESULT_TYPE"].map(result_type_map)

        df["column"] = df["ANC_TYPE"] + " " + df["RESULT_TYPE"]

        df = df.pivot_table(
            index=[
                "Time",
                "Interval Start",
                "Interval End",
                "Region",
                "Market",
            ],
            columns="column",
            values="MW",
        ).reset_index()

        df.columns.name = None

        return df

    def _end_of_requested_day(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None,
    ) -> str | pd.Timestamp | None:
        """OASIS answers some reports with one hour of data per request, so a single
        day needs an end to be split into hours."""
        if end is not None or isinstance(date, tuple):
            return end
        return utils._handle_date(date, self.default_timezone) + pd.DateOffset(days=1)

    def get_lmp_scheduling_point_tie_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get LMP scheduling point tie combination 5-min data from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of LMP scheduling point tie combination 5-min data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._end_of_requested_day(date, end)
        df = self.get_oasis_dataset(
            dataset="lmp_scheduling_point_tie_combination_5_min",
            date=date,
            end=end,
            verbose=verbose,
            raw_data=False,
        )
        return self._handle_lmp_scheduling_point_tie_combination(
            df,
            "Real Time 5 Min",
            date,
            end,
        )

    def get_lmp_scheduling_point_tie_real_time_15_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._end_of_requested_day(date, end)
        df = self.get_oasis_dataset(
            dataset="lmp_scheduling_point_tie_combination_15_min",
            date=date,
            end=end,
            verbose=verbose,
            raw_data=False,
        )
        return self._handle_lmp_scheduling_point_tie_combination(
            df,
            "Real Time 15 Min",
            date,
            end,
        )

    def get_lmp_scheduling_point_tie_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self.get_oasis_dataset(
            dataset="lmp_scheduling_point_tie_combination_hourly",
            date=date,
            end=end,
            verbose=verbose,
            raw_data=False,
        )

        return self._handle_lmp_scheduling_point_tie_combination(
            df,
            "Day Ahead Hourly",
            date,
            end,
        )

    def _handle_lmp_scheduling_point_tie_combination(
        self,
        df: pd.DataFrame,
        dataset_name: Literal[
            "Day Ahead Hourly",
            "Real Time 15 Min",
            "Real Time 5 Min",
        ],
        date: str | pd.Timestamp | None = None,
        end: str | pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        if df.empty:
            raise NoDataFoundException(
                f"No data found for LMP Scheduling Point Tie Combination {dataset_name} for start date: {date} and end date: {end}",
            )
        df = df.rename(
            columns={
                "NODE": "Node",
                "TIE": "Tie",
                "MARKET_RUN_ID": "Market",
            },
        )

        df = df.pivot_table(
            index=[
                "Interval Start",
                "Interval End",
                "Node",
                "Tie",
                "Market",
            ],
            columns="LMP_TYPE",
            values="PRC",
            aggfunc="first",
        ).reset_index()

        df.columns.name = None
        df = df.rename(
            columns={
                "MCE": "Energy",
                "MCC": "Congestion",
                "MCL": "Loss",
                "MGHG": "GHG",
            },
        )

        df["Location"] = df["Node"] + " " + df["Tie"]
        return df[
            [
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
        ]

    def get_lmp_hasp_15_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get LMP HASP 15-min data from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of LMP HASP 15-min data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        end = self._end_of_requested_day(date, end)
        df = self.get_oasis_dataset(
            dataset="lmp_hasp_15_min",
            date=date,
            end=end,
            verbose=verbose,
            raw_data=False,
        )
        if df.empty:
            raise NoDataFoundException(
                f"No data found for LMP HASP 15-min for start date: {date} and end date: {end}",
            )

        return self._handle_lmp_hasp_15_min(df)

    def _handle_lmp_hasp_15_min(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={"NODE": "Location"},
        )
        df = df.pivot_table(
            index=[
                "Interval Start",
                "Interval End",
                "Location",
            ],
            columns="LMP_TYPE",
            values="MW",  # NB: This is likely a mistake from CAISO, should probably be PRC
            aggfunc="first",
        ).reset_index()

        df.columns.name = None
        df = df.rename(
            columns={
                "MCE": "Energy",
                "MCC": "Congestion",
                "MCL": "Loss",
                "MGHG": "GHG",
            },
        )
        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
                "GHG",
            ]
        ]

    @support_date_range(frequency="31D")
    def get_nomogram_branch_shadow_prices_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns hourly day-ahead nomogram/branch shadow price forecast.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched.

        Returns:
            pandas.DataFrame: A DataFrame with the shadow price forecast
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="nomogram_branch_shadow_prices",
            date=date,
            end=end,
            params={"market_run_id": "DAM"},
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "NOMOGRAM_ID": "Location",
                "PRC": "Price",
                "NOMOGRAM_ID_XML": "Nomogram ID XML",
                "CONSTRAINT_CAUSE": "Constraint Cause",
                "MARKET_RUN_ID": "Market Run ID",
                "GROUP": "Group",
            },
        )

        group_cols = [
            "Interval Start",
            "Interval End",
            "Location",
            "Nomogram ID XML",
            "Market Run ID",
            "Constraint Cause",
            "Price",
        ]
        df = _collapse_group_to_array(df, group_cols)

        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
        ]

    def get_nomogram_branch_shadow_prices_hasp_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns nomogram/branch shadow price HASP hourly data from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched.

        Returns:
            pandas.DataFrame: A DataFrame with the shadow price HASP data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="nomogram_branch_shadow_prices",
            date=date,
            end=end,
            params={"market_run_id": "HASP"},
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "NOMOGRAM_ID": "Location",
                "PRC": "Price",
                "NOMOGRAM_ID_XML": "Nomogram ID XML",
                "CONSTRAINT_CAUSE": "Constraint Cause",
                "MARKET_RUN_ID": "Market Run ID",
                "GROUP": "Group",
            },
        )

        group_cols = [
            "Interval Start",
            "Interval End",
            "Location",
            "Nomogram ID XML",
            "Market Run ID",
            "Constraint Cause",
            "Price",
        ]
        df = _collapse_group_to_array(df, group_cols)

        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
        ]

    def get_nomogram_branch_shadow_price_forecast_15_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns 15-minute nomogram/branch shadow price forecast from the Real-Time Pre-Dispatch Market.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched.

        Returns:
            pandas.DataFrame: A DataFrame with the shadow price forecast
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="nomogram_branch_shadow_prices",
            date=date,
            end=end,
            params={"market_run_id": "RTM"},
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "NOMOGRAM_ID": "Location",
                "PRC": "Price",
                "NOMOGRAM_ID_XML": "Nomogram ID XML",
                "CONSTRAINT_CAUSE": "Constraint Cause",
                "MARKET_RUN_ID": "Market Run ID",
                "GROUP": "Group",
            },
        )

        group_cols = [
            "Interval Start",
            "Interval End",
            "Location",
            "Nomogram ID XML",
            "Market Run ID",
            "Constraint Cause",
            "Price",
        ]
        df = _collapse_group_to_array(df, group_cols)

        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "Nomogram ID XML",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
        ]

    def get_interval_nomogram_branch_shadow_prices_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get 5-min nomogram/branch shadow prices from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched.

        Returns:
            pandas.DataFrame: A DataFrame with the shadow prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="interval_nomogram_branch_shadow_prices",
            date=date,
            end=end,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "NOMOGRAM_ID": "Location",
                "PRC": "Price",
                "MARKET_RUN_ID": "Market Run ID",
                "CONSTRAINT_CAUSE": "Constraint Cause",
                "GROUP": "Group",
            },
        )

        group_cols = [
            "Interval Start",
            "Interval End",
            "Location",
            "Market Run ID",
            "Constraint Cause",
            "Price",
        ]
        df = _collapse_group_to_array(df, group_cols)

        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "Market Run ID",
                "Constraint Cause",
                "Price",
                "Groups",
            ]
        ]

    def get_intertie_constraint_shadow_prices_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get 5-min intertie constraint shadow prices from CAISO.

        Args:
            date (str | pd.Timestamp): date to return data
            end (str | pd.Timestamp | None, optional): last date of range to return data.
                If None, returns only date. Defaults to None.
            verbose (bool, optional): print out url being fetched.

        Returns:
            pandas.DataFrame: A DataFrame with the intertie constraint shadow prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_oasis_dataset_or_raise(
            dataset="interval_intertie_constraint_shadow_prices",
            date=date,
            end=end,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "TI_ID": "TI ID",
                "TI_DIRECTION": "TI Direction",
                "MARKET_RUN_ID": "Market Run ID",
                "CONSTRAINT_CAUSE": "Constraint Cause",
                "PRC": "Shadow Price",
                "GROUP": "Group",
            },
        )

        group_cols = [
            "Interval Start",
            "Interval End",
            "TI ID",
            "TI Direction",
            "Market Run ID",
            "Constraint Cause",
            "Shadow Price",
        ]
        df = _collapse_group_to_array(df, group_cols)

        return df[
            [
                "Interval Start",
                "Interval End",
                "TI ID",
                "TI Direction",
                "Market Run ID",
                "Constraint Cause",
                "Shadow Price",
                "Groups",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_curtailment(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return curtailment data for a given date

        Arguments:
            date (datetime.date, str): date to return data

            end (datetime.date, str): last date of range to return data.
                If None, returns only date. Defaults to None.

            verbose: print out url being fetched. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame of curtailment data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        dataframes = self.get_caiso_renewables_report(date)

        # Process all fuel types and units in one loop
        fuel_configs = [
            ("solar_curtailment_total_hourly", "Solar", "MWH"),
            ("wind_curtailment_total_hourly", "Wind", "MWH"),
            ("solar_curtailment_maximum_hourly", "Solar", "MW"),
            ("wind_curtailment_maximum_hourly", "Wind", "MW"),
        ]

        melted_dfs = {}
        for df_key, fuel_type, unit in fuel_configs:
            # Melt from a wide format to a long format
            df = dataframes[df_key].melt(
                id_vars=["Interval Start", "Interval End"],
                var_name="Curtailment Type",
                value_name=f"Curtailment {unit}",
            )

            # Curtailment Type format is "Curtailment Type Curtailment Reason MW/MWH"
            # Split it into two columns: Curtailment Type and Curtailment Reason
            curtailment_parts = df["Curtailment Type"].str.split(" ")
            df["Curtailment Type"] = curtailment_parts.str[0]
            df["Curtailment Reason"] = curtailment_parts.str[1]
            df["Fuel Type"] = fuel_type

            melted_dfs[f"{fuel_type} {unit}"] = df

        # Merge MWH and MW data for each fuel type
        merge_cols = [
            "Interval Start",
            "Interval End",
            "Curtailment Type",
            "Curtailment Reason",
            "Fuel Type",
        ]

        solar_df = melted_dfs["Solar MWH"].merge(
            melted_dfs["Solar MW"],
            on=merge_cols,
            how="outer",
        )
        wind_df = melted_dfs["Wind MWH"].merge(
            melted_dfs["Wind MW"],
            on=merge_cols,
            how="outer",
        )

        return (
            pd.concat([solar_df, wind_df])
            .reindex(columns=merge_cols + ["Curtailment MWH", "Curtailment MW"])
            .sort_values(merge_cols)
            .reset_index(drop=True)
        )

    def get_caiso_renewables_report(
        self,
        date: str | pd.Timestamp,
    ) -> dict[str, pd.DataFrame]:
        """
        Fetches the CAISO daily renewable report for a given date and extracts data from
        all the charts into wide dataframes.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        date = utils._handle_date(date, self.default_timezone)
        slug = date.strftime("%b-%d-%Y").lower()
        primary_url = (
            f"https://www.caiso.com/documents/daily-renewable-report-{slug}.html"
        )
        response = requests.get(primary_url)
        if response.status_code != 200:
            corrected_url = f"https://www.caiso.com/documents/daily-renewable-report-{slug}-corrected.html"
            corrected_response = requests.get(corrected_url)
            if corrected_response.status_code == 200:
                response = corrected_response
        if response.status_code == 404:
            raise NoDataFoundException(
                f"No renewables report found for {date.strftime('%Y-%m-%d')}",
            )
        if response.status_code != 200:
            raise ValueError(
                f"Failed to fetch renewables report for {date.strftime('%Y-%m-%d')}: "
                f"HTTP {response.status_code}",
            )

        html_content = response.content.decode("utf-8")

        def extract_array(content: str, var_name: str) -> list:
            # Extracts a JavaScript array from the HTML content. Some of the arrays]
            # are wrapped in JSON.parse().
            pattern = rf'{var_name}\s*=\s*(?:JSON\.parse\(\["?)?\[([^\]]*)\]\)?'
            match = re.search(pattern, content, re.DOTALL)
            if not match:
                return []

            array_str = match.group(1)
            values = []
            for item in array_str.split(","):
                # Some arrays hold their numbers as strings
                item = item.strip().strip('"')
                if item == "NA":
                    values.append(np.nan)
                else:
                    try:
                        values.append(float(item))
                    except ValueError:
                        values.append(item)
            return values

        base_date = date.normalize()

        dataframe_configs = get_dataframe_config_for_renewables_report(
            base_date,
            self.default_timezone,
        )

        dataframes = {}
        for df_name, timestamps, duration, unit, column_mapping in dataframe_configs:
            if unit == "minute":
                interval_end_timedelta: pd.Timedelta | pd.DateOffset = pd.Timedelta(
                    minutes=duration,
                )
            elif unit == "hour":
                interval_end_timedelta = pd.Timedelta(hours=duration)
            else:
                interval_end_timedelta = pd.DateOffset(**{f"{unit}s": duration})

            target_length = len(timestamps)
            data = {
                "Interval Start": timestamps,
                "Interval End": timestamps + interval_end_timedelta,
            }

            for col_name, var_name in column_mapping.items():
                values = extract_array(html_content, var_name)
                if len(values) > target_length:
                    values = values[-target_length:]
                elif len(values) < target_length and unit == "month":
                    # On the last day of a month the rolling monthly chart drops
                    # its oldest month. The values still end at the current month
                    values = [np.nan] * (target_length - len(values)) + values
                elif len(values) < target_length:
                    raise ValueError(
                        f"Renewables report column {var_name} returned {len(values)} values for {date.strftime('%Y-%m-%d')}, expected {target_length}",
                    )
                data[col_name] = values

            # The 2 AM hour of a DST start day has slots in the report but does
            # not exist
            dataframes[df_name] = (
                pd.DataFrame(data)
                .dropna(subset=["Interval Start"])
                .reset_index(drop=True)
            )

        return dataframes

    @support_date_range(frequency="DAY_START")
    def get_storage_awards_fmm(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Energy and ancillary services awards for storage in the FMM (15-minute)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_awards_fmm(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_awards_ifm(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Energy and AS awards for storage in the IFM (energy at 5-minute, AS hourly)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_awards_ifm(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_awards_rtd(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Energy awards for storage in RTD (5-minute)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_awards_rtd(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_energy_awards_ruc(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """RUC energy awards to storage (5-minute)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_energy_awards_ruc(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_energy_bids_fmm(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """FMM energy bid-in capacity by price bin (15-minute)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_energy_bids_fmm(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_energy_bids_ifm(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """IFM energy bid-in capacity by price bin (hourly)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_energy_bids_ifm(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_soc_fmm(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """State of charge for storage in the FMM (15-minute, standalone resources)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_soc_fmm(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_soc_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Hourly IFM and RUC state of charge (see ``build_storage_soc_hourly``)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_soc_hourly(html, rs)

    @support_date_range(frequency="DAY_START")
    def get_storage_soc_rtd(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """State of charge for storage in RTD (5-minute, standalone resources)."""
        html, rs = daily_energy_storage.load_daily_energy_storage_report(
            date=date,
            tz=self.default_timezone,
            verbose=verbose,
        )
        return daily_energy_storage.build_storage_soc_rtd(html, rs)

    def get_system_load_and_resource_schedules_day_ahead(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get CAISO System Load and Resource Schedules Day-Ahead data from CAISO."""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_system_load_and_resource_schedules_for_market(
            date,
            end,
            verbose,
            market="day_ahead",
        )

    def get_system_load_and_resource_schedules_hasp(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get CAISO System Load and Resource Schedules HASP data from CAISO."""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_system_load_and_resource_schedules_for_market(
            date,
            end,
            verbose,
            market="hasp",
        )

    def get_system_load_and_resource_schedules_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get CAISO System Load and Resource Schedules Real Time data from CAISO."""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_system_load_and_resource_schedules_for_market(
            date,
            end,
            verbose,
            market="real_time_5_min",
        )

    def get_system_load_and_resource_schedules_ruc(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get CAISO System Load and Resource Schedules RUC data from CAISO."""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_system_load_and_resource_schedules_for_market(
            date,
            end,
            verbose,
            market="ruc",
        )

    def _get_system_load_and_resource_schedules_for_market(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
        market: Literal["day_ahead", "hasp", "real_time_5_min", "ruc"] = "day_ahead",
    ):
        df = self._get_oasis_dataset_or_raise(
            dataset=f"system_load_and_resource_schedules_{market}",
            date=date,
            end=end,
            verbose=verbose,
        )

        df = df.pivot(
            columns=["SCHEDULE"],
            index=["Interval Start", "Interval End", "TAC_ZONE_NAME"],
            values="MW",
        )

        # Remove the multi-level columns
        df.columns = df.columns.get_level_values(0)

        df = df.reset_index().rename(columns={"TAC_ZONE_NAME": "TAC Name"})

        return df.sort_values(["Interval Start", "TAC Name"])
