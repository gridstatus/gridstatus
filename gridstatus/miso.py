import io
import json
import re
import urllib.request
import warnings
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, BinaryIO

import pandas as pd
import requests

from gridstatus import utils
from gridstatus.base import (
    LATEST_NOT_SUPPORTED,
    ISOBase,
    Markets,
    NoDataFoundException,
    NotSupported,
)
from gridstatus.decorators import support_date_range
from gridstatus.gs_logging import logger
from gridstatus.lmp_config import lmp_config

DAY_AHEAD_LMP_MARKET_REPORT_FILE_NAMES = {
    Markets.DAY_AHEAD_HOURLY_EX_ANTE: "da_exante_lmp",
    Markets.DAY_AHEAD_HOURLY_EX_POST: "da_expost_lmp",
}


@contextmanager
def no_data_found_if_missing(url: str) -> Iterator[None]:
    """Raise NoDataFoundException when MISO answers that a report file doesn't exist."""
    try:
        yield
    except (urllib.error.HTTPError, requests.HTTPError) as error:
        status_code = (
            error.code
            if isinstance(error, urllib.error.HTTPError)
            else error.response.status_code
        )
        if status_code == 404:
            raise NoDataFoundException(f"No file found at {url}") from error
        raise


def add_interval_end(df: pd.DataFrame, duration_min: int) -> pd.DataFrame:
    """Add an interval end column to a dataframe

    Args:
        df (pandas.DataFrame): Dataframe with a time column
        duration_min (int): Interval duration in minutes

    Returns:
        pandas.DataFrame: Dataframe with an interval end column
    """
    df["Interval End"] = df["Interval Start"] + pd.Timedelta(minutes=duration_min)
    df["Time"] = df["Interval Start"]
    df = utils.move_cols_to_front(
        df,
        ["Time", "Interval Start", "Interval End"],
    )
    return df


"""
Notes

- Real-time 5-minute LMP data for current day, previous day available
https://public-api.misoenergy.org/api/MarketPricing/GetRealTimeFiveMinExPost/Rolling

- market reports https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=
historical fuel mix: https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=%2FMarketReportType%3ASummary%2FMarketReportName%3AHistorical%20Generation%20Fuel%20Mix%20(xlsx)&t=10&p=0&s=MarketReportPublished&sd=desc

- ancillary services available in consolidate api

"""


class MISO(ISOBase):
    """Midcontinent Independent System Operator (MISO)"""

    interconnection_homepage = (
        "https://www.misoenergy.org/planning/generator-interconnection/GI_Queue/"
    )

    name = "Midcontinent ISO"
    iso_id = "miso"

    # Parsing of raw data is done in EST since that is what api returns and what
    # MISO operates in
    # Source: https://www.rtoinsider.com/25291-ferc-oks-miso-use-of-eastern-standard-time-in-day-ahead-market/
    default_timezone = "EST"

    markets = [
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_5_MIN_FINAL,
        Markets.DAY_AHEAD_HOURLY,
        Markets.REAL_TIME_HOURLY_FINAL,
        Markets.REAL_TIME_HOURLY_PRELIM,
    ]

    hubs = [
        "ILLINOIS.HUB",
        "INDIANA.HUB",
        "LOUISIANA.HUB",
        "MICHIGAN.HUB",
        "MINN.HUB",
        "MS.HUB",
        "TEXAS.HUB",
        "ARKANSAS.HUB",
    ]

    def get_fuel_mix(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the fuel mix for a given day for a provided MISO.

        Arguments:
            date (datetime.date, str): "today", "yesterday", or an object
                that can be parsed as a datetime for the day to return data.

            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: DataFrame with columns "Time", "Load", "Fuel Mix"
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        today_url = "https://public-api.misoenergy.org/api/FuelMix/Today"
        if utils.is_today(date, tz=self.default_timezone):
            url = today_url
        elif utils.is_yesterday(date, tz=self.default_timezone):
            url = "https://public-api.misoenergy.org/api/FuelMix/Yesterday"
        else:
            raise NotSupported(
                "Only 'today' and yesterday's date are supported",
            )

        df = self._parse_fuel_mix(self._get_json(url, verbose=verbose))

        if url.endswith("/Yesterday"):
            # The Yesterday endpoint also returns today's intervals, and MISO moves the
            # endpoints to the new day some minutes after midnight. Until then Today
            # can still hold yesterday.
            day = utils._handle_date(date, self.default_timezone).normalize()
            if not (df["Interval Start"].dt.normalize() == day).any():
                df = self._parse_fuel_mix(self._get_json(today_url, verbose=verbose))
            df = df[df["Interval Start"].dt.normalize() == day].reset_index(drop=True)
            if df.empty:
                raise NoDataFoundException(f"No fuel mix data found for {day.date()}")

        return df

    def _parse_fuel_mix(self, raw_json: dict[str, dict]) -> pd.DataFrame:
        df = pd.json_normalize(raw_json["Fuel"]["Type"])
        df["INTERVALEST"] = pd.to_datetime(
            df["INTERVALEST"],
            format="%Y-%m-%d %I:%M:%S %p",
        ).dt.tz_localize(
            self.default_timezone,
        )

        df_pivoted = df.pivot(index="INTERVALEST", columns="CATEGORY", values="ACT")
        df_pivoted = df_pivoted.reset_index().rename(
            columns={"INTERVALEST": "Interval Start"},
        )
        df_pivoted = add_interval_end(df_pivoted, 5)
        df_pivoted.columns.name = None
        for col in [
            "Battery Storage",
            "Coal",
            "Imports",
            "Natural Gas",
            "Nuclear",
            "Other",
            "Solar",
            "Wind",
        ]:
            df_pivoted[col] = df_pivoted[col].astype("Int64")
        return df_pivoted

    def get_load(self, date: str | pd.Timestamp, verbose: bool = False) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if utils.is_today(date, tz=self.default_timezone):
            r = self._get_load_data(verbose=verbose)

            # The source holds yesterday until some minutes after midnight
            date = pd.to_datetime(r["LoadInfo"]["RefId"].split(" ")[0])

            df = pd.DataFrame([x["Load"] for x in r["LoadInfo"]["FiveMinTotalLoad"]])
            if df.empty:
                # From the move to the new day until its first interval
                raise NoDataFoundException(f"No load data found for {date.date()}")

            df["Interval Start"] = df["Time"].apply(
                lambda x, date=date: (
                    date
                    + pd.Timedelta(
                        hours=int(
                            x.split(":")[0],
                        ),
                        minutes=int(x.split(":")[1]),
                    )
                ),
            )
            df["Interval Start"] = df["Interval Start"].dt.tz_localize(
                self.default_timezone,
            )
            df = df.rename(columns={"Value": "Load"})
            df["Load"] = pd.to_numeric(df["Load"])
            df = add_interval_end(df, 5)
            return df

        else:
            raise NotSupported

    @support_date_range(frequency="DAY_START")
    def get_load_forecast(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        https://docs.misoenergy.org/marketreports/YYYYMMDD_df_al.xls
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        df = self._get_load_forecast_file(date)
        df = df.loc[
            df["Interval Start"] >= date,
            [col for col in df if "ActualLoad" not in col],
        ]
        df = utils.move_cols_to_front(
            df,
            ["Interval Start", "Interval End", "Publish Time"],
        ).drop(columns=["Market Day", "HourEnding"])
        # The header row is read as data, so every column starts out as object
        forecast_columns = [col for col in df if "MTLF" in col]
        df[forecast_columns] = df[forecast_columns].apply(pd.to_numeric)
        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency="DAY_START")
    def get_zonal_load_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        https://docs.misoenergy.org/marketreports/YYYYMMDD_df_al.xls
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if date.year < 2023:
            logger.info(
                f"Date is before 2023, getting historical zonal load data for {date.year}",
            )
            df = self.get_historical_zonal_load_hourly(date.year)
            if end is None:
                df = df[df["Interval Start"].dt.date == date.date()]
            else:
                df = df[(df["Interval Start"] >= date) & (df["Interval Start"] <= end)]
            return df.reset_index(drop=True)

        # NB: Report available is based on publish time, which is 12am the next day
        date = date + pd.Timedelta(days=1)
        df = self._get_load_forecast_file(date)

        df = df.rename(
            columns={
                "LRZ1 ActualLoad": "LRZ1",
                "LRZ2_7 ActualLoad": "LRZ2 7",
                "LRZ3_5 ActualLoad": "LRZ3 5",
                "LRZ4 ActualLoad": "LRZ4",
                "LRZ6 ActualLoad": "LRZ6",
                "LRZ8_9_10 ActualLoad": "LRZ8 9 10",
                "MISO ActualLoad": "MISO",
            },
        )

        df = utils.move_cols_to_front(
            df,
            ["Interval Start", "Interval End"],
        ).drop(columns=["Market Day", "HourEnding"])

        df = df.sort_values("Interval Start").reset_index(drop=True)
        df = df.dropna()
        df = df.astype(
            {
                "LRZ1": float,
                "LRZ2 7": float,
                "LRZ3 5": float,
                "LRZ4": float,
                "LRZ6": float,
                "LRZ8 9 10": float,
                "MISO": float,
            },
        )
        return df[
            [
                "Interval Start",
                "Interval End",
                "LRZ1",
                "LRZ2 7",
                "LRZ3 5",
                "LRZ4",
                "LRZ6",
                "LRZ8 9 10",
                "MISO",
            ]
        ]

    def _get_load_forecast_file(self, date: str | pd.Timestamp) -> pd.DataFrame:
        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_df_al.xls"
        logger.info(f"Downloading hourly load and load forecast data from {url}")
        # Locate the header row dynamically: MISO changed the file layout on
        # 2026-04-27 so the headers moved from row 4 to row 6, with extra blank
        # columns inserted from merged-cell artifacts.
        try:
            raw = pd.read_excel(url, sheet_name="Sheet1", header=None)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise NoDataFoundException(
                    f"No load forecast file found for {date.date()} at {url}",
                ) from error
            raise
        header_row = raw.index[raw.iloc[:, 0].astype(str).str.strip() == "Market Day"][
            0
        ]
        df = raw.iloc[header_row + 1 :].copy()
        df.columns = raw.iloc[header_row].values
        df = df.loc[:, df.columns.notna()]
        df = df.dropna(subset=["HourEnding"])
        df = df.loc[df["HourEnding"] != "HourEnding"]
        df.loc[:, "HourEnding"] = df["HourEnding"].astype(int)

        df["Interval End"] = (
            pd.to_datetime(df["Market Day"])
            + pd.to_timedelta(df["HourEnding"], unit="h")
        ).dt.tz_localize(self.default_timezone)

        df["Interval Start"] = df["Interval End"] - pd.Timedelta(hours=1)

        # Assume publish time is 12 am. MLTF is made every 15 minutes, but maybe
        # released only once a day
        # https://pubs.naruc.org/pub/64EABF52-1866-DAAC-99FB-ACEE7EEC8DAD
        df["Publish Time"] = date.normalize()

        df.columns = df.columns.map(lambda x: x.replace("(MWh)", "").strip())
        return df

    def _get_load_data(self, verbose: bool = False) -> dict:
        url = "https://public-api.misoenergy.org/api/RealTimeTotalLoad"
        r = self._get_json(url, verbose=verbose)
        return r

    def get_historical_zonal_load_hourly(self, year: int) -> pd.DataFrame:
        url = f"https://docs.misoenergy.org/marketreports/{year}12_dfal_HIST_xls.zip"
        logger.info(f"Downloading historical zonal load data from {url}")

        response = requests.get(url)
        with no_data_found_if_missing(url):
            response.raise_for_status()

        zip_data = io.BytesIO(response.content)

        with zipfile.ZipFile(zip_data) as z:
            excel_filename = z.namelist()[0]
            with z.open(excel_filename) as excel_file:
                df = pd.read_excel(
                    excel_file,
                    skiprows=5,
                    skipfooter=2,
                    dtype={"MarketDay": str, "HourEnding": str},
                )

        # NB: The first row is sometimes a header row, so we drop it
        df = df[df["MarketDay"] != "MarketDay"]
        df["MarketDay"] = pd.to_datetime(df["MarketDay"], format="%Y-%m-%d %H:%M:%S")
        df["HourEnding"] = df["HourEnding"].astype(int)
        df["Interval End"] = df["MarketDay"].dt.tz_localize(
            self.default_timezone,
        ) + pd.to_timedelta(df["HourEnding"], unit="h")
        df["Interval Start"] = df["Interval End"] - pd.Timedelta(hours=1)

        df_pivoted = df.pivot(
            index=["Interval Start", "Interval End"],
            columns="LoadResource Zone",
            values="ActualLoad (MWh)",
        ).reset_index()

        df_pivoted.columns.name = None
        if year in [2013, 2014]:
            df_pivoted["LRZ8_9_10"] = None

        df_pivoted = df_pivoted.rename(
            columns={
                "LRZ2_7": "LRZ2 7",
                "LRZ3_5": "LRZ3 5",
                "LRZ8_9_10": "LRZ8 9 10",
            },
        )
        df_pivoted = df_pivoted.astype(
            {
                "LRZ1": float,
                "LRZ2 7": float,
                "LRZ3 5": float,
                "LRZ4": float,
                "LRZ6": float,
                "LRZ8 9 10": float,
                "MISO": float,
            },
        )
        return (
            df_pivoted[
                [
                    "Interval Start",
                    "Interval End",
                    "LRZ1",
                    "LRZ2 7",
                    "LRZ3 5",
                    "LRZ4",
                    "LRZ6",
                    "LRZ8 9 10",
                    "MISO",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    # Older datasets do not have every region. In that case, we insert the column
    # as null
    solar_and_wind_forecast_region_cols = [
        "North",
        "Central",
        "South",
        "MISO",
    ]

    solar_and_wind_forecast_cols = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        *solar_and_wind_forecast_region_cols,
    ]

    @support_date_range(frequency="DAY_START")
    def get_solar_forecast(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_solar_and_wind_forecast_data(
            date,
            fuel="solar",
            verbose=verbose,
        )

    @support_date_range(frequency="DAY_START")
    def get_wind_forecast(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_solar_and_wind_forecast_data(
            date,
            fuel="wind",
            verbose=verbose,
        )

    def _get_mom_forecast_report(
        self,
        date: str | pd.Timestamp,
        verbose: bool = False,
    ) -> pd.ExcelFile:
        # Example url: https://docs.misoenergy.org/marketreports/20240327_mom.xlsx
        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_mom.xlsx"

        logger.info(f"Downloading mom forecast data from {url}")

        response = requests.get(url, timeout=60)
        if response.status_code == 404:
            raise NoDataFoundException(
                f"No solar or wind forecast found for {date}",
            )
        response.raise_for_status()

        # Ignore the UserWarning from openpyxl about styles
        warnings.filterwarnings("ignore", category=UserWarning, module="openpyxl")
        excel_file = pd.ExcelFile(io.BytesIO(response.content), engine="openpyxl")

        return excel_file

    def _get_solar_and_wind_forecast_data(
        self,
        date: str | pd.Timestamp,
        fuel: str,
        verbose: bool = False,
    ) -> pd.DataFrame:
        excel_file = self._get_mom_forecast_report(date, verbose)
        publish_time = pd.to_datetime(excel_file.book.properties.modified, utc=True)

        # The data schema changes on 2022-06-13
        skiprows = (
            4 if date > pd.Timestamp("2022-06-12", tz=self.default_timezone) else 3
        )

        df = (
            pd.read_excel(
                excel_file,
                sheet_name=f"{fuel.upper()} HOURLY",
                skiprows=skiprows,
                skipfooter=1,
            )
            .dropna(how="all")
            .assign(**{"Publish Time": publish_time})
        )

        # Handle older datasets
        df = df.rename(columns={"Day HE": "DAY HE"})

        # Convert column that looks like this **03/27/2024 1 **03/27/2024 24 or to
        # a valid datetime. Assume Hour Ending is in local time

        df["hour"] = df["DAY HE"].str.extract(r"(\d+)$").astype(int)
        df["date"] = pd.to_datetime(
            df["DAY HE"].str.replace("**", "").str.split(" ").str[0],
            format="%m/%d/%Y",
        )

        df["Interval Start"] = (
            pd.to_datetime(df["date"])
            + pd.to_timedelta(
                df["hour"] - 1,
                "h",
            )
            # This forecast does not handle DST changes
        ).dt.tz_localize(self.default_timezone)

        df["Interval End"] = df["Interval Start"] + pd.Timedelta(hours=1)

        for col in self.solar_and_wind_forecast_region_cols:
            if col not in df.columns:
                df[col] = pd.NA

        return df[self.solar_and_wind_forecast_cols]

    @support_date_range(frequency="W-MON")
    def get_lmp_real_time_5_min_final(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Retrieves real time final lmp data that includes price corrections to the
        preliminary real time data.

        Data from: https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=%2FMarketReportType%3AHistorical%20LMP%2FMarketReportName%3AWeekly%20Real-Time%205-Min%20LMP%20(zip)&t=10&p=0&s=MarketReportPublished&sd=desc
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if utils.is_today(date, tz=self.default_timezone):
            raise NotSupported("Only historical data is available for final LMPs")

        if date.weekday() != 0:
            logger.warning("Weekly LMP data is only available for Mondays")
            logger.warning("Changing date to the previous Monday")
            date -= pd.DateOffset(days=date.weekday())

        # The data file contains data starting two weeks before the date and
        # ending one week before the date. To get data that covers the date, we
        # need to add two weeks to the date
        date += pd.DateOffset(weeks=2)

        download_url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_5MIN_LMP.zip"

        with (
            no_data_found_if_missing(download_url),
            urllib.request.urlopen(download_url) as response,
        ):
            content = response.read()

        with zipfile.ZipFile(io.BytesIO(content)) as zip_file:
            csv_bytes = zip_file.read(zip_file.namelist()[0]).rstrip(b"\r\n")

        # Drop the one line disclaimer footer here: pandas' skipfooter needs the
        # python parser, which is about 10x slower on these 5 million row files
        csv_bytes = csv_bytes[: csv_bytes.rfind(b"\n") + 1]
        df = pd.read_csv(io.BytesIO(csv_bytes), skiprows=4)

        return self._handle_lmp_real_time_5_min_final(df, verbose)

    def _handle_lmp_real_time_5_min_final(
        self,
        df: pd.DataFrame,
        verbose: bool = False,
    ) -> pd.DataFrame:
        # Like the public five-minute feed, the file labels intervals by their end.
        df["Interval End"] = pd.to_datetime(df["MKTHOUR_EST"]).dt.tz_localize(
            self.default_timezone,
        )
        df["Interval Start"] = df["Interval End"] - pd.Timedelta(minutes=5)

        df = df.rename(
            columns={
                "CON_LMP": "Congestion",
                "LOSS_LMP": "Loss",
                "PNODENAME": "Location",
            },
        )
        node_to_type = self._get_node_to_type_mapping(verbose)

        df = df.merge(
            node_to_type,
            left_on="Location",
            right_on="Node",
            how="left",
        )

        df["Energy"] = df["LMP"] - df["Loss"] - df["Congestion"]
        df["Market"] = Markets.REAL_TIME_5_MIN_FINAL.value

        df = utils.move_cols_to_front(
            df,
            [
                "Interval Start",
                "Interval End",
                "Market",
                "Location",
                "Location Type",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ],
        ).drop(columns=["MKTHOUR_EST", "Node"])

        return df.sort_values("Interval Start").reset_index(drop=True)

    def _get_lmp_real_time_5_min_feed(
        self,
        url: str,
        verbose: bool = False,
    ) -> pd.DataFrame:
        logger.info(f"Downloading LMP data from {url}")
        response_json = self._get_json(url, verbose=verbose)

        # Convert JSON format to DataFrame
        data = pd.DataFrame(response_json["data"], columns=response_json["headers"])

        # MISO's public feed labels INTERVAL by the interval-ending time.
        data["Interval End"] = pd.to_datetime(data["INTERVAL"]).dt.tz_localize(
            self.default_timezone,
        )
        return data

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["latest", "today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
            Markets.REAL_TIME_HOURLY_FINAL: ["historical"],
            Markets.REAL_TIME_HOURLY_PRELIM: ["historical"],
        },
    )
    @support_date_range(frequency="DAY_START")
    def _get_lmp(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        market: str = Markets.REAL_TIME_5_MIN,
        locations: list = "ALL",
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Supported Markets:
            - ``REAL_TIME_5_MIN`` - (Prelim ExPost 5 Minute)
            - ``DAY_AHEAD_HOURLY`` - (ExPost Day Ahead Hourly)
            - ``REAL_TIME_HOURLY_FINAL`` - (Final ExPost Real Time Hourly)
            - ``REAL_TIME_HOURLY_PRELIM`` - (Prelim ExPost Real Time Hourly)
                Only 4 days of data available, with the most recent being yesterday.
        """
        if market == Markets.REAL_TIME_5_MIN:
            latest_url = "https://public-api.misoenergy.org/api/MarketPricing/GetRealTimeFiveMinExPost/Current"
            today_url = "https://public-api.misoenergy.org/api/MarketPricing/GetRealTimeFiveMinExPost/Rolling"
            yesterday_url = "https://public-api.misoenergy.org/api/MarketPricing/GetRealTimeFiveMinExPost/Previous"

            if date == "latest":
                url = latest_url
            elif utils.is_today(date, tz=self.default_timezone):
                url = today_url
            elif utils.is_yesterday(date, tz=self.default_timezone):
                url = yesterday_url
            else:
                raise NotSupported(
                    "Only today, yesterday, and latest are supported for 5 min LMPs",
                )

            data = self._get_lmp_real_time_5_min_feed(url, verbose=verbose)

            if url == yesterday_url:
                # MISO moves the feeds to the new day some minutes after midnight. Until
                # then Rolling can still hold yesterday. Empty if neither feed does.
                if not (data["Interval End"].dt.date == date.date()).any():
                    data = self._get_lmp_real_time_5_min_feed(today_url, verbose)
                data = data[data["Interval End"].dt.date == date.date()].copy()

            data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

            node_to_type_mapping = (
                MISO()
                ._get_node_to_type_mapping()
                .set_index("Node")["Location Type"]
                .to_dict()
            )
            data["Location Type"] = data["CPNODE"].map(node_to_type_mapping)
            data.rename(columns={"CPNODE": "Node"}, inplace=True)

            interval_duration = 5

        elif market in [
            Markets.REAL_TIME_HOURLY_FINAL,
            Markets.REAL_TIME_HOURLY_PRELIM,
            Markets.DAY_AHEAD_HOURLY,
        ]:
            date_str = date.strftime("%Y%m%d")

            if market == Markets.DAY_AHEAD_HOURLY:
                url = f"https://docs.misoenergy.org/marketreports/{date_str}_da_expost_lmp.csv"
            elif market == Markets.REAL_TIME_HOURLY_FINAL:
                url = f"https://docs.misoenergy.org/marketreports/{date_str}_rt_lmp_final.csv"
            elif market == Markets.REAL_TIME_HOURLY_PRELIM:
                url = f"https://docs.misoenergy.org/marketreports/{date_str}_rt_lmp_prelim.csv"

            logger.info(f"Downloading LMP data from {url}")
            with no_data_found_if_missing(url):
                raw_data = pd.read_csv(url, skiprows=4)
            # The parser keeps the minutes of the date it is given.
            data = self._handle_hourly_lmp(date.normalize(), raw_data)
            interval_duration = 60

        data = data.sort_values(["Interval Start", "Node"])
        data = add_interval_end(data, interval_duration)

        data = data.rename(
            columns={
                "Node": "Location",
                "Type": "Location Type",
                "LMP": "LMP",
                "MLC": "Loss",
                "MCC": "Congestion",
            },
        )

        data[["LMP", "Loss", "Congestion"]] = data[["LMP", "Loss", "Congestion"]].apply(
            pd.to_numeric,
            errors="coerce",
        )

        data["Energy"] = data["LMP"] - data["Loss"] - data["Congestion"]
        data["Market"] = market.value

        data = data[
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
            ]
        ]

        data = utils.filter_lmp_locations(data, locations)

        return data

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["latest", "today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
            Markets.REAL_TIME_HOURLY_FINAL: ["historical"],
            Markets.REAL_TIME_HOURLY_PRELIM: ["historical"],
        },
    )
    def get_lmp(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        market: str = Markets.REAL_TIME_5_MIN,
        locations: list = "ALL",
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Deprecated. Use the per-dataset methods instead:
        :meth:`get_lmp_real_time_5_min`, :meth:`get_lmp_day_ahead_hourly`,
        :meth:`get_lmp_real_time_hourly_prelim`,
        :meth:`get_lmp_real_time_hourly_final`.
        """
        warnings.warn(
            "MISO.get_lmp is deprecated; use the per-dataset methods "
            "get_lmp_real_time_5_min, get_lmp_day_ahead_hourly, "
            "get_lmp_real_time_hourly_prelim, or get_lmp_real_time_hourly_final "
            "instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._get_lmp(
            date,
            end=end,
            market=market,
            locations=locations,
            verbose=verbose,
        )

    def get_lmp_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get prelim ExPost real-time 5-minute LMPs for all nodes.

        Only today, yesterday, and "latest" are supported.
        """
        return self._get_lmp(
            date,
            end=end,
            market=Markets.REAL_TIME_5_MIN,
            locations="ALL",
            verbose=verbose,
        )

    def get_lmp_day_ahead_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get ExPost day-ahead hourly LMPs for all nodes."""
        return self._get_lmp(
            date,
            end=end,
            market=Markets.DAY_AHEAD_HOURLY,
            locations="ALL",
            verbose=verbose,
        )

    def get_lmp_day_ahead_hourly_ex_ante(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame:
        """Get ExAnte day-ahead hourly LMPs for all nodes from MISO's public
        daily market report files.

        Returns the same columns, types, and row order as
        :meth:`gridstatus.miso_api.MISOAPI.get_lmp_day_ahead_hourly_ex_ante`
        without needing an API key. A single date returns the whole market day
        and a date range returns the hours from date up to but not including
        end. Raises :class:`NoDataFoundException` when MISO does not serve the
        file for a market day.

        Data from: https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=%2FMarketReportType%3AHistorical%20LMP%2FMarketReportName%3ADay-Ahead%20Market%20ExAnte%20LMPs%20(csv)&t=10&p=0&s=MarketReportPublished&sd=desc
        """
        return self._get_lmp_day_ahead_hourly_from_market_reports(
            date,
            end=end,
            market=Markets.DAY_AHEAD_HOURLY_EX_ANTE,
            verbose=verbose,
            **kwargs,
        )

    def get_lmp_day_ahead_hourly_ex_post(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame:
        """Get ExPost day-ahead hourly LMPs for all nodes from MISO's public
        daily market report files.

        Returns the same columns, types, and row order as
        :meth:`gridstatus.miso_api.MISOAPI.get_lmp_day_ahead_hourly_ex_post`
        without needing an API key. A single date returns the whole market day
        and a date range returns the hours from date up to but not including
        end. Raises :class:`NoDataFoundException` when MISO does not serve the
        file for a market day.

        Data from: https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=%2FMarketReportType%3AHistorical%20LMP%2FMarketReportName%3ADay-Ahead%20Market%20ExPost%20LMPs%20(csv)&t=10&p=0&s=MarketReportPublished&sd=desc
        """
        return self._get_lmp_day_ahead_hourly_from_market_reports(
            date,
            end=end,
            market=Markets.DAY_AHEAD_HOURLY_EX_POST,
            verbose=verbose,
            **kwargs,
        )

    def _get_lmp_day_ahead_hourly_from_market_reports(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None,
        market: Markets,
        verbose: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        data = self._get_lmp_day_ahead_hourly_market_report(
            date,
            end=end,
            market=market,
            verbose=verbose,
            **kwargs,
        )

        if isinstance(date, tuple):
            date, end = date
        if end is None:
            return data

        # The files hold whole market days, so keep only the requested hours.
        if isinstance(end, str) and end.lower() == "today":
            end = pd.Timestamp.now(tz=self.default_timezone).normalize() + (
                pd.DateOffset(days=1)
            )
        range_start = utils._handle_date(date, self.default_timezone).floor("h")
        range_end = utils._handle_date(end, self.default_timezone)

        return data[
            (data["Interval Start"] >= range_start)
            & (data["Interval Start"] < range_end)
        ].reset_index(drop=True)

    @support_date_range(frequency="DAY_START")
    def _get_lmp_day_ahead_hourly_market_report(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        market: Markets = Markets.DAY_AHEAD_HOURLY_EX_POST,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Read one market day of day-ahead LMPs from a public market report file."""
        file_name = DAY_AHEAD_LMP_MARKET_REPORT_FILE_NAMES[market]
        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_{file_name}.csv"

        logger.info(f"Downloading LMP data from {url}")
        try:
            raw_data = pd.read_csv(url, skiprows=4)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise NoDataFoundException(
                    f"No {market.value} LMP file found for {date.strftime('%Y-%m-%d')} at {url}",
                ) from error
            raise

        # A range can start partway through an hour, and the parser keeps the
        # minutes of the date it is given.
        data = self._handle_hourly_lmp(date.normalize(), raw_data)
        data.columns.name = None
        data["Interval End"] = data["Interval Start"] + pd.Timedelta(hours=1)
        data["Market"] = market.value

        data = data.rename(
            columns={
                "Node": "Location",
                "Type": "Location Type",
                "MCC": "Congestion",
                "MLC": "Loss",
            },
        )

        # The files have no energy component. They publish prices to the cent, so
        # round away floating point error from the subtraction.
        data["Energy"] = (data["LMP"] - data["Congestion"] - data["Loss"]).round(2)

        data = data[
            [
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
        ]

        return data.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    def get_lmp_real_time_hourly_prelim(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get prelim ExPost real-time hourly LMPs for all nodes.

        Only 4 days of data available, with the most recent being yesterday.
        """
        return self._get_lmp(
            date,
            end=end,
            market=Markets.REAL_TIME_HOURLY_PRELIM,
            locations="ALL",
            verbose=verbose,
        )

    def get_lmp_real_time_hourly_final(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get final ExPost real-time hourly LMPs for all nodes."""
        return self._get_lmp(
            date,
            end=end,
            market=Markets.REAL_TIME_HOURLY_FINAL,
            locations="ALL",
            verbose=verbose,
        )

    def _handle_hourly_lmp(
        self,
        date: str | pd.Timestamp,
        raw_data: pd.DataFrame,
    ) -> pd.DataFrame:
        data_melted = raw_data.melt(
            id_vars=["Node", "Type", "Value"],
            value_vars=[col for col in raw_data.columns if col.startswith("HE")],
            var_name="HE",
            value_name="value",
        )

        data = data_melted.pivot_table(
            index=["Node", "Type", "HE"],
            columns="Value",
            values="value",
            aggfunc="first",
        ).reset_index()

        data["Interval Start"] = (
            data["HE"]
            .apply(
                lambda x: date.replace(tzinfo=None, hour=int(x.split(" ")[1]) - 1),
            )
            .dt.tz_localize(self.default_timezone)
        )

        return data

    def _get_node_to_type_mapping(self, verbose: bool = False) -> pd.DataFrame:
        # use dam to get location types
        today = utils._handle_date("today", self.default_timezone)
        url = f"https://docs.misoenergy.org/marketreports/{today.strftime('%Y%m%d')}_da_expost_lmp.csv"
        logger.info(f"Downloading LMP data from {url}")
        today_dam_data = pd.read_csv(url, skiprows=4)
        node_to_type = (
            today_dam_data[["Node", "Type"]]
            .drop_duplicates()
            .rename(columns={"Type": "Location Type"})
        )

        return node_to_type

    def get_raw_interconnection_queue(self, verbose: bool = False) -> BinaryIO:
        url = "https://www.misoenergy.org/api/giqueue/getprojects"

        msg = f"Downloading interconnection queue from {url}"
        logger.info(msg)

        response = requests.get(url, headers="")
        return utils.get_response_blob(response)

    def get_interconnection_queue(self, verbose: bool = False) -> pd.DataFrame:
        """Get the interconnection queue

        Returns:
            pandas.DataFrame: Interconnection queue
        """
        raw_data = self.get_raw_interconnection_queue(verbose)
        data = json.loads(raw_data.read().decode("utf-8"))
        # todo there are also study documents available:  https://www.misoenergy.org/planning/generator-interconnection/GI_Queue/gi-interactive-queue/
        # there is also a map that plots the locations of these projects:
        queue = pd.DataFrame(data)

        queue = queue.rename(
            columns={
                "postGIAStatus": "Post Generator Interconnection Agreement Status",
                "doneDate": "Interconnection Approval Date",
            },
        )

        queue["Capacity (MW)"] = queue[
            [
                "summerNetMW",
                "winterNetMW",
            ]
        ].max(axis=1)

        rename = {
            "projectNumber": "Queue ID",
            "county": "County",
            "state": "State",
            "transmissionOwner": "Transmission Owner",
            "poiName": "Interconnection Location",
            "queueDate": "Queue Date",
            "withdrawnDate": "Withdrawn Date",
            "applicationStatus": "Status",
            "Capacity (MW)": "Capacity (MW)",
            "summerNetMW": "Summer Capacity (MW)",
            "winterNetMW": "Winter Capacity (MW)",
            "negInService": "Proposed Completion Date",
            "fuelType": "Generation Type",
        }

        extra_columns = [
            "facilityType",
            "Post Generator Interconnection Agreement Status",
            "Interconnection Approval Date",
            "inService",
            "giaToExec",
            "studyCycle",
            "studyGroup",
            "studyPhase",
            "svcType",
            "dp1ErisMw",
            "dp1NrisMw",
            "dp2ErisMw",
            "dp2NrisMw",
            "sisPhase1",
        ]

        missing = [
            # todo the actual complettion date
            # can be calculated by looking at status and other date columns
            "Actual Completion Date",
            "Withdrawal Comment",
            "Project Name",
            "Interconnecting Entity",
        ]

        queue = utils.format_interconnection_df(
            queue=queue,
            rename=rename,
            extra=extra_columns,
            missing=missing,
        )

        return queue

    @support_date_range(frequency="DAY_START")
    def get_generation_outages_forecast(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the forecasted generation outages published on the date for the next
        seven days."""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_generation_outages_data(date, type="forecast", verbose=verbose)

    @support_date_range(frequency="DAY_START")
    def get_generation_outages_estimated(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the estimated generation outages published on the date for the past 30
        days. NOTE: since these are estimates, they change with each file published.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        return self._get_generation_outages_data(date, type="actual", verbose=verbose)

    def _get_generation_outages_data(
        self,
        date: str | pd.Timestamp,
        type: str = "forecast",
        verbose: bool = False,
    ) -> pd.DataFrame:
        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_mom.xlsx"

        logger.info(f"Downloading outages {type} data from {url}")

        skiprows = 6
        nrows = 17

        if type == "actual":
            skiprows = 26

        # There's an unavoidable warning from openpyxl about styles so we suppress it
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                category=UserWarning,
                module=re.escape("openpyxl.styles.stylesheet"),
            )
            with no_data_found_if_missing(url):
                data = pd.read_excel(
                    url,
                    sheet_name="OUTAGE",
                    skiprows=skiprows,
                    nrows=nrows,
                )

        data.columns = [col.replace(" **", "").strip() for col in data.columns]
        data.columns = ["Region", "Type"] + list(data.columns[2:])

        # Some of the files have empty columns called "Unnamed x" that we need to drop
        data = data.drop(columns=[col for col in data.columns if "Unnamed" in col])

        data = data.melt(id_vars=["Region", "Type"], value_name="MW", var_name="Date")
        data = data.pivot(index=["Region", "Date"], columns=["Type"])

        data.columns = data.columns.droplevel(0)
        data.columns.name = None

        data = data.reset_index()

        data["Interval Start"] = pd.to_datetime(
            data["Date"],
            format="mixed",
        ).dt.tz_localize(self.default_timezone)

        data["Interval End"] = data["Interval Start"] + pd.DateOffset(days=1)
        data["Publish Time"] = date.normalize()

        rename_dict = {
            "Derated": "Derated Outages MW",
            "Forced": "Forced Outages MW",
            "Planned": "Planned Outages MW",
            "Unplanned": "Unplanned Outages MW",
        }

        return (
            data.rename(columns=rename_dict)[
                ["Interval Start", "Interval End", "Publish Time", "Region"]
                + list(rename_dict.values())
            ]
            .sort_values(["Interval Start", "Region"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_binding_constraints_supplemental(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the supplemental binding constraints data from MISO.

        Supports both XLS and XLSX reports, including continuation sheets.

        Source URL: https://www.misoenergy.org/markets-and-operations/real-time--market-data/market-reports/#nt=%2FMarketReportType%3ADay-Ahead%2FMarketReportName%3ABinding Constraints Supplemental (xls)&t=10&p=0&s=MarketReportPublished&sd=desc

        Args:
            date (str | pd.Timestamp): Start date
            end (str | pd.Timestamp, optional): End date. Defaults to None.
            verbose (bool, optional): Verbosity. Defaults to False.

        Returns:
            pandas.DataFrame: Supplemental binding constraints data
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date - pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_da_bcsf.xls"
        logger.info(f"Downloading supplemental binding constraints data from {url}")

        try:
            excel_file = pd.ExcelFile(url)
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            url = url.removesuffix(".xls") + ".xlsx"
            logger.info(f"Downloading supplemental binding constraints data from {url}")
            with no_data_found_if_missing(url):
                excel_file = pd.ExcelFile(url)
        market_date, _publish_date = self._get_constraint_header_dates_from_excel(
            excel_file,
        )
        data = pd.read_excel(excel_file, skiprows=3)
        # XLS sheets stop at 65,536 rows. Continuation sheets have no header.
        sheets = [data]
        for sheet in excel_file.sheet_names[1:]:
            continuation = pd.read_excel(excel_file, sheet_name=sheet, header=None)
            if len(continuation.columns) != len(data.columns):
                raise ValueError(f"Unexpected supplemental report sheet: {sheet}")
            continuation.columns = data.columns
            sheets.append(continuation)
        data = pd.concat(sheets, ignore_index=True)
        # The final sheet ends with MISO's disclaimer, not another constraint.
        data = data.loc[
            ~data["Constraint ID"]
            .astype(str)
            .str.startswith("MISO MAKES NO REPRESENTATIONS")
        ].copy()
        for column in ["Constraint ID", "Direction"]:
            data[column] = pd.to_numeric(data[column], errors="raise").astype("int64")
        data["Date"] = market_date

        return data[
            [
                "Date",
                "Constraint ID",
                "Constraint Name",
                "Contingency Name",
                "Constraint Type",
                "Flowgate Name",
                "Device Type",
                "Key1",
                "Key2",
                "Key3",
                "Direction",
                "From Area",
                "To Area",
                "From Station",
                "To Station",
                "From KV",
                "To KV",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_binding_constraints_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date - pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_da_bc.xls"
        logger.info(f"Downloading day-ahead binding constraints data from {url}")

        with no_data_found_if_missing(url):
            excel_file = pd.ExcelFile(url)
        market_date, _publish_date = self._get_constraint_header_dates_from_excel(
            excel_file,
        )
        data = pd.read_excel(
            excel_file,
            skiprows=3,
            dtype={
                "Constraint Description": object,
                "Reason": object,
                "Shadow Price": float,
                "BP1": float,
                "PC1": float,
                "BP2": float,
                "PC2": float,
            },
        )

        data["Interval End"] = market_date + pd.to_timedelta(
            data["Hour of Occurrence"],
            unit="h",
        )
        data["Interval Start"] = data["Interval End"] - pd.Timedelta(hours=1)
        data = data.rename(
            columns={
                "Branch Name ( Branch Type / From CA / To CA )": "Branch Name",
                "Constraint_ID": "Constraint ID",
            },
        )

        return data[
            [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "Reason",
            ]
        ]

    @staticmethod
    def _parse_accounting_prices(prices: pd.Series) -> pd.Series:
        """Convert prices like "$5.10" and "($1033.61)", which is negative."""
        return pd.to_numeric(
            prices.str.replace(r"[$)]", "", regex=True).str.replace("(", "-"),
        )

    def _parse_real_time_constraint_interval_end(self, labels: pd.Series) -> pd.Series:
        """Convert a market date and hour. The hour 00:00 ends the market day."""
        interval_end = pd.to_datetime(labels).dt.tz_localize(self.default_timezone)
        is_midnight = interval_end == interval_end.dt.normalize()
        return interval_end + pd.to_timedelta(is_midnight.astype(int), unit="D")

    # NOTE(kladar): Mostly this method is used for efficient backfilling
    def get_binding_constraints_day_ahead_yearly_historical(
        self,
        year: int,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the day-ahead binding constraints data from MISO for a given year.

        Args:
            year (int): Year
            verbose (bool, optional): Verbosity. Defaults to False.

        Returns:
            pandas.DataFrame: Historical day-ahead binding constraints data
        """
        url = f"https://docs.misoenergy.org/marketreports/{year}_da_bc_HIST.csv"
        logger.info(f"Downloading day-ahead binding constraints data from {url}")

        with no_data_found_if_missing(url):
            data = pd.read_csv(
                url,
                skiprows=2,
                dtype={"Constraint Description": object},
                low_memory=False,
            )
        data = data.iloc[:-2]  # The last two rows are a report name and a disclaimer
        # The yearly file leaves out these columns of the daily report
        data = data.assign(**{"Flowgate NERC ID": float("nan"), "Reason": None})
        data["Interval End"] = pd.to_datetime(data["Market Date"]).dt.tz_localize(
            self.default_timezone,
        ) + pd.to_timedelta(data["Hour of Occurrence"].astype(int), unit="h")
        data["Interval Start"] = data["Interval End"] - pd.Timedelta(hours=1)

        data = data.rename(
            columns={
                "Branch Name ( Branch Type / From CA / To CA )": "Branch Name",
            },
        )
        data = data.rename(
            columns={
                "Constraint_ID": "Constraint ID",
            },
        )
        data["Shadow Price"] = self._parse_accounting_prices(data["Shadow Price"])
        for column in ["Constraint ID", "Override"]:
            data[column] = pd.to_numeric(data[column])

        return data[
            [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "Reason",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_subregional_power_balance_constraints_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date - pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_da_pbc.csv"
        logger.info(
            f"Downloading day-ahead subregional power balance constraints data from {url}",
        )

        with no_data_found_if_missing(url):
            data = pd.read_csv(
                url,
                skiprows=3,
                index_col=False,
                dtype={
                    "PRELIMINARY_SHADOW_PRICE": float,
                    "BP1": float,
                    "PC1": float,
                    "BP2": float,
                    "PC2": float,
                    "BP3": float,
                    "PC3": float,
                    "BP4": float,
                    "PC4": float,
                    "REASON": object,
                },
            )

        # NOTE(kladar): The last row is a text disclaimer, and there is a leading space
        # in the column names, so we clean it all up.
        data = data.iloc[:-1]
        data.columns = data.columns.str.strip()
        if data.empty:
            return data[
                [
                    "Interval Start",
                    "Interval End",
                    "CONSTRAINT_NAME",
                    "PRELIMINARY_SHADOW_PRICE",
                    "CURVETYPE",
                    "BP1",
                    "PC1",
                    "BP2",
                    "PC2",
                    "BP3",
                    "PC3",
                    "BP4",
                    "PC4",
                    "OVERRIDE",
                    "REASON",
                ]
            ]

        # Unlike the real-time report, the day-ahead report labels intervals by their
        # start: a market day's hours run from 00:00 to 23:00.
        data["Interval Start"] = pd.to_datetime(data["MARKET_HOUR_EST"]).dt.tz_localize(
            self.default_timezone,
        )
        data["Interval End"] = data["Interval Start"] + pd.Timedelta(hours=1)

        return data[
            [
                "Interval Start",
                "Interval End",
                "CONSTRAINT_NAME",
                "PRELIMINARY_SHADOW_PRICE",
                "CURVETYPE",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "BP3",
                "PC3",
                "BP4",
                "PC4",
                "OVERRIDE",
                "REASON",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_reserve_product_binding_constraints_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date - pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_da_rpe.xls"
        logger.info(
            f"Downloading day-ahead reserve product binding constraints data from {url}",
        )

        with no_data_found_if_missing(url):
            excel_file = pd.ExcelFile(url)
        market_date, _publish_date = self._get_constraint_header_dates_from_excel(
            excel_file,
        )
        data = pd.read_excel(excel_file, skiprows=3)
        data = data.iloc[:-1]
        print(data)
        print(market_date)
        data["Interval End"] = market_date + pd.to_timedelta(
            data[
                "Hour of Occurence"
            ],  # NOTE(kladar): sic, this is a persistent typo in the header from MISO
            unit="h",
        )

        if data.empty:
            return data[
                [
                    "Interval Start",
                    "Interval End",
                    "Constraint Name",
                    "Shadow Price",
                    "Constraint Description",
                ]
            ]

        data["Interval Start"] = data["Interval End"] - pd.Timedelta(hours=1)

        # Older reports don't have this column
        if "Constraint Description" not in data.columns:
            data["Constraint Description"] = None

        return data[
            [
                "Interval Start",
                "Interval End",
                "Constraint Name",
                "Shadow Price",
                "Constraint Description",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_binding_constraints_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date + pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_rt_bc.xls"
        logger.info(f"Downloading real-time binding constraints data from {url}")

        with no_data_found_if_missing(url):
            excel_file = pd.ExcelFile(url)
        market_date, _publish_date = self._get_constraint_header_dates_from_excel(
            excel_file,
        )
        data = pd.read_excel(
            excel_file,
            skiprows=3,
            dtype={
                "Constraint Description": object,
                "Preliminary Shadow Price": float,
                "BP1": float,
                "PC1": float,
                "BP2": float,
                "PC2": float,
            },
        )

        data["Interval End"] = self._parse_real_time_constraint_interval_end(
            market_date.strftime("%Y-%m-%d")
            + " "
            # NOTE(kladar): sic, there are two spaces between "Hour of" and "Occurrence".
            # The hour is text such as "00:05". A reissued report can hold Excel times.
            + data["Hour of  Occurrence"].astype(str).str[:5],
        )

        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)
        # The report lists the rows that end the market day first
        data = data.sort_values("Interval Start", kind="stable", ignore_index=True)
        data = data.rename(
            columns={
                "Branch Name ( Branch Type / From CA / To CA )": "Branch Name",
            },
        )

        return data[
            [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
            ]
        ]

    # NOTE(kladar): Mostly this method is used for efficient backfilling
    def get_binding_constraints_real_time_yearly_historical(
        self,
        year: int,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the real-time binding constraints data from MISO for a given year.

        Args:
            year (int): Year
            verbose (bool, optional): Verbosity. Defaults to False.

        Returns:
            pandas.DataFrame: Historical real-time binding constraints data
        """
        url = f"https://docs.misoenergy.org/marketreports/{year}_rt_bc_HIST.csv"
        logger.info(f"Downloading real-time binding constraints data from {url}")

        with no_data_found_if_missing(url):
            data = pd.read_csv(
                url,
                skiprows=2,
                dtype={
                    "Constraint Description": object,
                },
                low_memory=False,
            )
        data = data.iloc[
            :-2
        ]  # NOTE(kladar): The last two rows are report descriptions and disclaimers
        data["Interval End"] = self._parse_real_time_constraint_interval_end(
            data["Market Date"] + " " + data["Hour of Occurrence"],
        )
        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

        data = data.rename(
            columns={
                "Branch Name ( Branch Type / From CA / To CA )": "Branch Name",
            },
        )
        data = data.rename(
            columns={
                "Flowgate NERCID": "Flowgate NERC ID",
                "Constraint_ID": "Constraint ID",
            },
        )
        data["Preliminary Shadow Price"] = self._parse_accounting_prices(
            data["Preliminary Shadow Price"],
        )
        for column in ["Flowgate NERC ID", "Constraint ID", "Override"]:
            data[column] = pd.to_numeric(data[column])

        return data[
            [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_binding_constraint_overrides_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date + pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_rt_or.xls"
        logger.info(
            f"Downloading real-time binding constraint overrides data from {url}",
        )

        with no_data_found_if_missing(url):
            excel_file = pd.ExcelFile(url)
        market_date, _publish_date = self._get_constraint_header_dates_from_excel(
            excel_file,
        )
        data = pd.read_excel(
            excel_file,
            skiprows=3,
            dtype={
                "Constraint Description": object,
                "BP1": float,
                "PC1": float,
                "BP2": float,
                "PC2": float,
                "Reason": object,
            },
        )

        # A report with no overrides has no values to infer the type from
        data["Override"] = pd.to_numeric(data["Override"])

        data["Interval End"] = self._parse_real_time_constraint_interval_end(
            market_date.strftime("%Y-%m-%d")
            + " "
            # NOTE(kladar): sic, there are two spaces between "Hour of" and "Occurrence".
            # The hour is text such as "00:05". A reissued report can hold Excel times.
            + data["Hour of  Occurrence"].astype(str).str[:5],
        )

        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

        data = data.rename(
            columns={
                "Branch Name ( Branch Type / From CA / To CA )": "Branch Name",
            },
        )
        return data[
            [
                "Interval Start",
                "Interval End",
                "Flowgate NERC ID",
                "Constraint Name",
                "Branch Name",
                "Contingency Description",
                "Preliminary Shadow Price",
                "Constraint Description",
                "Override",
                "Curve Type",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "Reason",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_subregional_power_balance_constraints_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date + pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_rt_pbc.csv"
        logger.info(
            f"Downloading real-time subregional power balance constraints data from {url}",
        )

        with no_data_found_if_missing(url):
            data = pd.read_csv(
                url,
                skiprows=3,
                index_col=False,
                dtype={
                    "PRELIMINARY_SHADOW_PRICE": float,
                    "BP1": float,
                    "PC1": float,
                    "BP2": float,
                    "PC2": float,
                    "BP3": float,
                    "PC3": float,
                    "BP4": float,
                    "PC4": float,
                    "REASON": object,
                },
            )

        # NOTE(kladar): The last row is a text disclaimer, and there is a leading space
        # in the column names, so we clean it all up.
        data = data.iloc[:-1]
        data.columns = data.columns.str.strip()
        if data.empty:
            return data[
                [
                    "Interval Start",
                    "Interval End",
                    "CONSTRAINT_NAME",
                    "PRELIMINARY_SHADOW_PRICE",
                    "CURVETYPE",
                    "BP1",
                    "PC1",
                    "BP2",
                    "PC2",
                    "BP3",
                    "PC3",
                    "BP4",
                    "PC4",
                    "OVERRIDE",
                    "REASON",
                ]
            ]

        data["Interval End"] = pd.to_datetime(data["MARKET_HOUR_EST"]).dt.tz_localize(
            self.default_timezone,
        )
        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

        return data[
            [
                "Interval Start",
                "Interval End",
                "CONSTRAINT_NAME",
                "PRELIMINARY_SHADOW_PRICE",
                "CURVETYPE",
                "BP1",
                "PC1",
                "BP2",
                "PC2",
                "BP3",
                "PC3",
                "BP4",
                "PC4",
                "OVERRIDE",
                "REASON",
            ]
        ]

    @support_date_range(frequency="DAY_START")
    def get_reserve_product_binding_constraints_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        query_date = date + pd.Timedelta("1D")
        url = f"https://docs.misoenergy.org/marketreports/{query_date.strftime('%Y%m%d')}_rt_rpe.xls"
        logger.info(
            f"Downloading real-time reserve product binding constraints data from {url}",
        )

        with no_data_found_if_missing(url):
            data = pd.read_excel(url, skiprows=3)

        # NOTE(kladar): The last row is a text disclaimer, and there is a leading space
        # in the column names, so we clean it all up.
        data = data.iloc[:-1]
        if data.empty:
            return data[
                [
                    "Interval Start",
                    "Interval End",
                    "Constraint Name",
                    "Shadow Price",
                    "Constraint Description",
                ]
            ]

        data["Interval End"] = pd.to_datetime(data["Time of Occurence"]).dt.tz_localize(
            self.default_timezone,
        )  # NOTE(kladar) sic, this is a persistent typo from MISO
        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

        # Older reports don't have this column
        if "Constraint Description" not in data.columns:
            data["Constraint Description"] = None

        return data[
            [
                "Interval Start",
                "Interval End",
                "Constraint Name",
                "Shadow Price",
                "Constraint Description",
            ]
        ]

    @support_date_range(frequency=None, default_error="raise")
    def get_binding_constraints_real_time_intraday(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time binding constraints data from MISO's intraday API.

        This provides active real-time constraint data updated every 5 minutes.
        Only supports "latest" data.

        Args:
            date: Must be "latest".
            end: Not used.
            verbose: If True, prints additional information during data retrieval.

        Returns:
            DataFrame with real-time binding constraint data.
        """
        if date != "latest":
            raise NotSupported(
                "Only latest MISO real-time binding constraints data is available."
                " Use 'latest' as date.",
            )

        url = "https://public-api.misoenergy.org/api/BindingConstraints/RealTime"
        logger.info(f"Downloading real-time binding constraints data from {url}")

        response_json = self._get_json(url, verbose=verbose)
        return self._parse_binding_constraints_real_time_intraday(response_json)

    def _parse_binding_constraints_real_time_intraday(
        self,
        response_json: dict,
    ) -> pd.DataFrame:
        constraints = response_json.get("Constraint", [])

        if not constraints:
            raise NoDataFoundException("No real-time binding constraints data found")

        df = pd.DataFrame(constraints)

        # MISO publishes empty binding constraints when there are no active constraints
        if (df["Name"] == "None").all():
            raise NoDataFoundException("No real-time binding constraints data found")

        # Period is Interval End
        df["Interval End"] = pd.to_datetime(df["Period"]).dt.tz_localize(
            self.default_timezone,
        )

        df = df.rename(
            columns={
                "Name": "Constraint Name",
                "Price": "Shadow Price",
                "OVERRIDE": "Override",
                "CURVETYPE": "Curve Type",
            },
        )

        # Shadow price is a float, all others are integers
        df["Shadow Price"] = pd.to_numeric(df["Shadow Price"], errors="coerce")
        for col in ["Override", "BP1", "PC1", "BP2", "PC2"]:
            df[col] = df[col].replace({"": None}).astype("Int64")

        df["Interval Start"] = df["Interval End"] - pd.Timedelta(minutes=5)

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Constraint Name",
                    "Shadow Price",
                    "Override",
                    "Curve Type",
                    "BP1",
                    "PC1",
                    "BP2",
                    "PC2",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    def _get_constraint_header_dates_from_excel(
        self,
        file: pd.ExcelFile,
    ) -> tuple[pd.Timestamp, pd.Timestamp]:
        header = pd.read_excel(file, nrows=2, usecols=[0])
        market_date = pd.to_datetime(header.iloc[0, 0].split(": ")[1]).tz_localize(
            self.default_timezone,
        )
        publish_date = pd.to_datetime(header.iloc[1, 0].split(": ")[1]).tz_localize(
            self.default_timezone,
        )
        return market_date, publish_date

    @support_date_range(frequency="DAY_START")
    def get_look_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_sr_la_rg.csv"
        logger.info(f"Downloading look-ahead hourly data from {url}")

        publish_time = date.normalize()

        try:
            df = pd.read_csv(url, skiprows=3, skipfooter=15, engine="python")
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise NoDataFoundException(
                    f"No look-ahead file found for {date.date()} at {url}",
                ) from error
            raise
        id_cols = ["Hourend_EST", "Region"]
        value_cols = [col for col in df.columns if col not in id_cols]

        df_melted = df.melt(
            id_vars=id_cols,
            value_vars=value_cols,
            var_name="date_col",
            value_name="value",
        )

        df_melted["date"] = df_melted["date_col"].str.extract(r"(\d{2}/\d{2}/\d{4})")
        df_melted["type"] = (
            df_melted["date_col"]
            .str.contains("Outage")
            .map({True: "Outage", False: "MTLF"})
        )

        df_wide = df_melted.pivot(
            index=["Hourend_EST", "Region", "date"],
            columns="type",
            values="value",
        ).reset_index()

        df_wide["Hour Ending"] = (
            df_wide["Hourend_EST"]
            .str.extract(r"Hour   (\d+)")[0]
            .astype(int)
            .sub(1)  # Subtract 1 to convert from 1-24 to 0-23
            .astype(str)
            .str.zfill(2)
        )

        df_wide["Interval End"] = pd.to_datetime(
            df_wide["date"] + " " + df_wide["Hour Ending"],
            format="mixed",
        ).dt.tz_localize(self.default_timezone, nonexistent="shift_forward")
        df_wide["Interval End"] = df_wide["Interval End"] + pd.Timedelta(
            hours=1,
        )  # Add back hour from 1-24 to 0-23 conversion
        df_wide["Interval Start"] = df_wide["Interval End"] - pd.Timedelta(hours=1)
        df_wide["Publish Time"] = publish_time
        df_wide["MTLF"] = df_wide["MTLF"] * 1000  # GW to MW
        df_wide["Outage"] = df_wide["Outage"] * 1000  # GW to MW

        final_df = (
            df_wide[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "Region",
                    "MTLF",
                    "Outage",
                ]
            ]
            .sort_values(["Interval Start", "Region"])
            .reset_index(drop=True)
        )

        return final_df

    @support_date_range(frequency=None, default_error="raise")
    def get_interchange_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date != "latest":
            raise NotSupported(
                "Only latest MISO interchange data is available. Use 'latest' as date.",
            )

        # The actuals are available with historical data in the Imports endpoint. Data
        # in this file is in UTC, confirmed using https://publiccharts.misoenergy.org/charts/interchange
        actual_url = "https://public-api.misoenergy.org/api/Interchange/GetNai/Imports"

        # Scheduled data with historical 5-minute data including all components. Data
        # in this file is in EST, confirmed using https://publiccharts.misoenergy.org/charts/interchange
        scheduled_url = (
            "https://public-api.misoenergy.org/api/Interchange/GetNsi/FiveMinute"
        )

        logger.info(
            f"Downloading interchange data from {scheduled_url} and {actual_url}",
        )

        # Get actual data - new API returns array of historical values
        actual_response = self._get_json(actual_url, verbose=verbose)
        actual_data = pd.DataFrame(actual_response)

        # Parse actual data timestamp (format: "2025-12-10 2:15:00 AM")
        actual_data["Time"] = pd.to_datetime(
            actual_data["Time"],
            format="%Y-%m-%d %I:%M:%S %p",
            utc=True,
        ).dt.tz_convert(self.default_timezone)

        # Convert Value to numeric
        actual_data["Value"] = pd.to_numeric(actual_data["Value"])

        # Get scheduled data - new API returns array in "instance" key
        scheduled_response = self._get_json(scheduled_url, verbose=verbose)
        scheduled_data = pd.DataFrame(scheduled_response["instance"])

        scheduled_data["timestamp"] = pd.to_datetime(
            scheduled_data["timestamp"],
        ).dt.tz_localize(self.default_timezone)

        # Merge actual and scheduled data
        data = scheduled_data.merge(
            actual_data,
            left_on="timestamp",
            right_on="Time",
            how="outer",
        ).rename(
            columns={
                "timestamp": "Interval End",
                "Value": "Net Actual Interchange",
                "MISO": "Net Scheduled Interchange",
            },
        )

        data["Interval End"] = data["Interval End"].fillna(data["Time"])
        data = data.drop(columns=["Time"])

        data["Interval Start"] = data["Interval End"] - pd.Timedelta(minutes=5)

        # The actual data does not go as far back as the scheduled data so it has NAs.
        # The scheduled data lags the actual by 1 or 2 intervals so it has NAs as well.
        # We must use Pandas nullable integer type to avoid issues with NAs.
        # https://pandas.pydata.org/docs/user_guide/integer_na.html
        for col in data:
            if col not in ["Interval Start", "Interval End"]:
                data[col] = data[col].astype("Int64")

        return (
            data[
                [
                    "Interval Start",
                    "Interval End",
                    "Net Scheduled Interchange",
                    "Net Actual Interchange",
                    "AECI",
                    "LGEE",
                    "MHEB",
                    "ONT",
                    "PJM",
                    "SOCO",
                    "SPA",
                    "SWPP",
                    "TVA",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None, default_error="raise")
    def get_area_control_error(
        self,
        date: str | pd.Timestamp = "latest",
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the MISO Area Control Error (ACE).

        Real-time system-level area control error in MW, published as instantaneous
        observations roughly every 30 seconds. The source endpoint only serves a
        rolling window of recent observations, so only "latest" is supported.

        Args:
            date: Only "latest" is supported.
            end: Not supported.
            verbose: If True, prints additional information during data retrieval.

        Returns:
            DataFrame with columns "Time" and "Area Control Error".
        """
        if date != "latest":
            raise NotSupported(
                "Only latest MISO area control error data is available. Use 'latest' "
                "as date.",
            )

        url = "https://public-api.misoenergy.org/api/Ace"

        response = self._get_json(url, verbose=verbose)

        return self._parse_area_control_error(response)

    def _parse_area_control_error(self, raw_json: dict[str, Any]) -> pd.DataFrame:
        df = pd.DataFrame(raw_json["ACE"])

        df["Time"] = pd.to_datetime(
            df["instantEST"],
            format="%Y-%m-%d %I:%M:%S %p",
        ).dt.tz_localize(self.default_timezone)

        df["Area Control Error"] = pd.to_numeric(df["value"])

        return (
            df[["Time", "Area Control Error"]]
            .sort_values("Time")
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_multiday_operating_margin(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the multiday operating margin forecast.

        This data comes from the Multiday Operating Margin Forecast (MOMF) report
        published daily by MISO. The operating margin represents the difference
        between available resources and system obligations.

        Args:
            date: The date to retrieve data for.
            end: Optional end date for a date range.
            verbose: If True, prints additional information during data retrieval.

        Returns:
            DataFrame with system-wide operating margin forecast data including
            committed/uncommitted resources, renewable forecasts, load projections,
            and operating margin calculations.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_mom.xlsx"

        logger.info(f"Downloading multiday operating margin data from {url}")

        response = requests.get(url)
        with no_data_found_if_missing(url):
            response.raise_for_status()

        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                category=UserWarning,
                module=re.escape("openpyxl.styles.stylesheet"),
            )
            sheet_data = pd.read_excel(
                io.BytesIO(response.content),
                sheet_name="MISO",
                skiprows=3,
            )

        return self._get_multiday_operating_margin_data(
            date,
            region="MISO",
            sheet_data=sheet_data,
            verbose=verbose,
        )

    @support_date_range(frequency="DAY_START")
    def get_multiday_operating_margin_regional(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get the multiday operating margin forecast for all regions.

        This data comes from the Multiday Operating Margin Forecast (MOMF) report
        published daily by MISO. The operating margin represents the difference
        between available resources and system obligations for each region.

        Args:
            date: The date to retrieve data for.
            end: Optional end date for a date range.
            verbose: If True, prints additional information during data retrieval.

        Returns:
            DataFrame with regional operating margin forecast data for all regions
            (NORTH, CENTRAL, NORTH+CENTRAL, SOUTH) including committed/uncommitted
            resources, renewable forecasts, load projections, and regional metrics.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        url = f"https://docs.misoenergy.org/marketreports/{date.strftime('%Y%m%d')}_mom.xlsx"

        logger.info(f"Downloading multiday operating margin data from {url}")

        # Download and parse file once, reading all sheets
        response = requests.get(url)
        with no_data_found_if_missing(url):
            response.raise_for_status()

        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                category=UserWarning,
                module=re.escape("openpyxl.styles.stylesheet"),
            )
            all_sheets = pd.read_excel(
                io.BytesIO(response.content),
                sheet_name=None,
                skiprows=3,
            )

        regions = ["NORTH", "CENTRAL", "NORTH+CENTRAL", "SOUTH"]
        dfs = []

        for region in regions:
            df = self._get_multiday_operating_margin_data(
                date,
                region=region,
                sheet_data=all_sheets[region],
                verbose=verbose,
            )
            if len(df) > 0:
                dfs.append(df)

        if not dfs:
            raise NoDataFoundException(
                f"No data found for any region on {date}",
            )

        return pd.concat(dfs, ignore_index=True)

    def _get_multiday_operating_margin_data(
        self,
        date: str | pd.Timestamp,
        region: str = "MISO",
        sheet_data: pd.DataFrame = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Internal helper to process multiday operating margin sheet data.

        Args:
            date: The date to retrieve data for.
            region: Region name for labeling.
            sheet_data: DataFrame containing the sheet data (already loaded).
            verbose: Whether to log verbose output.

        Returns:
            DataFrame with operating margin forecast data.
        """
        data = sheet_data

        # Map sheet names to display names
        region_display_names = {
            "MISO": "MISO",
            "NORTH": "North",
            "CENTRAL": "Central",
            "NORTH+CENTRAL": "North and Central",
            "SOUTH": "South",
        }
        region_display = region_display_names.get(region, region)

        # Find the date row - it's the first row with date strings in columns.
        # The date row position varies by sheet (MISO has an extra blank row),
        # but it's always within the first 3 rows after skiprows=3.
        date_row_idx = None
        max_rows_to_search = 3
        for idx in range(min(max_rows_to_search, len(data))):
            row = data.iloc[idx]
            # Check if any column value looks like a date (contains "/" and "HE")
            has_dates = any(
                pd.notna(val) and isinstance(val, str) and "/" in val and "HE" in val
                for val in row
            )
            if has_dates:
                date_row_idx = idx
                break

        if date_row_idx is None:
            raise NoDataFoundException(
                f"Could not find date row in multiday operating margin data for {region}",
            )

        # Extract date columns
        date_row = data.iloc[date_row_idx]
        date_columns = []
        for col in data.columns:
            val = date_row[col]
            if pd.notna(val) and isinstance(val, str) and "/" in val and "HE" in val:
                date_columns.append((col, val))

        # Define the metrics to extract from the Excel file
        metric_mapping = {
            "RESOURCE COMMITTED": "Resource Committed",
            "RESOURCE UNCOMMITTED": "Resource Uncommitted",
            "Uncommitted >16 hr": "Uncommitted Greater than 16 Hours",
            "Uncommitted 12-16 hr": "Uncommitted 12 to 16 Hours",
            "Uncommitted 8-12 hr": "Uncommitted 8 to 12 Hours",
            "Uncommitted 4-8 hr": "Uncommitted 4 to 8 Hours",
            "Uncommitted < 4 hr": "Uncommitted Less than 4 Hours",
            "Renewable Forecast": "Renewable Forecast",
            "Wind Forecast": "Wind Forecast",
            "Solar Forecast": "Solar Forecast",
            "MISO resources available": "MISO Resources Available",
            "NSI (+ export, - import)": "NSI",
            "Total Resources Available": "Total Resources Available",
            "Projected Load": "Projected Load",
            "Operating Reserve Requirement": "Operating Reserve Requirement",
            "Obligation": "Obligation",
            "Resource Operating Margin *": "Resource Operating Margin",
            "N+C Resources above load": "Region Resources Above Load",
            "Max Possible RDT (S to N) *": "Max Possible RDT",
            "South Resources above load": "Region Resources Above Load",
            "Max possible RDT (N to S) *": "Max Possible RDT",
        }

        # Extract the rows we need
        result_data = []
        for col, date_str in date_columns:
            # Parse the date string (format: "M/D/YY HE HH")
            parts = date_str.replace("**", "").strip().split()
            date_part = parts[0]  # M/D/YY
            hour_part = int(parts[2]) if len(parts) >= 3 else 1  # HE HH

            # Parse the date and create peak hour timestamp
            peak_hour = pd.to_datetime(date_part, format="%m/%d/%y") + pd.Timedelta(
                hours=hour_part,
            )
            peak_hour = peak_hour.tz_localize(self.default_timezone)

            # Extract metrics for this date column
            row_data = {
                "Publish Date": date.date(),
                "Peak Hour": peak_hour,
                "Region": region_display,
            }

            # Find each metric in the data
            for orig_name, new_name in metric_mapping.items():
                # Find the row with this metric name
                metric_row = data[data.iloc[:, 0].astype(str).str.strip() == orig_name]
                if not metric_row.empty:
                    value = metric_row[col].iloc[0]
                    if pd.notna(value):
                        # Handle values with commas (e.g., "2,500")
                        if isinstance(value, str):
                            value = value.replace(",", "")
                        row_data[new_name] = float(value)
                    else:
                        row_data[new_name] = None

            # Handle "Additional Emergency Headroom" which appears 3 times:
            # 1. After RESOURCE COMMITTED -> "Committed Additional Emergency Headroom"
            # 2. After RESOURCE UNCOMMITTED -> "Uncommitted Additional Emergency Headroom"
            # 3. After EMERGENCY RESOURCES -> "Emergency Resources Additional Headroom"
            emergency_headroom_rows = data[
                data.iloc[:, 0].astype(str).str.strip()
                == "Additional Emergency Headroom"
            ]
            if len(emergency_headroom_rows) >= 1:
                val = emergency_headroom_rows.iloc[0][col]
                row_data["Committed Additional Emergency Headroom"] = (
                    float(val) if pd.notna(val) else None
                )
            if len(emergency_headroom_rows) >= 2:
                val = emergency_headroom_rows.iloc[1][col]
                row_data["Uncommitted Additional Emergency Headroom"] = (
                    float(val) if pd.notna(val) else None
                )
            if len(emergency_headroom_rows) >= 3:
                val = emergency_headroom_rows.iloc[2][col]
                row_data["Emergency Resources Additional Headroom"] = (
                    float(val) if pd.notna(val) else None
                )

            result_data.append(row_data)

        result_df = pd.DataFrame(result_data)

        # Filter by date range if specified
        if len(result_df) > 0:
            result_df = result_df[result_df["Peak Hour"] >= date]

            # Convert all numeric columns to float (handles None -> NaN conversion)
            numeric_cols = [
                col
                for col in result_df.columns
                if col not in ["Publish Date", "Peak Hour", "Region"]
            ]
            for col in numeric_cols:
                if col in result_df.columns:
                    result_df[col] = pd.to_numeric(result_df[col], errors="coerce")

            # Add calculated columns for regional (if not already present)
            if region != "MISO":
                # NSI and Total Resources Available only exist in some regional sheets
                if "NSI" not in result_df.columns:
                    result_df["NSI"] = pd.Series(
                        dtype="float64",
                        index=result_df.index,
                    )
                if "Total Resources Available" not in result_df.columns:
                    result_df["Total Resources Available"] = pd.Series(
                        dtype="float64",
                        index=result_df.index,
                    )

                # Region Resources Above Load = MISO Resources Available - Projected Load
                # (only calculate if not already in the data, e.g., NORTH+CENTRAL has this)
                if (
                    "Region Resources Above Load" not in result_df.columns
                    and "MISO Resources Available" in result_df.columns
                    and "Projected Load" in result_df.columns
                ):
                    result_df["Region Resources Above Load"] = (
                        result_df["MISO Resources Available"]
                        - result_df["Projected Load"]
                    )

                # Max Possible RDT - only add if not already present
                if "Max Possible RDT" not in result_df.columns:
                    result_df["Max Possible RDT"] = pd.Series(
                        dtype="float64",
                        index=result_df.index,
                    )

            # Reorder columns
            if region == "MISO":
                desired_order = [
                    "Publish Date",
                    "Peak Hour",
                    "Region",
                    "Resource Committed",
                    "Committed Additional Emergency Headroom",
                    "Resource Uncommitted",
                    "Uncommitted Greater than 16 Hours",
                    "Uncommitted 12 to 16 Hours",
                    "Uncommitted 8 to 12 Hours",
                    "Uncommitted 4 to 8 Hours",
                    "Uncommitted Less than 4 Hours",
                    "Uncommitted Additional Emergency Headroom",
                    "Emergency Resources Additional Headroom",
                    "Renewable Forecast",
                    "Wind Forecast",
                    "Solar Forecast",
                    "MISO Resources Available",
                    "NSI",
                    "Total Resources Available",
                    "Projected Load",
                    "Operating Reserve Requirement",
                    "Obligation",
                    "Resource Operating Margin",
                ]
            else:
                desired_order = [
                    "Publish Date",
                    "Peak Hour",
                    "Region",
                    "Resource Committed",
                    "Committed Additional Emergency Headroom",
                    "Resource Uncommitted",
                    "Uncommitted Greater than 16 Hours",
                    "Uncommitted 12 to 16 Hours",
                    "Uncommitted 8 to 12 Hours",
                    "Uncommitted 4 to 8 Hours",
                    "Uncommitted Less than 4 Hours",
                    "Uncommitted Additional Emergency Headroom",
                    "Emergency Resources Additional Headroom",
                    "Renewable Forecast",
                    "Wind Forecast",
                    "Solar Forecast",
                    "MISO Resources Available",
                    "NSI",
                    "Total Resources Available",
                    "Projected Load",
                    "Region Resources Above Load",
                    "Max Possible RDT",
                ]

            # Only include columns that exist
            result_df = result_df[
                [col for col in desired_order if col in result_df.columns]
            ]

        return result_df.sort_values(["Peak Hour"]).reset_index(drop=True)
