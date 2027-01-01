import warnings
from email.utils import parsedate_to_datetime
from enum import StrEnum
from io import BytesIO
from typing import BinaryIO, Literal, NamedTuple
from zipfile import ZipFile

import numpy as np
import pandas as pd
import requests

import gridstatus
from gridstatus import utils
from gridstatus.base import (
    LATEST_NOT_SUPPORTED,
    InterconnectionQueueStatus,
    ISOBase,
    Markets,
    NoDataFoundException,
    NotSupported,
)
from gridstatus.decorators import support_date_range
from gridstatus.gs_logging import logger
from gridstatus.lmp_config import lmp_config


# NYISO offers LMP data at two locational granularities
# load zone and point of generator interconnection
class NYISOLocationType(StrEnum):
    ZONE = "zone"
    GENERATOR = "generator"


REFERENCE_BUS_LOCATION = "NYISO_LBMP_REFERENCE"

OASIS_POSTINGS_URL = "https://oasis-postings.prod.nysdi.com"

LOAD_DATASET = "pal"
ZONAL_LOAD_HOURLY_DATASET = "palIntegrated"
GENERATION_OUTAGES_FORECAST_URL = (
    f"{OASIS_POSTINGS_URL}/GENERATION_MAINTENANCE_REPORT/CSV/gen_maint_report.csv"
)
TRANSMISSION_OUTAGE_SCHEDULES_URL = (
    "https://mis.nyiso.com/public/csv/os/outage-schedule.csv"
)
FUEL_MIX_DATASET = "rtfuelmix"
LOAD_FORECAST_DATASET = "isolf"
DAM_LMP_DATASET = "damlbmp"
REAL_TIME_LMP_DATASET = "realtime"
REAL_TIME_HOURLY_LMP_DATASET = "rtlbmp"
REAL_TIME_EVENTS_DATASET = "RealTimeEvents"
BTM_SOLAR_ACTUAL_DATASET = "btmactualforecast"
BTM_SOLAR_FORECAST_DATASET = "btmdaforecast"
BTM_INSTALLED_CAPACITY_DATASET = "btminstalledcapacitytracking"
INTERFACE_LIMITS_AND_FLOWS_DATASET = "ExternalLimitsFlows"
LAKE_ERIE_CIRCULATION_REAL_TIME_DATASET = "eriecirculationrt"
LAKE_ERIE_CIRCULATION_DAY_AHEAD_DATASET = "eriecirculationda"
AS_PRICES_DAY_AHEAD_HOURLY_DATASET = "damasp"
AS_PRICES_REAL_TIME_5_MIN_DATASET = "rtasp"
LIMITING_CONSTRAINTS_REAL_TIME_DATASET = "LimitingConstraints"
LIMITING_CONSTRAINTS_DAY_AHEAD_DATASET = "DAMLimitingConstraints"
AREA_CONTROL_ERROR_DATASET = "ace_data"
# oasis-postings only has Area Control Error zips from this month onward
AREA_CONTROL_ERROR_OASIS_FIRST_MONTH = pd.Timestamp("2026-09-01")


class OasisPosting(NamedTuple):
    folder: str
    # First daily file read from oasis-postings: its first file, or the day after
    # the last day only mis.nyiso.com has. Earlier files come from mis.nyiso.com.
    first_date: str


# Keyed by the mis.nyiso.com filename because the zone and generator LMP files share
# a dataset name but live in different oasis-postings folders. The load forecast
# switches only where mis.nyiso.com stopped, because oasis-postings timestamps the
# same file differently and earlier publish times would change.
OASIS_POSTINGS = {
    "SCLineOutages": OasisPosting("RT_SCHEDULED_OUTAGES", "2005-02-01"),
    "RTLineOutages": OasisPosting("RT_ACTUAL_OUTAGE", "2008-11-01"),
    LOAD_DATASET: OasisPosting("RT_ACTUAL_LOAD", "2001-05-26"),
    ZONAL_LOAD_HOURLY_DATASET: OasisPosting("INT_RT_ACT_LOAD", "2001-06-21"),
    LOAD_FORECAST_DATASET: OasisPosting("ISO_LF", "2026-10-12"),
    "damlbmp_zone": OasisPosting("DAM_LBMP_ZONE", "1999-11-18"),
    "damlbmp_gen": OasisPosting("DAM_LBMP_GEN", "1999-11-18"),
    "realtime_zone": OasisPosting("RT_LBMP_ZONE", "2025-12-06"),
    "realtime_gen": OasisPosting("RT_LBMP_GEN", "2007-01-01"),
    "rtlbmp_zone": OasisPosting("RT_TW_LBMP_ZONE", "1999-11-18"),
    "rtlbmp_gen": OasisPosting("RT_TW_LBMP_GEN", "1999-11-18"),
    REAL_TIME_EVENTS_DATASET: OasisPosting("REAL_TIME_EVENT", "2001-06-12"),
    "BTMEstimatedActual": OasisPosting("BTM_ACTUAL_FORECAST", "2025-12-22"),
    BTM_SOLAR_FORECAST_DATASET: OasisPosting("BTM_DA_FORECAST", "2025-12-24"),
    BTM_INSTALLED_CAPACITY_DATASET: OasisPosting(
        "BTM_INSTALLED_CAPACITY_TRACKING",
        "2025-12-22",
    ),
    INTERFACE_LIMITS_AND_FLOWS_DATASET: OasisPosting(
        "INTERFACE_LIMITS_FLOWS",
        "2002-01-01",
    ),
    "ErieCirculationRT": OasisPosting("ERIE_CIRCULATION_RT", "2009-04-16"),
    "ErieCirculationDA": OasisPosting("ERIE_CIRCULATION_DA", "2009-05-02"),
    AS_PRICES_DAY_AHEAD_HOURLY_DATASET: OasisPosting("DAM_ASP", "2026-03-29"),
    AS_PRICES_REAL_TIME_5_MIN_DATASET: OasisPosting("RT_ASP", "2005-01-05"),
    LIMITING_CONSTRAINTS_REAL_TIME_DATASET: OasisPosting(
        "LIMITING_CONSTRAINTS",
        "2002-01-01",
    ),
    LIMITING_CONSTRAINTS_DAY_AHEAD_DATASET: OasisPosting(
        "DAM_LIMITING_CONSTRAINTS",
        "2001-08-01",
    ),
    FUEL_MIX_DATASET: OasisPosting("RT_FUEL_MIX", "2015-12-09"),
}

# oasis-postings renamed these fuel categories on 2026-11-20. They keep their
# earlier names.
FUEL_MIX_CATEGORY_RENAMES = {
    "Oil": "Other Fossil Fuels",
    "Other": "Other Renewables",
}
# oasis-postings reports zero solar in the files before this day, when NYISO
# started publishing it. Each day's file runs from 00:05 to the next midnight.
FUEL_MIX_SOLAR_FIRST_DATE = "2026-11-23"


def _get_oasis_postings_file(url: str) -> requests.Response:
    # NB: pd.read_csv(url) goes through urllib, whose default certificate store
    # often lacks the GlobalSign Root R46 that oasis-postings chains to
    response = requests.get(url)
    response.raise_for_status()
    return response


def _read_oasis_postings_csv(url: str) -> pd.DataFrame:
    return pd.read_csv(BytesIO(_get_oasis_postings_file(url).content))


def _get_archive_zip(url: str, verbose: bool = False) -> ZipFile:
    if verbose:
        logger.info(f"Requesting {url}")
    response = requests.get(url)
    if response.status_code == 404:
        raise NoDataFoundException(f"No archive at {url}")
    response.raise_for_status()
    return ZipFile(BytesIO(response.content))


def _read_latest_oasis_postings_csv(folder: str) -> tuple[pd.DataFrame, pd.Timestamp]:
    """A folder's latest-interval file and when it was last modified."""
    response = _get_oasis_postings_file(
        f"{OASIS_POSTINGS_URL}/{folder}/CSV/current.csv",
    )
    last_modified = pd.Timestamp(
        parsedate_to_datetime(response.headers["Last-Modified"]),
    )
    return pd.read_csv(BytesIO(response.content)), last_modified


"""
Pricing data:
https://www.nyiso.com/en/energy-market-operational-data
"""


def _read_queue_sheet(
    excel_file: pd.ExcelFile,
    sheet_name: str,
    header_marker: str = "Queue Pos.",
    max_header_row: int = 10,
) -> pd.DataFrame:
    """Read an interconnection queue sheet whose header row may sit below title
    rows. The header is the first row with a cell equal to ``header_marker``."""
    preview = pd.read_excel(
        excel_file,
        sheet_name=sheet_name,
        header=None,
        nrows=max_header_row,
    )
    is_marker = preview.map(
        lambda v: isinstance(v, str) and v.strip() == header_marker,
    ).any(axis=1)
    if not is_marker.any():
        raise ValueError(
            f"Could not find a '{header_marker}' header row in the first "
            f"{max_header_row} rows of sheet '{sheet_name}'",
        )
    header_row = int(is_marker.idxmax())
    return pd.read_excel(excel_file, sheet_name=sheet_name, header=header_row)


class DatasetInterval(NamedTuple):
    time_type: Literal["start", "end", "instantaneous"]
    interval_duration_minutes: int | None


# Current headers of the active interconnection queue sheets, keyed to the names the
# other sheets use
ACTIVE_QUEUE_COLUMN_RENAMES = {
    "Developer/Interconnection Customer": "Developer Name",
    "Interconnection Customer Name": "Developer Name",
    # Active projects can have multiple values for "Points of Interconnection"
    "Points of Interconnection": "Interconnection Point",
    "NYISO Zone": "Z",
    "Project Status #": "S",
    "IA Tender Date": "SGIA Tender Date",
    "Proposed In-Service/Initial Backfeed Date": "Proposed In-Service Date",
    "Proposed Sync Date": "Proposed Initial-Sync Date",
}

# Reserve price files before June 23, 2016 have a column per region and product
# instead of a row per zone. The header units vary, so match on the product name.
AS_PRICES_REGIONS = ["SENY", "East", "West"]
AS_PRICES_REGIONAL_PRODUCTS = {
    "10 Min Spinning Reserve": "10 Min Spin Reserves",
    "10 Min Non-Synchronous Reserve": "10 Min Non-Spin Reserves",
    "30 Min Operating Reserve": "30 Min Reserves",
    "Regulation": "Regulation Capacity",
}


DATASET_INTERVAL_MAP: dict[str, DatasetInterval] = {
    LOAD_DATASET: DatasetInterval("instantaneous", None),
    ZONAL_LOAD_HOURLY_DATASET: DatasetInterval("start", 60),
    FUEL_MIX_DATASET: DatasetInterval("instantaneous", None),
    LOAD_FORECAST_DATASET: DatasetInterval("start", 60),
    DAM_LMP_DATASET: DatasetInterval("start", 60),
    REAL_TIME_LMP_DATASET: DatasetInterval("end", 5),
    REAL_TIME_HOURLY_LMP_DATASET: DatasetInterval("start", 60),
    REAL_TIME_EVENTS_DATASET: DatasetInterval("instantaneous", None),
    BTM_SOLAR_ACTUAL_DATASET: DatasetInterval("start", 60),
    BTM_SOLAR_FORECAST_DATASET: DatasetInterval("start", 60),
    BTM_INSTALLED_CAPACITY_DATASET: DatasetInterval("start", 1440),
    INTERFACE_LIMITS_AND_FLOWS_DATASET: DatasetInterval("start", 5),
    LAKE_ERIE_CIRCULATION_REAL_TIME_DATASET: DatasetInterval("instantaneous", None),
    LAKE_ERIE_CIRCULATION_DAY_AHEAD_DATASET: DatasetInterval("instantaneous", None),
    AS_PRICES_DAY_AHEAD_HOURLY_DATASET: DatasetInterval("start", 60),
    AS_PRICES_REAL_TIME_5_MIN_DATASET: DatasetInterval("start", 5),
    # Stamped at interval end like the real-time LBMP file, even though each daily
    # file holds the stamps 00:00 through 23:55 rather than 00:05 through 24:00
    LIMITING_CONSTRAINTS_REAL_TIME_DATASET: DatasetInterval("end", 5),
    LIMITING_CONSTRAINTS_DAY_AHEAD_DATASET: DatasetInterval("start", 60),
}


class NYISO(ISOBase):
    """New York Independent System Operator (NYISO)"""

    name = "New York ISO"
    iso_id = "nyiso"
    default_timezone = "US/Eastern"
    markets = [
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
        Markets.DAY_AHEAD_HOURLY,
    ]
    status_homepage = "https://www.nyiso.com/system-conditions"
    interconnection_homepage = "https://www.nyiso.com/interconnections"

    def _handle_time(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        groupby: str | None = None,
        last_modified: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        """Localize the file's timestamps and add interval columns.

        Pass last_modified for a latest-interval (current.csv) file.
        """
        time_type, interval_duration_minutes = DATASET_INTERVAL_MAP[dataset_name]

        if "Time Stamp" in df.columns:
            time_stamp_col = "Time Stamp"
        elif "Timestamp" in df.columns:
            time_stamp_col = "Timestamp"

        def time_to_datetime(s: pd.Series, dst: str = "infer") -> pd.Series:
            times = pd.to_datetime(s)
            if isinstance(dst, str) and dst == "infer":
                dst = self._infer_daylight_time(times, last_modified)
            return times.dt.tz_localize(
                self.default_timezone,
                ambiguous=dst,
            )

        if "Time Zone" in df.columns:
            dst = df["Time Zone"] == "EDT"
            df[time_stamp_col] = time_to_datetime(
                df[time_stamp_col],
                dst,
            )

        elif "Name" in df.columns or groupby:
            groupby = groupby or "Name"
            times = pd.to_datetime(df[time_stamp_col])
            localized = times.dt.tz_localize(self.default_timezone, ambiguous="NaT")
            if localized.isna().equals(times.isna()):
                df[time_stamp_col] = localized
            else:
                # once we group by name, the time series for each group is no longer
                # ambiguous
                df[time_stamp_col] = df.groupby(groupby, group_keys=False)[
                    time_stamp_col
                ].apply(
                    time_to_datetime,
                    "infer",
                )
        else:
            df[time_stamp_col] = time_to_datetime(
                df[time_stamp_col],
                "infer",
            )

        df = df.rename(columns={time_stamp_col: "Time"})

        if time_type != "instantaneous":
            interval_duration = pd.Timedelta(minutes=interval_duration_minutes)
            if time_type == "start":
                df["Interval Start"] = df["Time"]
                df["Interval End"] = df["Interval Start"] + interval_duration
            elif time_type == "end":
                df["Interval Start"] = df["Time"] - interval_duration
                df["Interval End"] = df["Time"]
                df["Time"] = df["Interval Start"]

            utils.move_cols_to_front(
                df,
                ["Time", "Interval Start", "Interval End"],
            )

        return df

    def _infer_daylight_time(
        self,
        times: pd.Series,
        last_modified: pd.Timestamp | None,
    ) -> Literal["infer"] | np.ndarray:
        """Whether each time on the DST end day is in the daylight-time 1 AM hour.

        pandas infers this from the repeated 1 AM times, which a file posted during
        the repeated hour doesn't have yet. A daily file then holds only the
        daylight-time hour, which comes first. A latest-interval file holds the
        interval last posted, which is whichever 1 AM hour is closest to when the file
        was last modified, so a file keeps its hour if publication stalls.
        """
        is_ambiguous = (
            times.notna()
            & times.dt.tz_localize(self.default_timezone, ambiguous="NaT").isna()
        )
        ambiguous_times = times[is_ambiguous]
        if (
            ambiguous_times.empty
            or ambiguous_times.duplicated().any()
            or not ambiguous_times.is_monotonic_increasing
        ):
            return "infer"

        if last_modified is None:
            return np.ones(len(times), dtype=bool)

        daylight = times.dt.tz_localize(
            self.default_timezone,
            ambiguous=np.ones(len(times), dtype=bool),
        )
        standard = times.dt.tz_localize(
            self.default_timezone,
            ambiguous=np.zeros(len(times), dtype=bool),
        )
        return (
            (daylight - last_modified).abs() <= (standard - last_modified).abs()
        ).to_numpy()

    @support_date_range(frequency="MONTH_START")
    def get_status(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        status_df = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=REAL_TIME_EVENTS_DATASET,
            verbose=verbose,
        )

        status_df = status_df.rename(
            columns={"Message": "Status"},
        )

        def _parse_status(row: pd.Series) -> pd.Series:
            STATE_CHANGE = "**State Change. System now operating in "

            row["Notes"] = None
            if row["Status"] == "Start of day system state is NORMAL":
                row["Notes"] = [row["Status"]]
                row["Status"] = "Normal"
            elif STATE_CHANGE in row["Status"]:
                row["Notes"] = [row["Status"]]

                row["Status"] = row["Status"][
                    row["Status"].index(STATE_CHANGE) + len(STATE_CHANGE) : -len(
                        " state.**",
                    )
                ].capitalize()

            return row

        status_df = status_df.apply(_parse_status, axis=1)
        status_df = status_df[["Time", "Status", "Notes"]]
        return status_df

    @support_date_range(frequency="MONTH_START")
    def get_fuel_mix(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        # note: this is simlar datastructure to pjm
        mix_df = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=FUEL_MIX_DATASET,
            verbose=verbose,
        )

        mix_df["Fuel Category"] = mix_df["Fuel Category"].replace(
            FUEL_MIX_CATEGORY_RENAMES,
        )

        mix_df = mix_df.pivot_table(
            index=["Time"],
            columns="Fuel Category",
            values="Gen MW",
            aggfunc="first",
        ).reset_index()

        mix_df.columns.name = None

        if "Solar" in mix_df.columns:
            solar_first_date = pd.Timestamp(
                FUEL_MIX_SOLAR_FIRST_DATE,
                tz=self.default_timezone,
            )
            mix_df.loc[mix_df["Time"] <= solar_first_date, "Solar"] = np.nan

        return mix_df

    @support_date_range(frequency="MONTH_START")
    def get_load(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns load at a previous date in 5 minute intervals for
          each zone and total load

        Parameters:
            date (str): Date to get load for. Can be "today", or
              a date in the format YYYY-MM-DD
            end (str): End date for date range. Optional.
            verbose (bool): Whether to print verbose output. Optional.

        Returns:
            pandas.DataFrame: Load data for NYISO and each zone

        """
        data = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=LOAD_DATASET,
            verbose=verbose,
        )

        # pivot table
        df = data.pivot_table(
            index=["Time"],
            columns="Name",
            values="Load",
            aggfunc="first",
        )

        df.insert(0, "Load", df.sum(axis=1))

        df.reset_index(inplace=True)
        # drop NA loads
        # data = data.dropna(subset=["Load"])

        return df

    @support_date_range(frequency="MONTH_START")
    def get_btm_solar(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns estimated BTM solar generation at a previous date in hourly
            intervals for system and each zone.

            Available ~8 hours after the end of the operating day.

        Parameters:
            date (str, pd.Timestamp, datetime.datetime): Date to get load for.
              Can be "today", or a date
            end (str, pd.Timestamp, datetime.datetime): End date for date range.
                Optional.
            verbose (bool): Whether to print verbose output. Optional.

        Returns:
            pandas.DataFrame: BTM solar data for NYISO system and each zone

        """
        data = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=BTM_SOLAR_ACTUAL_DATASET,
            filename="BTMEstimatedActual",
            verbose=verbose,
        )

        df = data.pivot_table(
            index=["Time", "Interval Start", "Interval End"],
            columns="Zone Name",
            values="MW Value",
            aggfunc="first",
        )

        # move system to first column
        df.insert(0, "SYSTEM", df.pop("SYSTEM"))

        df = df.reset_index()

        df.columns.name = None

        return df

    @support_date_range(frequency="MONTH_START")
    def get_btm_solar_forecast(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        data = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=BTM_SOLAR_FORECAST_DATASET,
            verbose=verbose,
        )

        df = data.pivot_table(
            index=["Time", "Interval Start", "Interval End"],
            columns="Zone Name",
            values="MW Value",
            aggfunc="first",
        )

        # move system to first column
        df.insert(0, "SYSTEM", df.pop("SYSTEM"))

        df = df.reset_index()

        # Report is published day before the forecast at 7:55 AM in NYISO time
        df.insert(
            3,
            "Publish Time",
            df["Interval Start"].dt.floor("D")
            - pd.Timedelta(days=1, hours=-7, minutes=-55),
        )

        df.columns.name = None

        return df

    @support_date_range(frequency="DAY_START")
    def get_btm_installed_capacity(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns NYISO's daily estimate of installed behind-the-meter solar capacity
        by zone.

        Source: https://oasis.prod.nysdi.com/BTM_INSTALLED_CAPACITY_TRACKING
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        data = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=BTM_INSTALLED_CAPACITY_DATASET,
            filename="btminstalledcapacitytracking",
            verbose=verbose,
        )
        data["Interval End"] = data["Interval Start"] + pd.DateOffset(days=1)

        return data[
            [
                "Interval Start",
                "Interval End",
                "Zone Name",
                "MW Value",
            ]
        ].rename(
            columns={
                "Zone Name": "Zone",
                "MW Value": "MW",
            },
        )

    @support_date_range(frequency="MONTH_START")
    def get_load_forecast(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get load forecast for a date in 1 hour intervals"""
        # todo optimize this to accept a date range
        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LOAD_FORECAST_DATASET,
            verbose=verbose,
        )

        data = data[
            ["Time", "Interval Start", "Interval End", "File Date", "NYISO"]
        ].rename(
            columns={
                "File Date": "Forecast Time",
                "NYISO": "Load Forecast",
                "Time": "Time",
            },
        )

        return data

    @support_date_range(frequency="MONTH_START")
    def get_zonal_load_forecast(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get zonal load forecast for a date in 1 hour intervals"""
        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LOAD_FORECAST_DATASET,
            verbose=verbose,
        )

        data = data[
            [
                "Interval Start",
                "Interval End",
                "File Date",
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
        ].rename(
            columns={
                "File Date": "Publish Time",
            },
        )

        return data

    def get_generation_outages_forecast(
        self,
        date: str | pd.Timestamp | Literal["latest"] = "latest",
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get forecasted generation outage capacity for the next 30 days."""
        if end is not None:
            raise ValueError(
                "Date ranges are not supported for generation outages forecast. "
                "Use date='latest'.",
            )

        if verbose:
            logger.info(f"Requesting {GENERATION_OUTAGES_FORECAST_URL}")

        response = requests.get(GENERATION_OUTAGES_FORECAST_URL)
        response.raise_for_status()

        publish_time = pd.to_datetime(
            response.headers["Last-Modified"],
            utc=True,
        ).tz_convert(self.default_timezone)

        df = pd.read_csv(BytesIO(response.content))
        df = df.rename(
            columns={
                "Date": "Interval Start",
                "Forecasted Generation Outage (MW)": "Generation Outage",
            },
        )
        df["Interval Start"] = pd.to_datetime(df["Interval Start"]).dt.tz_localize(
            self.default_timezone,
        )
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)
        df["Publish Time"] = publish_time

        df["Generation Outage"] = pd.to_numeric(
            df["Generation Outage"],
            errors="coerce",
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "Generation Outage",
                ]
            ]
            .sort_values(["Interval Start"])
            .reset_index(drop=True)
        )

    def get_transmission_outage_schedules(
        self: "NYISO",
        *,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Return NYISO's current transmission outage schedule (posting P-14B).

        NYISO replaces this CSV in place. Times are Eastern prevailing time.
        The file has no DST indicator. For a repeated hour, use its first
        occurrence. For a skipped hour, use the next valid local time.
        """
        response = self._get_outage_file(TRANSMISSION_OUTAGE_SCHEDULES_URL, verbose)
        df = pd.read_csv(BytesIO(response.content), dtype="string")
        df["PTID"] = df["PTID"].astype("Int64")
        df["Publish Time"] = pd.Timestamp(response.headers["Last-Modified"]).tz_convert(
            self.default_timezone,
        )

        for column, values, date_format in (
            ("Interval Start", df["Date Out"] + " " + df["Time Out"], "%m/%d/%Y %H:%M"),
            ("Interval End", df["Date In"] + " " + df["Time In"], "%m/%d/%Y %H:%M"),
            ("Status Date", df["Status Date"], "%m-%d-%Y %H:%M"),
        ):
            df[column] = pd.to_datetime(values, format=date_format).dt.tz_localize(
                self.default_timezone,
                ambiguous=True,
                nonexistent="shift_forward",
            )

        return df[
            [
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
        ]

    @support_date_range(frequency="DAY_START")
    def get_transmission_outages_real_time_scheduled(
        self: "NYISO",
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """P-54A scheduled outage rosters for the requested Eastern report days.

        PTID-based files begin February 1, 2005. Each publication may contain
        multiple schedules for the same equipment and start time.
        """
        return self._get_real_time_outage_report(date, scheduled=True, verbose=verbose)

    @support_date_range(frequency="DAY_START")
    def get_transmission_outages_real_time_actual(
        self: "NYISO",
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """P-54B actual outage rosters for the requested Eastern report days.

        Each publication lists the equipment observed out and its outage start.
        NYISO does not report a restoration time.
        """
        return self._get_real_time_outage_report(date, scheduled=False, verbose=verbose)

    def _get_real_time_outage_report(
        self: "NYISO",
        day: pd.Timestamp,
        *,
        scheduled: bool,
        verbose: bool,
    ) -> pd.DataFrame:
        if day == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        filename = "SCLineOutages" if scheduled else "RTLineOutages"
        posting = OASIS_POSTINGS[filename]
        if day.date() < pd.Timestamp(posting.first_date).date():
            raise NoDataFoundException(
                f"{filename} PTID reports begin {posting.first_date}",
            )
        url = (
            f"{OASIS_POSTINGS_URL}/{posting.folder}/CSV/{day:%Y/%m/%d}/"
            f"{filename}-{day:%Y%m%d}.csv"
        )
        response = self._get_outage_file(url, verbose)
        df = pd.read_csv(BytesIO(response.content), dtype="string")
        df.columns = df.columns.str.strip()
        stamps = pd.to_datetime(df["Timestamp"], format="%m/%d/%Y %H:%M:%S")
        # The daily file is in posting order. Localize each consecutive block
        # once, so all equipment in a posting shares the same fall-back fold.
        if stamps.isna().any():
            raise ValueError("NYISO outage roster contains a missing publication time")
        blocks = stamps.ne(stamps.shift())
        times = stamps[blocks]
        localized = times.dt.tz_localize(
            self.default_timezone,
            ambiguous=self._infer_daylight_time(times, last_modified=None),
        )
        df["Publish Time"] = localized.reindex(df.index).ffill()
        return self._format_outage_roster(df, scheduled)

    @support_date_range(frequency="DAY_START")
    def get_transmission_outages_day_ahead_scheduled(
        self: "NYISO",
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
        *,
        archive: bool = False,
    ) -> pd.DataFrame:
        """P-54C day-ahead schedules by operating day, including the TXT archive.

        Publish Time is the modification time of the individual MIS file. Older
        files retain that time in their ZIP entry with two-second precision.
        Set archive=True to use that same timestamp for recent reports and replays.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        day = date.normalize()
        recent = pd.Timestamp.now(tz=self.default_timezone).normalize() - pd.DateOffset(
            days=7,
        )
        root = "https://mis.nyiso.com/public"
        legacy = day < pd.Timestamp("2005-02-01", tz=self.default_timezone)
        if day >= recent and not archive:
            response = self._get_outage_file(
                f"{root}/csv/outSched/{day:%Y%m%d}outSched.csv",
                verbose,
            )
            content = response.content
            published = pd.Timestamp(response.headers["Last-Modified"]).tz_convert(
                self.default_timezone,
            )
        else:
            ext = "txt" if legacy else "csv"
            response = self._get_outage_file(
                f"{root}/{ext}/outSched/{day:%Y%m}01outSched_{ext}.zip",
                verbose,
            )
            with ZipFile(BytesIO(response.content)) as monthly_zip:
                filename = f"{day:%Y%m%d}outsched.{ext}"
                member = next(
                    (
                        i
                        for i in monthly_zip.infolist()
                        if i.filename.lower() == filename
                    ),
                    None,
                )
                if member is not None:
                    content = monthly_zip.read(member)
                    published = pd.Timestamp(
                        *member.date_time,
                        tz=self.default_timezone,
                    )
            if member is None:
                if legacy:
                    raise NoDataFoundException(
                        f"No day-ahead outage file for {day:%Y-%m-%d}",
                    )
                response = self._get_outage_file(
                    f"{OASIS_POSTINGS_URL}/DAM_SCHEDULED_OUTAGES/CSV/{day:%Y/%m/%d}/outSched-{day:%Y%m%d}.csv",
                    verbose,
                )
                published = pd.Timestamp(response.headers["Last-Modified"]).tz_convert(
                    self.default_timezone,
                )
                # Migrated historical files can carry the migration date instead of the posting time.
                if published >= day + pd.DateOffset(days=2):
                    raise NoDataFoundException(
                        f"No original publication time for {day:%Y-%m-%d}",
                    )
                content = response.content

        if legacy:
            # Header gives the run/operating dates. A line containing just 0
            # delimits the equipment records. Equipment names may contain spaces.
            rows = [
                line.split("  ")
                for line in content.decode().splitlines()[1:]
                if line.strip() and line.strip() != "0"
            ]
            df = pd.DataFrame(
                [[part.strip() for part in row if part.strip()] for row in rows],
                columns=[
                    "PTID",
                    "Equipment Name",
                    "Scheduled Out Date/Time",
                    "Scheduled In Date/Time",
                    "Type",
                ],
            )
        else:
            df = pd.read_csv(BytesIO(content), dtype="string")
            df.columns = df.columns.str.strip()
        df["Publish Time"] = published
        df["Market Date"] = day.date()
        return self._format_outage_roster(df, scheduled=True, legacy=legacy)

    @staticmethod
    def _get_outage_file(url: str, verbose: bool) -> requests.Response:
        if verbose:
            logger.info(f"Requesting {url}")
        response = requests.get(url, timeout=30)
        if response.status_code == 404:
            raise NoDataFoundException(f"No outage report at {url}")
        response.raise_for_status()
        return response

    def _format_outage_roster(
        self: "NYISO",
        df: pd.DataFrame,
        scheduled: bool,
        legacy: bool = False,
    ) -> pd.DataFrame:
        dates = {"Outage Date/Time": "Interval Start"}
        if scheduled:
            dates = {
                "Scheduled Out Date/Time": "Interval Start",
                "Scheduled In Date/Time": "Interval End",
            }
        df = df.rename(columns=dates)
        for col in dates.values():
            values = df[col].replace("MM/DD/CCYY HH:MM:SS", pd.NA)
            if legacy:
                parsed = pd.to_datetime(values, format="%Y-%b-%d %H:%M")
            else:
                parsed = pd.to_datetime(
                    values,
                    format="%m/%d/%Y %H:%M:%S",
                    errors="coerce",
                )
                # Some archived CSVs omit seconds, including the April 3, 2006 forecast.
                minutes = values.notna() & parsed.isna()
                if minutes.any():
                    parsed.loc[minutes] = pd.to_datetime(
                        values.loc[minutes],
                        format="%m/%d/%Y %H:%M",
                    )
            df[col] = parsed.dt.tz_localize(
                self.default_timezone,
                ambiguous=True,
                nonexistent="shift_forward",
            )
        df["PTID"] = df["PTID"].astype("Int64")
        columns = ["Publish Time", *dates.values(), "PTID", "Equipment Name"]
        if "Market Date" in df:
            columns.insert(1, "Market Date")
        return df[columns].drop_duplicates().reset_index(drop=True)

    @support_date_range(frequency="MONTH_START")
    def get_zonal_load_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get hourly integrated real-time load by zone."""
        data = self._download_nyiso_archive(
            date=date,
            end=end,
            dataset_name=ZONAL_LOAD_HOURLY_DATASET,
            filename="palIntegrated",
            groupby="Name",
            verbose=verbose,
        )

        df = data.rename(
            columns={
                "Name": "Zone",
                "Integrated Load": "Load",
            },
        )

        df["PTID"] = pd.to_numeric(df["PTID"], errors="coerce")
        df["Load"] = pd.to_numeric(df["Load"], errors="coerce")

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Zone",
                    "PTID",
                    "Load",
                ]
            ]
            .sort_values(["Interval Start", "Zone"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency="MONTH_START")
    def get_interface_limits_and_flows_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get interface limits and flows for a date"""
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=INTERFACE_LIMITS_AND_FLOWS_DATASET,
            groupby="Interface Name",
            verbose=verbose,
        )

        # The source has these values as MWH but they are actually MW
        data = data.rename(
            columns={
                "Flow (MWH)": "Flow MW",
                "Positive Limit (MWH)": "Positive Limit MW",
                "Negative Limit (MWH)": "Negative Limit MW",
            },
        )

        data = data[
            [
                "Interval Start",
                "Interval End",
                "Interface Name",
                "Point ID",
                "Flow MW",
                "Positive Limit MW",
                "Negative Limit MW",
            ]
        ].sort_values(["Interval Start", "Interface Name"])

        return data

    @support_date_range(frequency="MONTH_START")
    def get_lake_erie_circulation_real_time(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LAKE_ERIE_CIRCULATION_REAL_TIME_DATASET,
            filename="ErieCirculationRT",
            verbose=verbose,
        )

        # The source has MWH in the column name but it's actually MW
        data = data.rename(columns={"Lake Erie Circulation (MWH)": "MW"})

        data = data[["Time", "MW"]].sort_values("Time")

        return data

    @support_date_range(frequency="MONTH_START")
    def get_lake_erie_circulation_day_ahead(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LAKE_ERIE_CIRCULATION_DAY_AHEAD_DATASET,
            filename="ErieCirculationDA",
            verbose=verbose,
        )

        data = data.rename(columns={"Lake Erie Circulation (MWH)": "MW"})

        data = data[["Time", "MW"]].sort_values("Time")

        return data

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["latest", "today", "historical"],
            # TODO: add historical RTC data.
            # https://www.nyiso.com/custom-reports?report=ham_lbmp_gen
            Markets.REAL_TIME_15_MIN: ["today"],
            Markets.REAL_TIME_HOURLY: ["today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
        },
    )
    @support_date_range(frequency="MONTH_START")
    def _get_lmp(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        market: Markets | None = None,
        locations: list | None = None,
        location_type: NYISOLocationType | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Supported Markets:
            - ``REAL_TIME_5_MIN`` (RTC)
            - ``REAL_TIME_15_MIN`` (RTD)
            - ``REAL_TIME_HOURLY`` (Real-time hourly LMP)
            - ``DAY_AHEAD_HOURLY``

        Supported Location Types:
            - ``zone``
            - ``generator``

        NOTE: the generator data contains the single Reference Bus location type.

        REAL_TIME_5_MIN is the Real Time Dispatch (RTD) market.
        REAL_TIME_15_MIN is the Real Time Commitment (RTC) market.
        REAL_TIME_HOURLY is the real-time hourly LMP market.
        For documentation on real time dispatch and real time commitment, see:
        https://www.nyiso.com/documents/20142/1404816/RTC-RTD%20Convergence%20Study.pdf/f3843982-dd30-4c66-6c21-e101c3cb85af
        """
        if location_type is None:
            location_type = NYISOLocationType.ZONE

        marketname = self._set_marketname(market)
        file_location_type = self._set_location_type_for_filename(location_type)

        if locations is None:
            locations = "ALL"

        if date == "latest":
            # Only the 5 minute data has a dedicated latest interval file
            folder = OASIS_POSTINGS[f"{marketname}_{file_location_type}"].folder
            df, last_modified = _read_latest_oasis_postings_csv(folder)
            df = self._handle_time(
                df,
                dataset_name=marketname,
                last_modified=last_modified,
            )
            df["Market"] = market.value
        else:
            filename = marketname + f"_{file_location_type}"

            df = self._download_nyiso_archive(
                date=date,
                end=end,
                dataset_name=marketname,
                filename=filename,
                verbose=verbose,
            )

        return self._process_lmp_data(df, date, market, location_type, locations)

    def _process_lmp_data(
        self,
        df: pd.DataFrame,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None,
        market: Markets,
        location_type: NYISOLocationType,
        locations: list | str,
    ) -> pd.DataFrame:
        columns = {
            "Name": "Location",
            "LBMP ($/MWHr)": "LMP",
            "Marginal Cost Losses ($/MWHr)": "Loss",
            "Marginal Cost Congestion ($/MWHr)": "Congestion",
            "Marginal Cost Congestion ($/MWH": "Congestion",  # Deal with older data
        }

        df = df.rename(columns=columns)

        # In NYISO raw data, a negative congestion number means a higher LMP. We
        # flip the sign to make it consistent with other ISOs where a negative
        # congestion number means a lower LMP. Thus, LMP = Energy + Loss + Congestion
        # for NYISO, as in other ISOs.
        df["Congestion"] *= -1
        df["Energy"] = (df["LMP"] - df["Loss"] - df["Congestion"]).round(2)
        df["Market"] = market.value
        df["Location Type"] = NYISOLocationType(location_type).value.capitalize()

        # We manually update the location type for the reference bus location because
        # it's included in the generator data.
        if REFERENCE_BUS_LOCATION in df["Location"].unique():
            df.loc[
                df["Location"] == REFERENCE_BUS_LOCATION,
                "Location Type",
            ] = "Reference Bus"

        # NYISO includes both 5 min (RTD - Real Time Dispatch) and
        # 15 min (RTC - Real Time Commitment) data in the daily file
        if market == Markets.REAL_TIME_15_MIN or (
            # In this case, we've only used the latest 5 minute interval file so we
            # know the data is all REAL_TIME_5_MIN
            market == Markets.REAL_TIME_5_MIN and date != "latest"
        ):
            # The most recent 5 min file is sometimes published before the updated
            # daily file, so to label the 5 and 15 min daily data, we need to get
            # the most recent 5 min data and compare it to the data at the same
            # timestamp in the daily dataframe. If the data matches, then we know all
            # daily data after that timestamp is 15 minute. If the data doesn't match,
            # we assume all daily data on or after that timestamp is 15 min data.
            most_recent_5_min_data = self._get_lmp(
                date="latest",
                market=Markets.REAL_TIME_5_MIN,
                location_type=location_type,
            )

            most_recent_5_min_timestamp = most_recent_5_min_data["Interval Start"].max()

            daily_subset = (
                df[df["Interval Start"] == most_recent_5_min_timestamp]
                .sort_values(["Interval Start", "Location"])
                .reset_index(drop=True)
            )

            if daily_subset[["LMP", "Loss", "Congestion"]].equals(
                most_recent_5_min_data[["LMP", "Loss", "Congestion"]],
            ):
                # When equal, the daily data has the most recent 5 min data
                mask_15_min = df["Interval Start"] > most_recent_5_min_timestamp
            else:
                # When not equal, the data at this timestamp is 15 min data
                mask_15_min = df["Interval Start"] >= most_recent_5_min_timestamp

            # 15 min (RTC) intervals always end on a quarter-hour boundary. When
            # the daily file receives a new 5 min interval before the
            # latest-interval file does, that row falls after the comparison
            # timestamp and would otherwise be relabeled as 15 min data with
            # Interval Start = Interval End - 15 minutes, creating an interval
            # that starts off the quarter-hour grid. A row whose interval ends
            # off the quarter-hour is always 5 min data, so exclude it from the
            # 15 min mask.
            mask_15_min &= df["Interval End"].dt.minute % 15 == 0

            df.loc[~mask_15_min, "Market"] = Markets.REAL_TIME_5_MIN.value
            df.loc[mask_15_min, "Market"] = Markets.REAL_TIME_15_MIN.value

            # For 15-min data, the original "Interval End" column contains the correct
            # end time (since the raw data has timestamps as interval END). However,
            # "Interval Start" was calculated assuming a 5-minute interval, so we need
            # to recalculate it for 15-minute intervals.
            # Interval Start = Interval End - 15 minutes
            df.loc[mask_15_min, "Interval Start"] = df.loc[
                mask_15_min,
                "Interval End",
            ] - pd.Timedelta(
                minutes=15,
            )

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
            ]
        ]

        df = utils.filter_lmp_locations(df, locations)

        return (
            df[df["Market"] == market.value]
            .sort_values(["Interval Start", "Location"])
            .reset_index(drop=True)
        )

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["latest", "today", "historical"],
            Markets.REAL_TIME_15_MIN: ["today"],
            Markets.REAL_TIME_HOURLY: ["today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
        },
    )
    def get_lmp(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        market: Markets | None = None,
        locations: list | None = None,
        location_type: NYISOLocationType | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Deprecated. Use the per-dataset methods instead:
        :meth:`get_lmp_real_time_5_min`, :meth:`get_lmp_real_time_15_min`,
        :meth:`get_lmp_real_time_hourly`, :meth:`get_lmp_day_ahead_hourly`.
        """
        warnings.warn(
            "NYISO.get_lmp is deprecated; use the per-dataset methods "
            "get_lmp_real_time_5_min, get_lmp_real_time_15_min, "
            "get_lmp_real_time_hourly, or get_lmp_day_ahead_hourly instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._get_lmp(
            date,
            end=end,
            market=market,
            locations=locations,
            location_type=location_type,
            verbose=verbose,
        )

    def _get_lmp_zone_and_generator(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        market: Markets,
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Fetch both zone and generator LMPs for a market.

        The generator data also contains the single Reference Bus location.
        """
        zone = self._get_lmp(
            date,
            end=end,
            market=market,
            locations="ALL",
            location_type=NYISOLocationType.ZONE,
            verbose=verbose,
        )
        generator = self._get_lmp(
            date,
            end=end,
            market=market,
            locations="ALL",
            location_type=NYISOLocationType.GENERATOR,
            verbose=verbose,
        )
        return zone, generator

    def get_lmp_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time 5-minute (RTD) LMPs for all zone and generator locations."""
        zone, generator = self._get_lmp_zone_and_generator(
            date,
            market=Markets.REAL_TIME_5_MIN,
            end=end,
            verbose=verbose,
        )

        df = pd.concat([zone, generator], axis=0)

        # Only keep intervals where both zone and generator data are present so the
        # combined dataset is internally consistent.
        maximum_timestamp = min(
            zone["Interval Start"].max(),
            generator["Interval Start"].max(),
        )
        df = df[df["Interval Start"] <= maximum_timestamp]

        return df.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    def get_lmp_real_time_15_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time 15-minute (RTC) LMPs for all zone and generator locations."""
        zone, generator = self._get_lmp_zone_and_generator(
            date,
            market=Markets.REAL_TIME_15_MIN,
            end=end,
            verbose=verbose,
        )

        df = pd.concat([zone, generator], axis=0)

        return df.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    def get_lmp_real_time_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time hourly LMPs for all zone and generator locations."""
        zone, generator = self._get_lmp_zone_and_generator(
            date,
            market=Markets.REAL_TIME_HOURLY,
            end=end,
            verbose=verbose,
        )

        df = pd.concat([zone, generator], axis=0)

        return df.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    def get_lmp_day_ahead_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get day-ahead hourly LMPs for all zone and generator locations."""
        zone, generator = self._get_lmp_zone_and_generator(
            date,
            market=Markets.DAY_AHEAD_HOURLY,
            end=end,
            verbose=verbose,
        )

        df = pd.concat([zone, generator], axis=0)

        return df.sort_values(["Interval Start", "Location"]).reset_index(drop=True)

    def get_raw_interconnection_queue(self) -> BinaryIO:
        url = "https://www.nyiso.com/documents/20142/1407078/NYISO-Interconnection-Queue.xlsx"

        logger.info(f"Downloading interconnection queue from {url}")
        response = requests.get(url)
        return utils.get_response_blob(response)

    def get_interconnection_queue(self) -> pd.DataFrame:
        """Return NYISO interconnection queue

        Additional Non-NYISO queue info: https://www3.dps.ny.gov/W/PSCWeb.nsf/All/286D2C179E9A5A8385257FBF003F1F7E?OpenDocument

        Returns:
            pandas.DataFrame: Interconnection queue containing, active, withdrawn, \
                and completed project

        """

        # 5 sheets - ['Interconnection Queue', 'Cluster Projects', 'Withdrawn', 'Cluster Projects-Withdrawn', 'In Service']
        # harded coded for now. perhaps this url can be parsed from the html here:
        raw_data = self.get_raw_interconnection_queue()

        # Create ExcelFile so we only need to download file once
        excel_file = pd.ExcelFile(raw_data)

        # Drop extra rows at bottom
        active = (
            pd.read_excel(excel_file, sheet_name="Interconnection Queue")
            .dropna(
                subset=["Queue Pos.", "Project Name"],
            )
            .copy()
        ).rename(columns=ACTIVE_QUEUE_COLUMN_RENAMES)

        cluster_active = (
            pd.read_excel(excel_file, sheet_name=" Cluster Projects")
            .dropna(
                subset=["Queue Pos.", "Project Name"],
            )
            .copy()
        ).rename(columns=ACTIVE_QUEUE_COLUMN_RENAMES)

        active = pd.concat([active, cluster_active])

        active["Status"] = InterconnectionQueueStatus.ACTIVE.value

        # The withdrawn sheets may have title rows above the header and
        # blank padding rows (only "State" filled in) at the bottom
        withdrawn = pd.concat(
            [
                _read_queue_sheet(excel_file, sheet_name)
                for sheet_name in ["Withdrawn", "Cluster Projects-Withdrawn"]
            ],
        ).dropna(subset=["Queue Pos.", "Project Name"], how="all")

        withdrawn = withdrawn.rename(
            columns={
                "Utility ": "Utility",
                "Owner/Developer": "Developer Name",
                "Last Update": "Last Updated Date",
            },
        )
        withdrawn["Status"] = InterconnectionQueueStatus.WITHDRAWN.value
        # assume it was withdrawn when last updated
        withdrawn["Withdrawn Date"] = withdrawn["Last Updated Date"]
        withdrawn["Withdrawal Comment"] = None

        # NYISO sometimes leaves a withdrawn project on an active sheet too.
        # Keep only the withdrawn row. Match on name as well as queue position
        # because separate phases of a project can share a queue position.
        withdrawn_keys = pd.MultiIndex.from_frame(
            withdrawn[["Queue Pos.", "Project Name"]],
        )
        active_keys = pd.MultiIndex.from_frame(active[["Queue Pos.", "Project Name"]])
        active = active[~active_keys.isin(withdrawn_keys)]

        # make completed look like the other two sheets
        completed = pd.read_excel(excel_file, sheet_name="In Service", header=[0, 1])
        completed.insert(15, "SGIA Tender Date", None)
        completed.insert(16, "CY Complete Date", None)
        completed.insert(17, "Proposed Initial-Sync Date", None)

        completed["Status"] = InterconnectionQueueStatus.COMPLETED.value

        if (
            "SGIA Tender Date" in active.columns
            and "SGIA Tender Date" not in completed.columns
        ):
            active = active.drop(columns=["SGIA Tender Date"])
        completed_colnames_map = {
            ("Queue", "Pos."): "Queue Pos.",
            ("Queue", "Owner/Developer"): "Developer Name",
            ("Queue", "Project Name"): "Project Name",
            ("Date", "of IR"): "Date of IR",
            ("SP", "(MW)"): "SP (MW)",
            ("WP", "(MW)"): "WP (MW)",
            ("Type/", "Fuel"): "Type/ Fuel",
            ("Location", "County"): "County",
            ("Location", "State"): "State",
            ("Z", "Unnamed: 9_level_1"): "Z",
            ("Interconnection", "Point"): "Interconnection Point",
            ("Interconnection", "Utility "): "Utility",
            ("Interconnection", "S"): "S",
            ("Last Update", "Unnamed: 13_level_1"): "Last Updated Date",
            ("Availability", "of Studies"): "Availability of Studies",
            ("SGIA Tender Date", ""): "SGIA Tender Date",
            ("CY Complete Date", ""): "CY Complete Date",
            ("Proposed Initial-Sync Date", ""): "Proposed Initial-Sync Date",
            ("Proposed", " In-Service"): "Proposed In-Service Date",
            ("Proposed", "COD"): "Proposed COD",
            ("Proposed", "COD.1"): "Proposed COD.1",
            ("Proposed", "COD.2"): "Proposed COD.2",
            ("Proposed", "COD.3"): "Proposed COD.3",
            ("Status", ""): "Status",
        }
        completed.columns = completed.columns.to_flat_index().map(
            lambda c: completed_colnames_map[c],
        )

        # assume it was finished when last updated
        completed["Actual Completion Date"] = completed["Last Updated Date"]

        dfs = [
            df
            for df in [active, withdrawn, completed]
            if not df.empty and not df.isna().all().all()
        ]
        queue = pd.concat(dfs)

        # fix extra space in column name

        queue["Type/ Fuel"] = queue["Type/ Fuel"].str.strip()
        queue["Type/ Fuel"] = queue["Type/ Fuel"].map(
            {
                "S": "Solar",
                "Solar": "Solar",
                "ES": "Energy Storage",
                "W": "Wind",
                "AC": "AC Transmission",
                "DC": "DC Transmission",
                "CT": "Combustion Turbine",
                "CC": "Combined Cycle",
                "M": "Methane",
                "CR": "Energy Storage + Solar",
                "H": "Hydro",
                "L": "Load",
                "ST": "Steam Turbine",
                "CC-NG": "Natural Gas",
                "FC": "Fuel Cell",
                "PS": "Pumped Storage",
                "NU": "Nuclear",
                "D": "Dual Fuel",
                "C": "Coal",
                "O": "Oil",
                "NG": "Natural Gas",
                "Wo": "Wood",
                "F": "Flywheel",
                "CW": "Energy Storage + Wind",
                "OSW": "Offshore Wind",
                "CC-D": "Combined Cycle - Dual Fuel",
                "SW": "Solid Waste",
                "CT-NG": "Combustion Turbine - Natural Gas",
                "DC/AC": "DC/AC Transmission",
                "CT-D": "Combustion Turbine - Dual Fuel",
                "CS": "Steam Turbine & Combustion Turbine",
                "CS-NG": "Steam Turbine & Combustion Turbine-  Natural Gas",
                "ST-NG": "Steam Turbine - Natural Gas",
            },
        )

        # Some projects have "TBD" or a blank for capacity
        capacity_columns = ["SP (MW)", "WP (MW)"]
        queue[capacity_columns] = queue[capacity_columns].apply(
            pd.to_numeric,
            errors="coerce",
        )
        queue["Capacity (MW)"] = queue[capacity_columns].max(axis=1)

        queue["Date of IR"] = pd.to_datetime(queue["Date of IR"])
        queue["Proposed COD"] = pd.to_datetime(
            queue["Proposed COD"],
            errors="coerce",
        )
        queue["Proposed In-Service Date"] = pd.to_datetime(
            queue["Proposed In-Service Date"],
            errors="coerce",
        )
        queue["Proposed Initial-Sync Date"] = pd.to_datetime(
            queue["Proposed Initial-Sync Date"],
            errors="coerce",
        )

        # TODO handle other 2 sheets
        # TODO they publish past queues,
        # but not sure what data is in them that is relevant

        rename = {
            "Queue Pos.": "Queue ID",
            "Project Name": "Project Name",
            "County": "County",
            "State": "State",
            "Developer Name": "Interconnecting Entity",
            "Utility": "Transmission Owner",
            "Interconnection Point": "Interconnection Location",
            "Status": "Status",
            "Date of IR": "Queue Date",
            "Proposed COD": "Proposed Completion Date",
            "Type/ Fuel": "Generation Type",
            "Capacity (MW)": "Capacity (MW)",
            "SP (MW)": "Summer Capacity (MW)",
            "WP (MW)": "Winter Capacity (MW)",
        }

        extra_columns = [
            "Proposed In-Service Date",
            "Proposed Initial-Sync Date",
            "Last Updated Date",
            "Z",
            "S",
            "Availability of Studies",
            "SGIA Tender Date",
        ]

        queue = utils.format_interconnection_df(queue, rename, extra_columns)

        return queue

    def get_generators(self, verbose: bool = False) -> pd.DataFrame:
        """Get a list of generators in NYISO. When possible return capacity and fuel type information

        Returns:
            pandas.DataFrame: a DataFrame of generators and locations

            **Possible Columns**

            * Generator Name
            * PTID
            * Subzone
            * Zone
            * Latitude
            * Longitude
            * Owner, Operator, and / or Billing Organization
            * Station Unit
            * Town
            * County
            * State
            * In-Service Date
            * Name Plate Rating (V) MW
            * 2024 CRIS MW Summer
            * 2024 CRIS MW Winter
            * 2024 Capability MW Summer
            * 2024 Capability MW Winter
            * Is Dual Fuel
            * Unit Type
            * Fuel Type 1
            * Fuel Type 2
            * 2023 Net Energy GWh
            * Notes
            * Generator Type
        """
        generator_url = f"{OASIS_POSTINGS_URL}/GENERATOR_NAME/CSV/generatorname.csv"

        logger.info(f"Requesting {generator_url}")

        df = _read_oasis_postings_csv(generator_url)

        # need to be updated once a year. approximately around end of april
        # find it here: https://www.nyiso.com/gold-book-resources
        capacity_url_2024 = "https://www.nyiso.com/documents/20142/44474211/2024-NYCA-Generators.xlsx/41a5cba2-523a-9fe0-9830-a523839a2831"

        logger.info(f"Requesting {capacity_url_2024}")

        # NB: pd.read_excel(url) goes through urllib, whose default certificate
        # store often lacks the root that nyiso.com chains to
        response = requests.get(capacity_url_2024, timeout=60)

        generators = pd.read_excel(
            utils.get_response_blob(response),
            sheet_name=[
                "Table III-2a",
                "Table III-2b",
            ],
            skiprows=3,
            header=[0, 1, 2, 3, 4],
        )

        generators["Table III-2a"]["Generator Type"] = "Market Generator"
        generators["Table III-2b"]["Generator Type"] = "Non-Market Generator"

        # manually transcribed column names (inspect spreadsheet for confirmation)
        mapped_columns = [
            "LINE REF. NO.",
            "Owner, Operator, and / or Billing Organization",
            "Station Unit",
            "Zone",
            "PTID",
            "Town",
            "County",
            "State",
            "In-Service Date",
            "Name Plate Rating (V) MW",
            "2024 CRIS MW Summer",
            "2024 CRIS MW Winter",
            "2024 Capability MW Summer",
            "2024 Capability MW Winter",
            "Is Dual Fuel",
            "Unit Type",
            "Fuel Type 1",
            "Fuel Type 2",
            "2023 Net Energy GWh",
            "Notes",
            "Generator Type",
        ]

        # Rename the columns separately, so they match on the concat
        generators["Table III-2a"].columns = mapped_columns
        generators["Table III-2b"].columns = mapped_columns

        # combine both sheets
        generators = pd.concat(generators.values())

        generators = generators.dropna(subset=["PTID"])

        generators["PTID"] = generators["PTID"].astype(int)

        # in other data
        generators = generators.drop(columns=["Zone", "LINE REF. NO."])

        # TODO: df has both Generator PTID and Aggregation PTID
        combined = pd.merge(
            df,
            generators,
            left_on="Generator PTID",
            right_on="PTID",
            how="left",
        )

        unit_type_map = {
            "CC": "Combined Cycle",
            "CG": "Cogeneration",
            "CT": "Combustion Turbine Portion (CC)",
            "CW": "Waste Heat Only (CC)",
            "ES": "Energy Storage",
            "FC": "Fuel Cell",
            "GT": "Combustion Turbine",
            "HY": "Conventional Hydro",
            "IC": "Internal Combustion",
            "JE": "Jet Engine",
            "NB": "Steam (BWR Nuclear)",
            "NP": "Steam (PWR Nuclear)",
            "PS": "Pumped Storage Hydro",
            "PV": "Photovoltaic",
            "ST": "Steam Turbine (Fossil)",
            "WT": "Wind Turbine",
        }
        combined["Unit Type"] = combined["Unit Type"].map(unit_type_map)

        fuel_type_map = {
            "BAT": "Battery",
            "BUT": "Butane",
            "FO2": "No. 2 Fuel Oil",
            "FO4": "No. 4 Fuel Oil",
            "FO6": "No. 6 Fuel Oil",
            "FW": "Fly Wheel",
            "JF": "Jet Fuel",
            "KER": "Kerosene",
            "MTE": "Methane (Bio Gas)",
            "NG": "Natural Gas",
            "OT": "Other (Describe In Footnote)",
            "REF": "Refuse (Solid Waste)",
            "SUN": "Sunlight",
            "UR": "Uranium",
            "WAT": "Water",
            "WD": "Wood and/or Wood Waste",
            "WND": "Wind",
        }
        combined["Fuel Type 1"] = combined["Fuel Type 1"].map(
            fuel_type_map,
        )
        combined["Fuel Type 2"] = combined["Fuel Type 2"].map(
            fuel_type_map,
        )

        combined["Is Dual Fuel"] = combined["Is Dual Fuel"] == "YES"

        state_code_map = {
            36: "New York",
            42: "Pennsylvania",
            25: "Massachusetts",
            34: "New Jersey",
        }
        combined["State"] = combined["State"].map(state_code_map)

        # todo map county codes to names. info on first sheet of excel

        return combined

    def get_loads(self) -> pd.DataFrame:
        """Get a list of loads in NYISO

        Returns:
            pandas.DataFrame: a DataFrame of loads and locations
        """

        url = f"{OASIS_POSTINGS_URL}/LOAD_NAME/CSV/load.csv"

        logger.info(f"Requesting {url}")

        df = _read_oasis_postings_csv(url)

        return df

    def _set_marketname(self, market: Markets) -> str:
        if market in [Markets.REAL_TIME_5_MIN, Markets.REAL_TIME_15_MIN]:
            marketname = REAL_TIME_LMP_DATASET
        elif market == Markets.REAL_TIME_HOURLY:
            marketname = REAL_TIME_HOURLY_LMP_DATASET
        elif market == Markets.DAY_AHEAD_HOURLY:
            marketname = DAM_LMP_DATASET
        else:
            raise RuntimeError(f"LMP Market {market} is not supported")
        return marketname

    def _set_location_type_for_filename(self, location_type: NYISOLocationType) -> str:
        location_types = [NYISOLocationType.ZONE, NYISOLocationType.GENERATOR]
        if location_type == NYISOLocationType.ZONE:
            return NYISOLocationType.ZONE
        elif location_type == NYISOLocationType.GENERATOR:
            return "gen"
        else:
            raise ValueError(
                f"Invalid location type. Expected one of: {location_types}",
            )

    def _download_nyiso_archive(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        dataset_name: str | None = None,
        filename: str | None = None,
        groupby: str | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Download a dataset from NYISO's archive

        Arguments:
            date (str or datetime): the date to download.
                if end is provided, this is the start date
            end (str or datetime):
                the end date to download. if provided, date is the start date
            dataset_name (str):
                the name of the dataset to download
            filename (str): the name of the file to download.
                if not provided, dataset_name is used
            groupby (str): the column to group by when converting datetimes. Used
                to avoid ambiguous datetimes when dst ends
            verbose (bool): print out requested url

        Returns:
            pandas.DataFrame: the downloaded data

        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if filename is None:
            filename = dataset_name

        # NB: need to add the file date to the load forecast dataset to get the
        # forecast publish time.
        add_file_date = LOAD_FORECAST_DATASET == dataset_name

        date = gridstatus.utils._handle_date(date, self.default_timezone)
        month = date.strftime("%Y%m01")
        day = date.strftime("%Y%m%d")

        # NB: if requesting the same day then just download the single file
        if end is not None and date.normalize() == end.normalize():
            end = None
            date = date.normalize()

        oasis_posting = OASIS_POSTINGS.get(filename)
        if oasis_posting is not None:
            first_oasis_date = pd.Timestamp(
                oasis_posting.first_date,
                tz=self.default_timezone,
            )
            oasis_days = [
                d for d in self._archive_days(date, end) if d >= first_oasis_date
            ]
            if oasis_days:
                all_dfs = self._download_oasis_postings(
                    oasis_days,
                    oasis_posting.folder,
                    dataset_name,
                    filename,
                    add_file_date,
                    groupby,
                )
                if date < first_oasis_date:
                    all_dfs.insert(
                        0,
                        self._download_nyiso_archive(
                            date,
                            # NB: end is inclusive within a month, see _archive_days
                            end=first_oasis_date - pd.DateOffset(days=1),
                            dataset_name=dataset_name,
                            filename=filename,
                            groupby=groupby,
                            verbose=verbose,
                        ),
                    )
                if not all_dfs:
                    raise NoDataFoundException(
                        f"No {dataset_name} files posted for "
                        f"{oasis_days[0]:%Y-%m-%d} to {oasis_days[-1]:%Y-%m-%d}",
                    )
                return pd.concat(all_dfs).sort_values("Time").reset_index(drop=True)

        # NB: the last 7 days of file are hosted directly as csv
        # todo this can probably be optimized to a single csv in
        # a range and all files are in the last 7 days
        if end is None and date > pd.Timestamp.now(
            tz=self.default_timezone,
        ).normalize() - pd.DateOffset(days=7):
            csv_filename = f"{day}{filename}.csv"
            csv_url = f"http://mis.nyiso.com/public/csv/{dataset_name}/{csv_filename}"
            logger.info(f"Requesting {csv_url}")

            df = pd.read_csv(csv_url)
            df = self._handle_time(df, dataset_name, groupby=groupby)
            if add_file_date:
                df["File Date"] = self._get_load_forecast_file_date(date, verbose)
        else:
            zip_url = f"http://mis.nyiso.com/public/csv/{dataset_name}/{month}{filename}_csv.zip"
            z = _get_archive_zip(zip_url, verbose=verbose)

            all_dfs = []
            for d in self._archive_days(date, end):
                month = d.strftime("%Y%m01")
                day = d.strftime("%Y%m%d")

                csv_filename = f"{day}{filename}.csv"
                if csv_filename not in z.namelist():
                    logger.info(f"{csv_filename} not found in {zip_url}")
                    continue
                df = pd.read_csv(z.open(csv_filename))

                if add_file_date:
                    # NB: The File Date is the last modified time of the individual csv file
                    df["File Date"] = pd.Timestamp(
                        *z.getinfo(csv_filename).date_time,
                        tz=self.default_timezone,
                    )
                df = self._handle_time(df, dataset_name, groupby=groupby)
                all_dfs.append(df)

            if not all_dfs:
                raise NoDataFoundException(f"No {dataset_name} files in {zip_url}")
            df = pd.concat(all_dfs)

        return df.sort_values("Time").reset_index(drop=True)

    def _archive_days(
        self,
        date: pd.Timestamp,
        end: pd.Timestamp | None,
    ) -> list[pd.Timestamp]:
        if end is None:
            days = [date.normalize()]
        else:
            days = pd.date_range(
                date.date(),
                end.date(),
                freq="1D",
                inclusive="left",
            ).tolist()

            # NB: this handles case where end is the first of the next month
            # this pops up from the support_date_range decorator
            # and that date will be handled in the next month's zip file
            if end.month == date.month:
                days += [end]

        return [
            gridstatus.utils._handle_date(d, tz=self.default_timezone) for d in days
        ]

    def _download_oasis_postings(
        self,
        days: list[pd.Timestamp],
        folder: str,
        dataset_name: str,
        filename: str,
        add_file_date: bool,
        groupby: str | None,
    ) -> list[pd.DataFrame]:
        all_dfs = []
        for day in days:
            url = (
                f"{OASIS_POSTINGS_URL}/{folder}/CSV/{day:%Y/%m/%d}/"
                f"{filename}-{day:%Y%m%d}.csv"
            )
            logger.info(f"Requesting {url}")
            response = requests.get(url)
            if response.status_code == 404:
                logger.info(f"{url} not found")
                continue
            response.raise_for_status()

            df = pd.read_csv(BytesIO(response.content))
            if add_file_date:
                # NB: oasis-postings has no P-7list equivalent, so the post time is
                # the file's Last-Modified, which matches nyiso.com's Last Updated
                df["File Date"] = pd.Timestamp(
                    parsedate_to_datetime(response.headers["Last-Modified"]),
                ).tz_convert(self.default_timezone)
            df = self._handle_time(df, dataset_name, groupby=groupby)
            all_dfs.append(df)

        return all_dfs

    def _get_load_forecast_file_date(
        self,
        date: pd.Timestamp,
        verbose: bool = False,
    ) -> pd.Timestamp:
        """Retrieves the last updated time for load forecast file from the archive"""
        data = pd.read_html(
            "http://mis.nyiso.com/public/P-7list.htm",
            skiprows=2,
            header=0,
        )[0]

        last_updated_date = data.loc[
            data["CSV Files"] == date.strftime("%m-%d-%Y"),
            "Last Updated",
        ].iloc[0]

        return pd.Timestamp(last_updated_date, tz=self.default_timezone)

    def get_capacity_prices(
        self,
        date: pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Pull the most recent capacity market report's market clearing prices

        Arguments:
            date (pandas.Timestamp): date that will be used to pull latest capacity
                report (will refer to month and year)

        Returns:
            a DataFrame of monthly capacity prices (all three auctions) for \
                each of the four capacity localities within NYISO
        """
        if date is None:
            date = pd.Timestamp.now(tz=self.default_timezone)
        else:
            date = utils._handle_date(date, tz=self.default_timezone)

        if date.year == 2014:
            year_code = 1410927
        elif date.year == 2015:
            year_code = 1410895
        elif date.year == 2016:
            year_code = 1410901
        if date.year == 2017:
            year_code = 1410883
        if date.year == 2018:
            year_code = 1410889
        if date.year == 2019:
            year_code = 4266869
        elif date.year == 2020:
            year_code = 10106066
        elif date.year == 2021:
            year_code = 18170164
        elif date.year == 2022:
            year_code = 27447313
        elif date.year == 2023:
            year_code = 35397361
        elif date.year == 2024:
            year_code = 42146126
        elif date.year == 2025:
            year_code = 48997190
        elif date.year == 2026:
            year_code = 56195933
        else:
            raise ValueError(
                "Year not currently supported. Please file an issue.",
            )

            # todo: it looks like the "27447313" component of the base URL changes
            # every year but I'm not sure what the link between that and the year
            # is...
        capacity_market_base_url = f"https://www.nyiso.com/documents/20142/{year_code}"

        url = f"{capacity_market_base_url}/ICAP-Market-Report-{date.month_name()}-{date.year}.xlsx"

        # Special case
        if date.month_name() == "December" and date.year == 2023:
            url = f"{capacity_market_base_url}/ICAP%20Market%20Report%20-%20{date.month_name()}%20{date.year}.xlsx"

        logger.info(f"Requesting {url}")

        # NB: pd.read_excel(url) goes through urllib, whose default certificate
        # store often lacks the root that nyiso.com chains to
        response = requests.get(url, timeout=60)

        df = pd.read_excel(
            utils.get_response_blob(response),
            sheet_name="MCP Table",
            header=[0, 1],
        )

        df.rename(columns={"Unnamed: 0_level_0": "", "Date": ""}, inplace=True)
        df.set_index("", inplace=True)
        return df.dropna(how="any", axis="columns")

    @support_date_range(frequency="DAY_START")
    def get_as_prices_day_ahead_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Pull the most recent ancillary service market report's market clearing prices

        Arguments:
            date (pandas.Timestamp): date that will be used to pull latest capacity
                report (will refer to month and year)
        """
        df = self._download_nyiso_archive(
            date=date,
            verbose=verbose,
            dataset_name="damasp",
        )
        df = self._handle_as_prices(df, rt_or_dam="dam")
        return df

    @support_date_range(frequency="DAY_START")
    def get_as_prices_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Pull the most recent ancillary service market report's market clearing prices

        Arguments:
            date (pandas.Timestamp): date that will be used to pull latest capacity
                report (will refer to month and year)
        """
        df = self._download_nyiso_archive(
            date=date,
            verbose=verbose,
            dataset_name="rtasp",
        )
        df = self._handle_as_prices(df, rt_or_dam="rt")
        return df

    def _handle_as_prices(
        self,
        df: pd.DataFrame,
        rt_or_dam: Literal["rt", "dam"],
    ) -> pd.DataFrame:
        if "Name" not in df.columns:
            df = self._regional_as_prices_to_rows(df)

        df = df.rename(
            columns={
                "Name": "Zone",
                "10 Min Spinning Reserve ($/MWHr)": "10 Min Spin Reserves",
                "10 Min Non-Synchronous Reserve ($/MWHr)": "10 Min Non-Spin Reserves",
                "30 Min Operating Reserve ($/MWHr)": "30 Min Reserves",
                "NYCA Regulation Capacity ($/MWHr)": "Regulation Capacity",
            },
        )
        if rt_or_dam == "rt":
            df["Interval End"] = df["Interval Start"]
            df["Interval Start"] = df["Interval Start"] - pd.Timedelta(minutes=5)
        else:
            df["Interval End"] = df["Interval Start"] + pd.Timedelta(
                minutes=60,
            )

        return df[
            [
                "Interval Start",
                "Interval End",
                "Zone",
                "10 Min Spin Reserves",
                "10 Min Non-Spin Reserves",
                "30 Min Reserves",
                "Regulation Capacity",
            ]
        ]

    @staticmethod
    def _regional_as_prices_to_rows(df: pd.DataFrame) -> pd.DataFrame:
        regions = []
        for region in AS_PRICES_REGIONS:
            columns = {
                column: product
                for column in df.columns
                for prefix, product in AS_PRICES_REGIONAL_PRODUCTS.items()
                if column.startswith(f"{region} {prefix}")
            }
            if columns:
                regions.append(
                    df[["Interval Start", *columns]]
                    .rename(columns=columns)
                    .assign(Name=region)
                    # SENY has no regulation price
                    .reindex(
                        columns=[
                            "Interval Start",
                            "Name",
                            *AS_PRICES_REGIONAL_PRODUCTS.values(),
                        ],
                    ),
                )

        return (
            pd.concat(regions)
            .sort_values(["Interval Start", "Name"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency="DAY_START")
    def get_limiting_constraints_real_time(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        data = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LIMITING_CONSTRAINTS_REAL_TIME_DATASET,
            groupby="Limiting Facility",
            verbose=verbose,
        )

        data = data.rename(columns={"Constraint Cost($)": "Constraint Cost"})

        data = (
            data[
                [
                    "Interval Start",
                    "Interval End",
                    "Limiting Facility",
                    "Facility PTID",
                    "Contingency",
                    "Constraint Cost",
                ]
            ]
            .sort_values(["Interval Start", "Limiting Facility", "Contingency"])
            .reset_index(
                drop=True,
            )
        )

        return data

    @support_date_range(frequency="DAY_START")
    def get_limiting_constraints_day_ahead(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        df = self._download_nyiso_archive(
            date,
            end=end,
            dataset_name=LIMITING_CONSTRAINTS_DAY_AHEAD_DATASET,
            groupby="Limiting Facility",
            verbose=verbose,
        )

        df = df.rename(columns={"Constraint Cost($)": "Constraint Cost"})

        df = (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Limiting Facility",
                    "Facility PTID",
                    "Contingency",
                    "Constraint Cost",
                ]
            ]
            .sort_values(["Interval Start", "Limiting Facility", "Contingency"])
            .reset_index(
                drop=True,
            )
        )

        return df

    @support_date_range(frequency="MONTH_START")
    def get_area_control_error(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Retrieves the NYISO-wide area control error (ACE) in ~6 second
        intervals.

        Data is published as monthly archives, added after each month
        completes. Source: https://oasis.prod.nysdi.com/AREA_CONTROL_ERROR

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data. If ``end``
                is provided, this is the start date.
            end (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one month past ``date`` if not specified.
            verbose (bool, optional): print out requested url. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with columns ``Time`` and
                ``Area Control Error`` (MW).
        """
        return self._download_area_control_error_archive(
            date=date,
            end=end,
            verbose=verbose,
        )

    def _download_area_control_error_archive(
        self,
        date: pd.Timestamp,
        end: pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # zip/csv are named ace-<YYYYMM01> rather than the usual <YYYYMMDD>.
        date = gridstatus.utils._handle_date(date, self.default_timezone)
        month = date.strftime("%Y%m01")

        if date.tz_localize(None) >= AREA_CONTROL_ERROR_OASIS_FIRST_MONTH:
            zip_url = (
                f"{OASIS_POSTINGS_URL}/AREA_CONTROL_ERROR/ZIP/{date:%Y/%m}/01/"
                f"ace-{month}.zip"
            )
        else:
            zip_url = f"http://mis.nyiso.com/public/{AREA_CONTROL_ERROR_DATASET}/ace-{month}.zip"
        z = _get_archive_zip(zip_url, verbose=verbose)

        csv_filename = f"ace-{month}.csv"
        df = pd.read_csv(z.open(csv_filename))

        return self._handle_area_control_error(df, date=date, end=end)

    def _handle_area_control_error(
        self,
        df: pd.DataFrame,
        date: pd.Timestamp,
        end: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        df = df.rename(columns={"value": "Area Control Error"})

        parsed = df["time"].str.rsplit(" ", n=1, expand=True)
        is_dst = parsed[1] == "EDT"
        df["Time"] = pd.to_datetime(parsed[0]).dt.tz_localize(
            self.default_timezone,
            ambiguous=is_dst,
        )

        df = df[["Time", "Area Control Error"]].sort_values("Time")

        # trim to the requested window
        if end is not None:
            df = df[(df["Time"] >= date) & (df["Time"] < end)]
        else:
            df = df[df["Time"] >= date]

        return df.reset_index(drop=True)
