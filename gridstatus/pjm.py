import io
import os
import random
import re
import time
import warnings
import xml.etree.ElementTree as ET
from typing import BinaryIO

import pandas as pd
import requests
import tqdm

from gridstatus import utils
from gridstatus.base import (
    LATEST_NOT_SUPPORTED,
    ISOBase,
    Markets,
    NoDataFoundException,
    NotSupported,
    loggable_request_kwargs,
)
from gridstatus.decorators import (
    _get_pjm_archive_date,
    pjm_update_dates,
    support_date_range,
)
from gridstatus.gs_logging import logger
from gridstatus.lmp_config import lmp_config
from gridstatus.pjm_constants import (
    DEFAULT_RETRIES,
    EMERGENCY_POSTINGS_PUBLIC_REST_URL,
    HUB_NODE_IDS,
    LOCATION_TYPES,
    PRICE_NODE_IDS,
    REQUEST_TIMEOUT,
    ZONE_NODE_IDS,
)

DATA_MINER_URL = "https://api.pjm.com/api/v1/"
DATA_MINER_MAX_ROW_COUNT = 50000
# Smallest page size drawn for a feed requested without a date filter. Half the
# maximum keeps a pull within twice the request count while giving 25,001
# distinct sizes, so consecutive pulls do not repeat a page URL.
DATA_MINER_MIN_RANDOM_ROW_COUNT = 25000
# Data Miner answers an identical query from its cache for 20 seconds, which hides
# rows posted since. A window ending after this long ago can still gain rows, so it
# draws a random page size to make each pull a new query. The sizes stay near the
# maximum so a pull that fits in one page is not split across two, where a posting
# between the pages would make them disagree.
DATA_MINER_LIVE_WINDOW = pd.Timedelta(minutes=1)
DATA_MINER_MIN_LIVE_ROW_COUNT = 49000
# Date filter fields that Data Miner only offers in EPT. Every other filter
# field has a UTC counterpart.
DATA_MINER_EPT_ONLY_FILTER_FIELDS = {"forecast_execution_date", "generated_at"}
# Width of the short name and of the voltage in a full pnode name.
PNODE_NAME_FIELD_WIDTH = 8
# A full pnode name with equipment: the short name padded to 8 characters,
# the voltage padded to 8, then the equipment, as in "SUSQUEHA230 KV  L2".
FULL_PNODE_NAME_WITH_EQUIPMENT = re.compile(
    r"^(?P<short_name>.{8})\d+(?:\.\d+)? KV\s*\S",
)


class DataMinerSnapshotMismatch(RuntimeError):
    """The pages of one Data Miner pull did not come from the same result set."""


def _same_rows(first: pd.DataFrame, second: pd.DataFrame) -> bool:
    """Whether two pages hold the same rows, in any order."""
    if first.shape != second.shape or set(first.columns) != set(second.columns):
        return False
    columns = list(first.columns)
    first_hashes = pd.util.hash_pandas_object(first[columns], index=False)
    second_hashes = pd.util.hash_pandas_object(second[columns], index=False)
    return sorted(first_hashes) == sorted(second_hashes)


class PJM(ISOBase):
    """PJM"""

    name = "PJM"
    iso_id = "pjm"
    default_timezone = "US/Eastern"

    interconnection_homepage = (
        "https://www.pjm.com/planning/service-requests/services-request-status"
    )

    location_types = LOCATION_TYPES
    hub_node_ids = HUB_NODE_IDS
    zone_node_ids = ZONE_NODE_IDS
    price_node_ids = PRICE_NODE_IDS
    markets = [
        Markets.REAL_TIME_5_MIN,
        Markets.REAL_TIME_HOURLY,
        Markets.DAY_AHEAD_HOURLY,
    ]

    locale_abbreviated_to_full = {
        "PJM_RTO": "PJM RTO Reserve Zone",
        "MAD": "Mid-Atlantic/Dominion Reserve Subzone",
    }

    service_type_abbreviated_to_full = {
        "30MIN": "Thirty Minutes Reserve",
        "PR": "Primary Reserve",
        "REG": "Regulation",
        "REGUP": "Regulation Up",
        "REGDN": "Regulation Down",
        "SR": "Synchronized Reserve",
    }

    # Date when AS market results changed from hourly to 5-minute intervals
    AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE = "2022-09-01"
    # First date AS market results data is available
    AS_MARKET_RESULTS_START_DATE = "2013-06-14"
    REGULATION_PRICES_CUTOVER = pd.Timestamp("2026-12-01", tz=default_timezone)
    # Date when the regulation market changed from hourly to 30-minute intervals
    REGULATION_MARKET_30_MINUTE_START = pd.Timestamp("2025-10-01", tz=default_timezone)

    load_forecast_endpoint_name = "load_frcstd_7_day"
    load_forecast_historical_endpoint_name = "load_frcstd_hist"
    load_forecast_5_min_endpoint_name = "very_short_load_frcst"

    def __init__(
        self,
        api_key: str | None = None,
        retries: int = DEFAULT_RETRIES,
    ) -> None:
        """
        Arguments:
            api_key (str, optional): PJM API key. Alternatively, can be set
                in PJM_API_KEY environment variable. Register for an API key
                at https://www.pjm.com/. Methods that read api.pjm.com raise
                ValueError without one.
        """
        super().__init__()
        self.retries = retries
        self.api_key = api_key or os.getenv("PJM_API_KEY")

    def _api_headers(self) -> dict[str, str]:
        """Headers for api.pjm.com. The interconnection queue needs no key, so the key
        is checked here and not when the class is built."""
        if not self.api_key:
            raise ValueError("api_key must be provided or set in PJM_API_KEY env var")
        return {"Ocp-Apim-Subscription-Key": self.api_key}

    @support_date_range(frequency="365D")
    def get_fuel_mix(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get fuel mix for a date or date range  in hourly intervals"""
        # earliest date available appears to be 1/1/2016
        data = {
            "fields": "datetime_beginning_utc,fuel_type,is_renewable,mw",
            "sort": "datetime_beginning_utc",
            "order": "Asc",
        }

        mix_df = self._get_pjm_json(
            "gen_by_fuel",
            start=date,
            end=end,
            params=data,
            interval_duration_min=60,
        )

        mix_df = mix_df.pivot_table(
            index=["Time", "Interval Start", "Interval End"],
            columns="fuel_type",
            values="mw",
            aggfunc="first",
        ).reset_index()

        mix_df.columns.name = None

        return mix_df

    @support_date_range(frequency="30D")
    def get_load(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns load at a previous date at 5 minute intervals.

        Args:
            date: Date to get load for. Must be in last 30 days.

        Returns:
            Load data time series. Columns include Time, Load, and all areas.
            Load columns represent PJM-wide load. Returns data for the following
            areas: AE, AEP, APS, ATSI, BC, COMED, DAYTON, DEOK, DOM, DPL, DUQ,
            EKPC, JC, ME, PE, PEP, PJM MID ATLANTIC REGION, PJM RTO,
            PJM SOUTHERN REGION, PJM WESTERN REGION, PL, PN, PS, RECO.
        """
        # more hourly historical load here: https://dataminer2.pjm.com/feed/hrl_load_metered/definition
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # todo can support a load area
        data = {
            "order": "Asc",
            "sort": "datetime_beginning_utc",
            "isActiveMetadata": "true",
            "fields": "area,datetime_beginning_utc,instantaneous_load",
        }
        load = self._get_pjm_json(
            "inst_load",
            # one minute earlier to hand off by a few seconds seconds
            start=date - pd.Timedelta(minutes=1),
            end=end,
            params=data,
            verbose=verbose,
        )

        # round to nearest minute before the pivot
        # need to round in utc time
        load["Interval Start"] = (
            load["Interval Start"]
            .dt.tz_convert("UTC")
            .dt.round("1min")
            .dt.tz_convert(self.default_timezone)
        )
        load["Time"] = load["Interval Start"]

        # pivot on area
        load = load.pivot_table(
            index=["Time", "Interval Start"],
            columns="area",
            values="instantaneous_load",
            aggfunc="first",
        ).reset_index()

        load["Interval End"] = load["Interval Start"] + pd.Timedelta(minutes=5)

        load.columns.name = None

        # set Load column name to match return column of other ISOs
        load["Load"] = load["PJM RTO"]

        load = utils.move_cols_to_front(
            load,
            ["Time", "Interval Start", "Interval End", "Load"],
        )

        return load

    @support_date_range(frequency=None, default_error="raise")
    def get_load_forecast(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Load forecast made today extending for six days in hourly intervals.

        Today's forecast updates every every half hour on the quarter E.g. 1:15 and 1:45
        """

        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if not utils.is_today(date, tz=self.default_timezone):
            raise NotSupported(
                "Only today's forecast is available through"
                " get_load_forecast. Try get_load_forecast_historical instead.",
            )

        params = {
            "fields": (
                "evaluated_at_datetime_utc,forecast_area,forecast_datetime_beginning_utc,forecast_datetime_ending_utc,forecast_area,forecast_load_mw"
            ),
        }

        filter_timestamp_name = "datetime_beginning"

        data = self._get_pjm_json(
            self.load_forecast_endpoint_name,
            start=None,
            end=end,
            params=params,
            verbose=verbose,
            filter_timestamp_name=filter_timestamp_name,
        )

        return self._handle_load_forecast(data)

    @support_date_range(frequency=None)
    def get_load_forecast_historical(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Historical load forecast in hourly intervals. Historical forecasts include all
        vintages of the forecast but has fewer regions than the current forecast.
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Historical data uses a different endpoint with slightly different fields.
        params = {
            "fields": (
                "evaluated_at_utc,forecast_area,forecast_hour_beginning_utc,forecast_area,forecast_load_mw"
            ),
        }

        filter_timestamp_name = "forecast_hour_beginning"

        if end:
            end = utils._handle_date(end, tz=self.default_timezone) + pd.DateOffset(
                days=1,
            )
        else:
            end = date + pd.DateOffset(days=1)

        data = self._get_pjm_json(
            self.load_forecast_historical_endpoint_name,
            start=date,
            end=end,
            params=params,
            verbose=verbose,
            filter_timestamp_name=filter_timestamp_name,
        )

        return self._handle_load_forecast(data)

    @support_date_range(frequency=None)
    def get_load_forecast_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Load forecast made today extending for 2 hours in 5 minute intervals.
        """

        params = {
            "fields": (
                "evaluated_at_utc,forecast_datetime_beginning_utc,forecast_datetime_ending_utc,forecast_area,forecast_load_mw"
            ),
        }

        filter_timestamp_name = "evaluated_at"

        data = self._get_pjm_json(
            self.load_forecast_5_min_endpoint_name,
            start=date,
            end=end,
            params=params,
            verbose=verbose,
            filter_timestamp_name=filter_timestamp_name,
        )

        return self._handle_load_forecast(data, interval_duration_min=5)

    def _handle_load_forecast(
        self,
        data: pd.DataFrame,
        interval_duration_min: int = 60,
    ) -> pd.DataFrame:
        data = data.rename(
            columns={
                "evaluated_at_utc": "Publish Time",
                "evaluated_at_datetime_utc": "Publish Time",
                "forecast_load_mw": "Load Forecast",
                "forecast_datetime_beginning_utc": "Interval Start",
                "forecast_hour_beginning_utc": "Interval Start",
                "forecast_datetime_ending_utc": "Interval End",
                "forecast_area": "Forecast Area",
            },
        )

        data = data.pivot(
            columns="Forecast Area",
            values="Load Forecast",
            index=["Publish Time", "Interval Start"],
        ).reset_index()

        # Replace & with "" and / with _ in column names
        data.columns = data.columns.str.replace("&", "").str.replace("/", "_")

        data["Publish Time"] = pd.to_datetime(
            data["Publish Time"],
            utc=True,
        ).dt.tz_convert(
            self.default_timezone,
        )

        data["Interval Start"] = pd.to_datetime(
            data["Interval Start"],
            utc=True,
        ).dt.tz_convert(
            self.default_timezone,
        )

        data["Interval End"] = data["Interval Start"] + pd.Timedelta(
            minutes=interval_duration_min,
        )

        if "RTO" in data.columns:
            data["Load Forecast"] = data["RTO"]
        elif "RTO_COMBINED" in data.columns:
            data["Load Forecast"] = data["RTO_COMBINED"]

        data = utils.move_cols_to_front(
            data,
            ["Interval Start", "Interval End", "Publish Time", "Load Forecast"],
        )

        return data.sort_values(["Interval Start", "Publish Time"]).reset_index(
            drop=True,
        )

    def get_pnode_ids(self, include_terminated: bool = False) -> pd.DataFrame:
        """Returns the pnode directory.

        Arguments:
            include_terminated: Include pnodes PJM has retired. Defaults to
                False, which returns only pnodes that are currently active.
                Pass True when labelling historical data, since a node that
                has since been retired still appears in LMPs for the dates it
                was in service.

        Returns:
            pd.DataFrame: One row per pnode id, carrying its most recent
            effective date.
        """
        data = {
            "fields": "effective_date,pnode_id,pnode_name,pnode_subtype,pnode_type\
                ,termination_date,voltage_level,zone",
        }

        if not include_terminated:
            data["termination_date"] = "12/31/9999exact"

        nodes = self._get_pjm_json("pnode", start=None, params=data)

        # PJM publishes one row per effective-date window, so a node that has
        # been revised carries several. Keeping the most recent window per id
        # leaves one row each: a pnode's name never differs across its own
        # windows, so this labels historical data the same as current data.
        # Returned sorted by pnode_id.
        nodes = (
            nodes.sort_values("effective_date", ascending=False)
            .drop_duplicates(
                "pnode_id",
            )
            .sort_values("pnode_id")
            .reset_index(drop=True)
        )

        # NB: this is needed because rt_unverified_fivemin_lmps
        # doesn't have short name
        # so we need to extract it from full name
        # other LMP datasets have but do it this way
        # for consistent logic
        def extract_short_name(row: pd.Series) -> str:
            if row["voltage_level"] is None or pd.isna(row["voltage_level"]):
                return row["pnode_name"]
            else:
                # Find the index where voltage_level starts
                # and extract everything before it
                index = row["pnode_name"].find(row["voltage_level"])
                # if not found, return full name
                if index == -1:
                    return row["pnode_name"]
                return row["pnode_name"][:index].strip()

        nodes["pnode_short_name"] = nodes.apply(extract_short_name, axis=1)

        return nodes

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["today", "historical"],
            Markets.REAL_TIME_HOURLY: ["today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
        },
    )
    @support_date_range(frequency="365D", update_dates=pjm_update_dates)
    def _get_lmp(
        self,
        date: str | pd.Timestamp,
        market: str,
        end: str | pd.Timestamp | None = None,
        locations: str = "hubs",
        location_type: str | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Returns LMP at a previous date.

        Note:
            If start date is prior to the PJM archive date, all data must be
            downloaded before location filtering can be performed due to
            limitations of PJM API. The archive date is 186 days (~6 months)
            before today for the 5 minute real time market and 731 days
            (~2 years) before today for the Hourly Real Time and Day Ahead
            Hourly markets. Node type filter can be performed for Real Time
            Hourly and Day Ahead Hourly markets.

            If location_type is provided, it is filtered after data is
            retrieved for Real Time 5 Minute market regardless of the date.
            This is due to PJM api limitations.

            Returns ``Location Id``, ``Location Name``, ``Location Short Name``.

        Args:
            date: Date to get LMPs for.
            end: End date to get LMPs for.
            market: Supported Markets: REAL_TIME_5_MIN, REAL_TIME_HOURLY,
                DAY_AHEAD_HOURLY.
            locations: List of pnodeid to get LMPs for. Defaults to "hubs".
                Use get_pnode_ids() to get a list of possible pnode ids.
                If "all", will return data from all p nodes (warning: there
                are over 10,000 unique pnodes, so expect millions of rows!).
            location_type: If specified, will only return data for nodes of
                this type. Defaults to None. Possible location types are:
                'ZONE', 'LOAD', 'GEN', 'AGGREGATE', 'INTERFACE', 'EXT',
                'HUB', 'EHV', 'TIE', 'RESIDUAL_METERED_EDC'.
        """

        if locations == "hubs":
            locations = self.hub_node_ids

        params = {}

        if market == Markets.REAL_TIME_5_MIN:
            market_endpoint = "rt_fivemin_hrl_lmps"
            market_type = "rt"
            interval_duration_min = 5
        elif market == Markets.REAL_TIME_HOURLY:
            # TODO implement location type filter
            market_endpoint = "rt_hrl_lmps"
            market_type = "rt"
            interval_duration_min = 60
        elif market == Markets.DAY_AHEAD_HOURLY:
            # TODO implement location type filter
            market_endpoint = "da_hrl_lmps"
            market_type = "da"
            interval_duration_min = 60
        else:
            raise ValueError(
                (
                    "market must be one of REAL_TIME_5_MIN, REAL_TIME_HOURLY,"
                    " DAY_AHEAD_HOURLY"
                ),
            )

        if location_type:
            location_type = location_type.upper()
            if location_type not in self.location_types:
                raise ValueError(
                    f"location_type must be one of {self.location_types}",
                )

            if market == Markets.REAL_TIME_5_MIN:
                warnings.warn(
                    (
                        "When using Real Time 5 Minute market, location_type filter"
                        " will happen after all data is downloaded"
                    ),
                )
            else:
                params["type"] = f"*{location_type}*"

            if locations is not None:
                locations = None

        if date >= _get_pjm_archive_date(market):
            # after archive date, filtering allowed
            params["fields"] = (
                f"congestion_price_{market_type},datetime_beginning_ept,datetime_beginning_utc,equipment,marginal_loss_price_{market_type},pnode_id,pnode_name,row_is_current,system_energy_price_{market_type},total_lmp_{market_type},type,version_nbr,voltage,zone",
            )

            if locations and locations != "ALL":
                params["pnode_id"] = ";".join(map(str, locations))

        elif locations is not None and locations != "ALL":
            warnings.warn(
                (
                    "Querying before archive date, so filtering by location will happen"
                    " after all data is downloaded"
                ),
            )

        # returns on the latest version of the data
        params["row_is_current"] = "TRUE"

        try:
            data = self._get_pjm_json(
                market_endpoint,
                start=date,
                end=end,
                params=params,
                verbose=verbose,
                interval_duration_min=interval_duration_min,
            )
        except NoDataFoundException as e:
            if "No data found" not in str(e):
                raise

            if market_endpoint == "rt_fivemin_hrl_lmps":
                market_endpoint = "rt_unverified_fivemin_lmps"
                params["fields"] = (
                    "congestion_price_rt,datetime_beginning_ept,datetime_beginning_utc,marginal_loss_price_rt,occ_check,pnode_id,pnode_name,ref_caseid_used_multi_interval,total_lmp_rt,type"
                )
                # remove this field because it's not supported in this endpoint
                del params["row_is_current"]

            data = self._get_pjm_json(
                market_endpoint,
                start=date,
                end=end,
                params=params,
                verbose=verbose,
                interval_duration_min=interval_duration_min,
            )

            data["system_energy_price_rt"] = (
                data["total_lmp_rt"]
                - data["congestion_price_rt"]
                - data["marginal_loss_price_rt"]
            )

        # API cannot filter location type for rt 5 min
        data = data.rename(columns={"type": "Location Type"})
        if location_type and market == Markets.REAL_TIME_5_MIN:
            data = data[data["Location Type"] == location_type]

        if locations is not None and locations != "ALL":
            # make sure Location is defined
            data["Location"] = data["pnode_id"]
            data = utils.filter_lmp_locations(
                data,
                map(int, locations),
            )

        data = self._add_pnode_info_to_lmp_data(data)

        data = data.rename(
            columns={
                "pnode_id": "Location Id",
                "pnode_name": "Location Name",
                "pnode_short_name": "Location Short Name",
                f"total_lmp_{market_type}": "LMP",
                f"system_energy_price_{market_type}": "Energy",
                f"congestion_price_{market_type}": "Congestion",
                f"marginal_loss_price_{market_type}": "Loss",
            },
        )
        data["Market"] = market.value

        data = data[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Market",
                "Location Id",
                "Location Name",
                "Location Short Name",
                "Location Type",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ]
        ]

        data = data.sort_values("Interval Start")

        return data

    @lmp_config(
        supports={
            Markets.REAL_TIME_5_MIN: ["today", "historical"],
            Markets.REAL_TIME_HOURLY: ["today", "historical"],
            Markets.DAY_AHEAD_HOURLY: ["today", "historical"],
        },
    )
    def get_lmp(
        self,
        date: str | pd.Timestamp,
        market: str,
        end: str | pd.Timestamp | None = None,
        locations: str = "hubs",
        location_type: str | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Deprecated. Use the per-dataset methods instead:
        :meth:`get_lmp_real_time_5_min`, :meth:`get_lmp_real_time_hourly`,
        :meth:`get_lmp_day_ahead_hourly`.
        """
        warnings.warn(
            "PJM.get_lmp is deprecated; use the per-dataset methods "
            "get_lmp_real_time_5_min, get_lmp_real_time_hourly, or "
            "get_lmp_day_ahead_hourly instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._get_lmp(
            date,
            market=market,
            end=end,
            locations=locations,
            location_type=location_type,
            verbose=verbose,
        )

    def get_lmp_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time 5-minute LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.REAL_TIME_5_MIN,
            end=end,
            locations="ALL",
            verbose=verbose,
        )

    def get_lmp_real_time_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time hourly LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.REAL_TIME_HOURLY,
            end=end,
            locations="ALL",
            verbose=verbose,
        )

    def get_lmp_day_ahead_hourly(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp] | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get day-ahead hourly LMPs for all nodes."""
        return self._get_lmp(
            date,
            market=Markets.DAY_AHEAD_HOURLY,
            end=end,
            locations="ALL",
            verbose=verbose,
        )

    def _add_pnode_info_to_lmp_data(self, data: pd.DataFrame) -> pd.DataFrame:
        """Sets each row's full ``pnode_name`` and its ``pnode_short_name`` from
        the LMP feed's own fields.

        The names used to come from the pnode directory, which lags PJM's
        model: on December 16, 2026 PJM priced 118 new nodes, 116 of which the
        directory didn't list. The feeds give the same names:

        * The day-ahead and verified real-time feeds send the short name in
          ``pnode_name``, plus ``voltage`` and ``equipment``. The full name is
          the short name and the voltage, each padded to 8 characters, then
          the equipment. A node without equipment (hubs, zones, aggregates,
          interfaces and EHV buses) is named by its short name alone. So is
          a node whose ``pnode_name`` is longer than 8 characters: on some
          older days the feed repeats the end of such a name in
          ``equipment``, as in "WILLIAMSPORT - AP" with equipment "P".
        * The unverified real-time and IT SCED feeds send the full name. The
          short name is the full name's first 8 characters when the name has
          a voltage and equipment, and the whole name otherwise.

        Both rules reproduce the directory's full names for all 14,505 nodes
        PJM priced on December 15, 2026.
        """
        names = data["pnode_name"].astype("string")
        if "equipment" in data.columns and "voltage" in data.columns:
            equipment = data["equipment"].astype("string").fillna("")
            voltage = data["voltage"].astype("string").fillna("")
            with_equipment = (equipment != "") & (
                names.str.len() <= PNODE_NAME_FIELD_WIDTH
            )
            data["pnode_short_name"] = names
            data["pnode_name"] = names.where(
                ~with_equipment,
                names.str.ljust(PNODE_NAME_FIELD_WIDTH)
                + voltage.str.ljust(PNODE_NAME_FIELD_WIDTH)
                + equipment,
            )
        else:
            parts = names.str.extract(FULL_PNODE_NAME_WITH_EQUIPMENT)
            data["pnode_short_name"] = parts["short_name"].str.rstrip().fillna(names)
            data["pnode_name"] = names

        data["pnode_name"] = data["pnode_name"].astype(object)
        data["pnode_short_name"] = data["pnode_short_name"].astype(object)
        return data

    @support_date_range(frequency="365D")
    def get_lmp_real_time_unverified_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        locations: str | list | None = "hubs",
        location_type: str | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time unverified 5-minute LMPs for a date range.

        Mirrors the output shape of ``get_lmp(market=REAL_TIME_5_MIN)`` but
        always hits ``rt_unverified_fivemin_lmps`` so callers can pull the
        freshest data (verified is delayed ~25 minutes).
        """
        if locations == "hubs":
            locations = self.hub_node_ids

        params = {
            "fields": (
                "congestion_price_rt,datetime_beginning_ept,"
                "datetime_beginning_utc,marginal_loss_price_rt,occ_check,"
                "pnode_id,pnode_name,ref_caseid_used_multi_interval,"
                "total_lmp_rt,type"
            ),
        }

        if location_type:
            location_type = location_type.upper()
            if location_type not in self.location_types:
                raise ValueError(
                    f"location_type must be one of {self.location_types}",
                )
            warnings.warn(
                (
                    "When using Real Time 5 Minute market, location_type filter"
                    " will happen after all data is downloaded"
                ),
            )
            locations = None

        if locations and locations != "ALL":
            params["pnode_id"] = ";".join(map(str, locations))

        data = self._get_pjm_json(
            "rt_unverified_fivemin_lmps",
            start=date,
            end=end,
            params=params,
            verbose=verbose,
            interval_duration_min=5,
        )

        data["system_energy_price_rt"] = (
            data["total_lmp_rt"]
            - data["congestion_price_rt"]
            - data["marginal_loss_price_rt"]
        )

        data = data.rename(columns={"type": "Location Type"})
        if location_type:
            data = data[data["Location Type"] == location_type]

        if locations is not None and locations != "ALL":
            data["Location"] = data["pnode_id"]
            data = utils.filter_lmp_locations(data, map(int, locations))

        data = self._add_pnode_info_to_lmp_data(data)

        data = data.rename(
            columns={
                "pnode_id": "Location Id",
                "pnode_name": "Location Name",
                "pnode_short_name": "Location Short Name",
                "total_lmp_rt": "LMP",
                "system_energy_price_rt": "Energy",
                "congestion_price_rt": "Congestion",
                "marginal_loss_price_rt": "Loss",
            },
        )
        data["Market"] = Markets.REAL_TIME_5_MIN.value

        return data[
            [
                "Time",
                "Interval Start",
                "Interval End",
                "Market",
                "Location Id",
                "Location Name",
                "Location Short Name",
                "Location Type",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ]
        ].sort_values("Interval Start")

    @support_date_range(frequency="365D")
    def get_lmp_real_time_unverified_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        locations: str | None = None,
        location_type: str | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get real-time unverified hourly LMPs"""

        params = {
            "fields": "datetime_beginning_utc, datetime_beginning_ept, pnode_name, type, total_lmp_rt, congestion_price_rt, marginal_loss_price_rt",
        }
        if location_type:
            location_type = location_type.upper()
            if location_type not in self.location_types:
                raise ValueError(
                    f"location_type must be one of {self.location_types}",
                )
            params["type"] = f"{location_type}"

        data = self._get_pjm_json(
            "rt_unverified_hrl_lmps",
            start=date,
            end=end,
            params=params,
            interval_duration_min=60,
            verbose=verbose,
        )
        data["system_energy_price_rt"] = (
            data["total_lmp_rt"]
            - data["congestion_price_rt"]
            - data["marginal_loss_price_rt"]
        )

        # This feed identifies nodes by name only, without pnode ids.
        if locations == "hubs":
            data = data[data["type"] == "HUB"]
        elif locations == "zones":
            data = data[data["type"] == "ZONE"]
        elif locations is not None and locations != "ALL":
            data = data[data["pnode_name"].isin(locations)]

        df = data.rename(
            columns={
                "pnode_name": "Location",
                "type": "Location Type",
                "total_lmp_rt": "LMP",
                "system_energy_price_rt": "Energy",
                "congestion_price_rt": "Congestion",
                "marginal_loss_price_rt": "Loss",
            },
        )
        df = df.sort_values("Interval Start").reset_index(drop=True)

        return df[
            [
                "Interval Start",
                "Interval End",
                "Location",
                "Location Type",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ]
        ]

    @support_date_range(frequency=None)
    def get_it_sced_lmp_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get 5 minute LMPs from the Integrated Forward Market (IFM)"""

        params = {
            "fields": (
                "case_approval_datetime_utc,datetime_beginning_utc,itsced_lmp,marginal_congestion,marginal_loss,pnode_id,pnode_name"
            ),
        }

        df = self._get_pjm_json(
            "five_min_itsced_lmps",
            start=date,
            end=end,
            params=params,
            verbose=verbose,
            interval_duration_min=5,
        )

        df = self._add_pnode_info_to_lmp_data(df)

        df.columns = df.columns.map(lambda x: x.replace("_", " ").title())

        df = df.rename(
            columns={
                "Case Approval Datetime Utc": "Case Approval Time",
                "Itsced Lmp": "LMP",
                "Pnode Id": "Location Id",
                "Pnode Name": "Location Name",
                "Pnode Short Name": "Location Short Name",
                "Marginal Congestion": "Congestion",
                "Marginal Loss": "Loss",
            },
        )

        # LMP = Energy + Congestion + Loss so Energy = LMP - Congestion - Loss
        df["Energy"] = df["LMP"] - df["Congestion"] - df["Loss"]

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Case Approval Time",
                "Location Id",
                "Location Name",
                "Location Short Name",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ]
        ]

        df["Case Approval Time"] = pd.to_datetime(
            df["Case Approval Time"],
            utc=True,
        ).dt.tz_convert(self.default_timezone)

        return df

    @support_date_range(frequency=None)
    def get_settlements_verified_lmp_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        df = self._get_pjm_json(
            "rt_fivemin_mnt_lmps",
            start=date,
            params={
                "fields": "congestion_price_rt,datetime_beginning_utc,equipment,marginal_loss_price_rt,pnode_id,pnode_name,system_energy_price_rt,total_lmp_rt,type,voltage,zone",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._handle_settlements_verified_lmp_5_min(df)

    def _handle_settlements_verified_lmp_5_min(
        self,
        data: pd.DataFrame,
    ) -> pd.DataFrame:
        rename = {
            "Interval Start": "Interval Start",
            "Interval End": "Interval End",
            "pnode_id": "Location Id",
            "pnode_name": "Location Name",
            "type": "Location Type",
            "voltage": "Voltage",
            "equipment": "Equipment",
            "zone": "Zone",
            "total_lmp_rt": "LMP",
            "system_energy_price_rt": "Energy",
            "congestion_price_rt": "Congestion",
            "marginal_loss_price_rt": "Loss",
        }

        data = data.rename(columns=rename)[rename.values()]

        for col in ["Location Type", "Zone"]:
            data[col] = data[col].astype("category")

        return data.sort_values(["Interval Start", "Location Name"])

    @support_date_range(frequency=None)
    def get_settlements_verified_lmp_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        df = self._get_pjm_json(
            "rt_da_monthly_lmps",
            start=date,
            params={
                "fields": "congestion_price_da,congestion_price_rt,datetime_beginning_utc,equipment,marginal_loss_price_da,marginal_loss_price_rt,pnode_id,pnode_name,system_energy_price_da,system_energy_price_rt,total_lmp_da,total_lmp_rt,type,voltage,zone",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._handle_settlements_verified_lmp_hourly(df)

    def _handle_settlements_verified_lmp_hourly(
        self,
        data: pd.DataFrame,
    ) -> pd.DataFrame:
        rename = {
            "Interval Start": "Interval Start",
            "Interval End": "Interval End",
            "pnode_id": "Location Id",
            "pnode_name": "Location Name",
            "type": "Location Type",
            "voltage": "Voltage",
            "equipment": "Equipment",
            "zone": "Zone",
            "total_lmp_rt": "LMP RT",
            "system_energy_price_rt": "Energy RT",
            "congestion_price_rt": "Congestion RT",
            "marginal_loss_price_rt": "Loss RT",
            "total_lmp_da": "LMP DA",
            "system_energy_price_da": "Energy DA",
            "congestion_price_da": "Congestion DA",
            "marginal_loss_price_da": "Loss DA",
        }

        data = data.rename(columns=rename)[rename.values()]

        for col in ["Location Type", "Zone"]:
            data[col] = data[col].astype("category")

        return data.sort_values(["Interval Start", "Location Name"])

    def _make_api_call(
        self,
        url: str,
        method: str = "GET",
        **kwargs,
    ):
        """Make an API call with timeout, exponential backoff, and retry logic.

        Retries on read timeouts and rate limiting (HTTP 429).
        Connect timeouts raise immediately since the server is likely unreachable.
        """
        retries = 0
        delay = 1
        reason = ""
        while retries <= self.retries:
            try:
                logger.info(f"Requesting {url} with {loggable_request_kwargs(kwargs)}")
                if method == "POST":
                    response = requests.post(url, timeout=REQUEST_TIMEOUT, **kwargs)
                else:
                    response = requests.get(url, timeout=REQUEST_TIMEOUT, **kwargs)

                if response.status_code == 429:
                    reason = "Rate-limited"
                else:
                    response.raise_for_status()
                    return response.json()

            except requests.exceptions.ReadTimeout:
                reason = "Read timeout"

            retries += 1
            if retries > self.retries:
                raise RuntimeError(
                    f"Error: Failed after {self.retries} retries for {url}",
                )

            logger.warning(
                f"Warn: {reason}: waiting {delay} seconds before retry"
                f" {retries}/{self.retries}"
                f" requesting url: {url}",
            )
            time.sleep(delay + random.uniform(0, delay * 0.1))
            delay *= 2

    def _data_miner_page_size(
        self,
        row_count: int | None,
        vary: bool,
        exclude: int | None = None,
    ) -> int:
        if row_count is not None:
            return row_count
        if not vary:
            return DATA_MINER_MAX_ROW_COUNT
        while True:
            size = random.randint(
                DATA_MINER_MIN_RANDOM_ROW_COUNT,
                DATA_MINER_MAX_ROW_COUNT,
            )
            if size != exclude:
                return size

    def _data_miner_page(self, endpoint: str, page_params: dict) -> dict:
        logger.info(f"Retrieving data from {endpoint} with params {page_params}")
        r = self._make_api_call(
            DATA_MINER_URL + endpoint,
            params=page_params,
            headers=self._api_headers(),
        )
        if "errors" in r:
            raise RuntimeError(r["errors"])
        return r

    def _fetch_data_miner_pages(
        self,
        endpoint: str,
        params: dict,
        start_row: int,
        row_count: int | None,
        vary_page_size: bool,
    ) -> pd.DataFrame:
        """Fetch every page of a Data Miner query by explicit ``startRow``.

        Every page must report the same ``totalRows`` and the pages together
        must hold that many rows; otherwise raises DataMinerSnapshotMismatch.
        The exception is a single page with room to spare that holds more rows.
        A varied-size pull that fits in one page has no second page to check
        it against, so it is fetched again with a different size and the two
        copies must match. Each page becomes a DataFrame as it arrives so the
        pull never holds the whole feed as dicts.
        """
        pages: list[pd.DataFrame] = []
        rows_fetched = 0
        total_rows: int | None = None
        next_start_row = start_row
        progress = None

        while True:
            page_params = params | {
                "startRow": next_start_row,
                "rowCount": self._data_miner_page_size(row_count, vary_page_size),
            }
            r = self._data_miner_page(endpoint, page_params)

            if total_rows is None:
                total_rows = r["totalRows"]
                if total_rows == 0:
                    raise NoDataFoundException(f"No data found for {endpoint}")
                if total_rows > page_params["rowCount"]:
                    progress = tqdm.tqdm(total=total_rows, initial=0, unit="rows")
            elif r["totalRows"] != total_rows:
                raise DataMinerSnapshotMismatch(
                    f"{endpoint}: page at startRow={next_start_row} reports "
                    f"{r['totalRows']} total rows, first page reported {total_rows}",
                )

            pages.append(pd.DataFrame(r["items"]))
            rows_fetched += len(r["items"])
            if progress is not None:
                progress.update(len(r["items"]))
            next_start_row += page_params["rowCount"]
            if next_start_row > total_rows:
                break

        if progress is not None:
            progress.close()

        expected_rows = total_rows - start_row + 1
        # Just after a load, totalRows can lag behind the rows. A single page that is
        # not full still holds every row.
        is_whole_page = len(pages) == 1 and rows_fetched < page_params["rowCount"]
        if rows_fetched < expected_rows or (
            rows_fetched > expected_rows and not is_whole_page
        ):
            raise DataMinerSnapshotMismatch(
                f"{endpoint}: pages returned {rows_fetched} rows, "
                f"totalRows says {expected_rows}",
            )

        if vary_page_size and row_count is None and len(pages) == 1:
            check_params = params | {
                "startRow": start_row,
                "rowCount": self._data_miner_page_size(
                    row_count,
                    vary_page_size,
                    exclude=page_params["rowCount"],
                ),
            }
            check = self._data_miner_page(endpoint, check_params)
            if check["totalRows"] != total_rows or not _same_rows(
                pages[0],
                pd.DataFrame(check["items"]),
            ):
                raise DataMinerSnapshotMismatch(
                    f"{endpoint}: a second request for the same page "
                    f"(rowCount={check_params['rowCount']}) returned "
                    f"{check['totalRows']} total rows and "
                    f"{len(check['items'])} rows against {total_rows} and "
                    f"{rows_fetched} on the first",
                )

        return pd.concat(pages, ignore_index=True)

    def _get_pjm_json(
        self,
        endpoint: str,
        start: str | pd.Timestamp,
        params: dict,
        end: str | pd.Timestamp | None = None,
        start_row: int = 1,
        row_count: int | None = None,
        interval_duration_min: float | None = None,
        filter_timestamp_name: str = "datetime_beginning",
        verbose: bool = False,
    ):
        """Query a Data Miner feed and return every row as a DataFrame.

        Data Miner can keep answering a query it has served before with the
        result set it computed at the time, page by page, across the feed's
        later data loads. Pages are therefore requested by explicit ``startRow``
        rather than the API's ``next`` links, a query without a date filter
        (whose parameters would otherwise be identical on every run) draws a
        random page size, and a pull whose pages disagree on ``totalRows`` is
        retried once with new page sizes and then rejected. A window that ends
        about now also draws a random page size, since Data Miner would answer a
        repeat of it from its short-lived query cache.

        ``end`` is exclusive and may fall within a minute, even though Data Miner
        filters to the minute: rows filtered on ``datetime_beginning`` are returned
        up to, and not including, that exact time.
        """
        if start == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        final_params = params.copy()

        if start is not None:
            start = utils._handle_date(start, tz=self.default_timezone)

            if end:
                end = utils._handle_date(end, tz=self.default_timezone)
                # Data Miner reads an end of 12:00 as 12:00:00, so an end within a
                # minute must be rounded up to reach the rows earlier in that minute.
                # Round in UTC, since a local time in the repeated hour is ambiguous.
                last_filter_time = (
                    end.tz_convert("UTC").ceil("min")
                    if filter_timestamp_name == "datetime_beginning"
                    else end
                )
            else:
                end = start + pd.DateOffset(days=1)
                # the end is inclusive, pulls records
                # for next day without below adjustment
                last_filter_time = end - pd.DateOffset(seconds=1)

            # Data Miner reads an EPT wall time in the repeated fall-back hour
            # as standard time, so an EPT filter cannot select the daylight
            # copy of that hour. Filter in UTC wherever the feed allows it.
            if filter_timestamp_name in DATA_MINER_EPT_ONLY_FILTER_FIELDS:
                filter_suffix, filter_start, filter_end = "ept", start, last_filter_time
            else:
                filter_suffix = "utc"
                filter_start = start.tz_convert("UTC")
                filter_end = last_filter_time.tz_convert("UTC")
                # Archived feeds reject a range that spans two calendar years,
                # which a UTC range ending on December 31 Eastern would. Neither
                # end is then near the repeated hour, so filter on Eastern time.
                local_end = last_filter_time.tz_convert(self.default_timezone)
                if (
                    filter_start.year != filter_end.year
                    and start.year == local_end.year
                ):
                    filter_suffix, filter_start, filter_end = "ept", start, local_end
            # Without seconds, a day ending at 23:59 loses the rows in its last minute.
            end_format = (
                "%m/%d/%Y %H:%M:%S"
                if filter_timestamp_name == "datetime_beginning" and filter_end.second
                else "%m/%d/%Y %H:%M"
            )
            final_params[f"{filter_timestamp_name}_{filter_suffix}"] = (
                filter_start.strftime("%m/%d/%Y %H:%M")
                + "to"
                + filter_end.strftime(end_format)
            )

        window_is_live = (
            start is not None
            and end >= pd.Timestamp.now(tz="UTC") - DATA_MINER_LIVE_WINDOW
        )
        for attempt in range(2):
            try:
                df = self._fetch_data_miner_pages(
                    endpoint,
                    final_params,
                    start_row,
                    random.randint(
                        DATA_MINER_MIN_LIVE_ROW_COUNT,
                        DATA_MINER_MAX_ROW_COUNT,
                    )
                    if window_is_live and row_count is None
                    else row_count,
                    vary_page_size=start is None,
                )
                break
            except DataMinerSnapshotMismatch as error:
                if attempt:
                    raise
                logger.warning(f"{error}; retrying the pull with new page sizes")

        if "datetime_beginning_utc" in df.columns:
            df["Interval Start"] = (
                # Some datetimes from the source have milliseconds. Parsing these
                # requires specifying the format.
                pd.to_datetime(df["datetime_beginning_utc"], format="ISO8601")
                .dt.tz_localize(
                    "UTC",
                )
                .dt.tz_convert(self.default_timezone)
            )

            # drop datetime_beginning_utc
            df = df.drop(columns=["datetime_beginning_utc"])

            # PJM API is inclusive of end,
            # so we need to drop where end timestamp is included.
            # Compare in UTC so the other copy of a repeated hour is kept.
            # A filter on publish time does not bound the interval start.
            if end is not None and filter_timestamp_name == "datetime_beginning":
                interval_start_utc = df["Interval Start"].dt.tz_convert("UTC")
                df = df[interval_start_utc < end.tz_convert("UTC")]
                if df.empty:
                    raise NoDataFoundException(
                        f"No data found for {endpoint} before {end}",
                    )

            if "datetime_ending_utc" in df.columns:
                df["Interval End"] = (
                    pd.to_datetime(df["datetime_ending_utc"], format="ISO8601")
                    .dt.tz_localize(
                        "UTC",
                    )
                    .dt.tz_convert(self.default_timezone)
                )

                # drop datetime_ending_utc
                df = df.drop(columns=["datetime_ending_utc"])
            elif interval_duration_min:
                df["Interval End"] = df["Interval Start"] + pd.Timedelta(
                    minutes=interval_duration_min,
                )

        if "Interval Start" in df.columns:
            df["Time"] = df["Interval Start"]

        return df

    def get_raw_interconnection_queue(self, verbose: bool = False) -> BinaryIO:
        url = "https://services.pjm.com/PJMPlanningApi/api/Queue/ExportToXls"
        response = requests.post(
            url,
            headers={
                # unclear if this key changes. obtained from https://www.pjm.com/dist/interconnectionqueues.71b76ed30033b3ff06bd.js
                "api-subscription-key": "E29477D0-70E0-4825-89B0-43F460BF9AB4",
                "Host": "services.pjm.com",
                "Origin": "https://www.pjm.com",
                "Referer": "https://www.pjm.com/",
            },
            timeout=REQUEST_TIMEOUT,
        )
        return utils.get_response_blob(response)

    def get_interconnection_queue(self, verbose: bool = False) -> pd.DataFrame:
        raw_data = self.get_raw_interconnection_queue(verbose)
        queue = pd.read_excel(raw_data)

        queue["Capacity (MW)"] = queue[["MFO", "MW In Service"]].min(axis=1)

        rename = {
            "Project ID": "Queue ID",
            "Name": "Project Name",
            "County": "County",
            "State": "State",
            "Transmission Owner": "Transmission Owner",
            "Submitted Date": "Queue Date",
            "Withdrawal Date": "Withdrawn Date",
            "Withdrawn Remarks": "Withdrawal Comment",
            "Status": "Status",
            "Projected In Service Date": "Proposed Completion Date",
            "Actual In Service Date": "Actual Completion Date",
            "Fuel": "Generation Type",
            "MW Capacity": "Summer Capacity (MW)",
            "MW Energy": "Winter Capacity (MW)",
        }

        extra = [
            "MW In Service",
            "Commercial Name",
            "Initial Study",
            "Feasibility Study",
            "Feasibility Study Status",
            "System Impact Study",
            "System Impact Study Status",
            "Facilities Study",
            "Facilities Study Status",
            "Interim/Interconnection Service/Generation Interconnection Agreement",
            "Interim/Interconnection Service/Generation Interconnection Agreement Status",
            "Wholesale Market Participation Agreement",
            "Construction Service Agreement",
            "Construction Service Agreement Status",
            "Upgrade Construction Service Agreement",
            "Upgrade Construction Service Agreement Status",
            "Backfeed Date",
            "Long-Term Firm Service Start Date",
            "Long-Term Firm Service End Date",
            "Test Energy Date",
        ]

        missing = ["Interconnecting Entity", "Interconnection Location"]

        queue = utils.format_interconnection_df(
            queue,
            rename,
            extra=extra,
            missing=missing,
        )

        return queue

    @support_date_range(frequency=None)
    def get_solar_forecast_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the hourly solar forecast including behind the meter solar forecast.
        From: https://dataminer2.pjm.com/feed/hourly_solar_power_forecast/definition
        Only available in past 30 days

        Args:
            date (str | pd.Timestamp): Start datetime for data
            end (str | pd.Timestamp | None, optional): End datetime for data. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: A DataFrame with the solar forecast data.
        """

        df = self._get_pjm_json(
            "hourly_solar_power_forecast",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "datetime_ending_ept,datetime_ending_utc,evaluated_at_ept,"
                "evaluated_at_utc,solar_forecast_btm_mwh,solar_forecast_mwh",
            },
            end=end,
            filter_timestamp_name="evaluated_at",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_solar_forecast(df)

    @support_date_range(frequency=None)
    def get_solar_forecast_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the 5-min solar forecast including behind the meter solar forecast.
        From: https://dataminer2.pjm.com/feed/five_min_solar_power_forecast/definition
        Only available in past 30 days

        Args:
            date (str | pd.Timestamp): Start datetime for data
            end (str | pd.Timestamp | None, optional): End datetime for data. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: A DataFrame with the solar forecast data.
        """

        df = self._get_pjm_json(
            "five_min_solar_power_forecast",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "datetime_ending_ept,datetime_ending_utc,evaluated_at_ept,"
                "evaluated_at_utc,solar_forecast_btm_mwh,solar_forecast_mwh",
            },
            end=end,
            filter_timestamp_name="evaluated_at",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._parse_solar_forecast(df)

    def _parse_solar_forecast(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "evaluated_at_utc": "Publish Time",
                "solar_forecast_btm_mwh": "Solar Forecast BTM",
                "solar_forecast_mwh": "Solar Forecast",
            },
        )

        df["Publish Time"] = pd.to_datetime(
            df["Publish Time"],
            utc=True,
        ).dt.tz_convert(self.default_timezone)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Solar Forecast BTM",
                "Solar Forecast",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_wind_forecast_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the hourly wind forecast
        From: https://dataminer2.pjm.com/feed/hourly_wind_power_forecast/definition
        Only available in past 30 days

        Args:
            date (str | pd.Timestamp): Start datetime for data
            end (Optional[str  |  pd.Timestamp], optional): End datetime for data. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: A DataFrame with the wind forecast data.
        """

        df = self._get_pjm_json(
            "hourly_wind_power_forecast",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "datetime_ending_ept,datetime_ending_utc,evaluated_at_ept,"
                "evaluated_at_utc,wind_forecast_mwh",
            },
            end=end,
            filter_timestamp_name="evaluated_at",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_wind_forecast(df)

    @support_date_range(frequency=None)
    def get_wind_forecast_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the 5-min wind forecast
        From: https://dataminer2.pjm.com/feed/five_min_wind_power_forecast/definition
        Only available in past 30 days

        Args:
            date (str | pd.Timestamp): Start datetime for data
            end (Optional[str  |  pd.Timestamp], optional): End datetime for data. Defaults to None.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pd.DataFrame: A DataFrame with the wind forecast data.
        """

        df = self._get_pjm_json(
            "five_min_wind_power_forecast",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "datetime_ending_ept,datetime_ending_utc,evaluated_at_ept,"
                "evaluated_at_utc,wind_forecast_mwh",
            },
            end=end,
            filter_timestamp_name="evaluated_at",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._parse_wind_forecast(df)

    def _parse_wind_forecast(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "evaluated_at_utc": "Publish Time",
                "wind_forecast_mwh": "Wind Forecast",
            },
        )

        df["Publish Time"] = pd.to_datetime(
            df["Publish Time"],
            utc=True,
        ).dt.tz_convert(self.default_timezone)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Wind Forecast",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_gen_outages_by_type(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the generation outage data. Publish Time is 06:00 Eastern on
        the forecast execution date; PJM provides that date at midnight.
        From: https://dataminer2.pjm.com/feed/gen_outages_by_type/definition
        """

        df = self._get_pjm_json(
            "gen_outages_by_type",
            start=date,
            params={
                "fields": "forecast_execution_date_ept,forecast_date,"
                "region,planned_outages_mw,maintenance_outages_mw,"
                "forced_outages_mw,total_outages_mw",
            },
            end=end,
            filter_timestamp_name="forecast_execution_date",
            verbose=verbose,
        )

        return self._parse_gen_outages_by_type(df)

    def _parse_gen_outages_by_type(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "forecast_execution_date_ept": "Publish Time",
                "forecast_date": "Interval Start",
                "region": "Region",
                "planned_outages_mw": "Planned Outages MW",
                "maintenance_outages_mw": "Maintenance Outages MW",
                "forced_outages_mw": "Forced Outages MW",
                "total_outages_mw": "Total Outages MW",
            },
        )

        df["Interval Start"] = self.to_local_datetime(df, "Interval Start")
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)
        # Set the local wall-clock time before localizing so DST transition days
        # also publish at 06:00 Eastern, rather than six elapsed hours after midnight.
        df["Publish Time"] = (
            pd.to_datetime(df["Publish Time"]).dt.normalize() + pd.Timedelta(hours=6)
        ).dt.tz_localize(self.default_timezone)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Region",
                "Planned Outages MW",
                "Maintenance Outages MW",
                "Forced Outages MW",
                "Total Outages MW",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    # Can retrieve a max of 365 days at a time.
    @support_date_range(frequency="365D")
    def get_projected_rto_statistics_at_peak(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """RTO-wide projected data for the peak of the day

        https://dataminer2.pjm.com/feed/ops_sum_frcst_peak_rto/definition
        """

        df = self._get_pjm_json(
            endpoint="ops_sum_frcst_peak_rto",
            start=date,
            params={
                "fields": "area,capacity_adjustments,generated_at_ept,"
                "internal_scheduled_capacity,load_forecast,operating_reserve,"
                "projected_peak_datetime_ept,projected_peak_datetime_utc,"
                "scheduled_tie_flow_total,total_scheduled_capacity,"
                "unscheduled_steam_capacity",
            },
            end=end,
            filter_timestamp_name="generated_at",
            verbose=verbose,
        )

        return self._handle_projected_rto_statistics_at_peak(df)

    def _handle_projected_rto_statistics_at_peak(
        self,
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        df["projected_peak_datetime_ept"] = pd.to_datetime(
            df["projected_peak_datetime_ept"],
        ).dt.tz_localize(self.default_timezone)
        df["generated_at_ept"] = pd.to_datetime(df["generated_at_ept"]).dt.tz_localize(
            self.default_timezone,
        )

        df = df.rename(
            columns={
                "projected_peak_datetime_ept": "Projected Peak Time",
                "generated_at_ept": "Publish Time",
                "area": "Area",
                "internal_scheduled_capacity": "Internal Scheduled Capacity",
                "scheduled_tie_flow_total": "Scheduled Tie Flow Total",
                "capacity_adjustments": "Capacity Adjustments",
                "total_scheduled_capacity": "Total Scheduled Capacity",
                "load_forecast": "Load Forecast",
                "operating_reserve": "Operating Reserve",
                "unscheduled_steam_capacity": "Unscheduled Steam Capacity",
            },
        ).drop(columns=["projected_peak_datetime_utc"])

        df["Interval Start"] = df["Projected Peak Time"].dt.floor("D")
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)

        df = utils.move_cols_to_front(
            df,
            ["Interval Start", "Interval End", "Publish Time"],
        )

        return df.sort_values("Publish Time").reset_index(drop=True)

    @support_date_range(frequency="365D")
    def get_projected_area_statistics_at_peak(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Area projected data for the peak of the day

        https://dataminer2.pjm.com/feed/ops_sum_frcst_peak_area/definition
        """

        df = self._get_pjm_json(
            endpoint="ops_sum_frcst_peak_area",
            start=date,
            params={
                "fields": "area,generated_at_ept,internal_scheduled_capacity,"
                "pjm_load_forecast,projected_peak_datetime_ept,"
                "projected_peak_datetime_utc,unscheduled_steam_capacity",
            },
            end=end,
            filter_timestamp_name="generated_at",
            verbose=verbose,
        )

        return self._handle_projected_area_statistics_at_peak(df)

    def _handle_projected_area_statistics_at_peak(
        self,
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        df["projected_peak_datetime_ept"] = pd.to_datetime(
            df["projected_peak_datetime_ept"],
        ).dt.tz_localize(self.default_timezone)

        df["generated_at_ept"] = pd.to_datetime(df["generated_at_ept"]).dt.tz_localize(
            self.default_timezone,
        )

        df = df.rename(
            columns={
                "projected_peak_datetime_ept": "Projected Peak Time",
                "generated_at_ept": "Publish Time",
                "area": "Area",
                "internal_scheduled_capacity": "Internal Scheduled Capacity",
                "pjm_load_forecast": "PJM Load Forecast",
                "unscheduled_steam_capacity": "Unscheduled Steam Capacity",
            },
        ).drop(columns=["projected_peak_datetime_utc"])

        df["Interval Start"] = df["Projected Peak Time"].dt.floor("D")
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)

        df = utils.move_cols_to_front(
            df,
            ["Interval Start", "Interval End", "Publish Time"],
        )

        return df.sort_values("Publish Time").reset_index(drop=True)

    def to_local_datetime(self, df: pd.DataFrame, column_name: str) -> pd.Series:
        return pd.to_datetime(df[column_name]).dt.tz_localize(
            self.default_timezone,
        )

    @support_date_range(frequency=None)
    def get_solar_generation_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the 5 min solar generation data from:
        https://dataminer2.pjm.com/feed/five_min_solar_generation/definition
        Only available in past 30 days.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with 5 minute solar generation data.
        """

        df = self._get_pjm_json(
            "five_min_solar_generation",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "solar_generation_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._parse_solar_generation_5_min(df)

    def _parse_solar_generation_5_min(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "solar_generation_mw": "Solar Generation",
            },
        )

        # Some timestamps are a second or two off the minute, like
        # 2026-12-26 11:00:01 and 2025-03-30 04:34:58.955.
        for column in ["Interval Start", "Interval End"]:
            df[column] = (
                df[column]
                .dt.tz_convert("UTC")
                .dt.round("min")
                .dt.tz_convert(self.default_timezone)
            )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Solar Generation",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_wind_generation_instantaneous(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the instantaneous wind generation data from:
        https://dataminer2.pjm.com/feed/instantaneous_wind_gen/definition
        Only available in past 30 days.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with instantaneous wind generation data
                in 15 second intervals.
        """

        df = self._get_pjm_json(
            "instantaneous_wind_gen",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "wind_generation_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=0.25,
            verbose=verbose,
        )

        return self._parse_wind_generation_instantaneous(df)

    def _parse_wind_generation_instantaneous(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "wind_generation_mw": "Wind Generation",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Wind Generation",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_operational_reserves(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the reserve market quantities in Megawatts from:
        https://dataminer2.pjm.com/feed/operational_reserves/definition
        Only available in past 15 days.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with reserve market quantities
                in 15 second intervals.
        """

        df = self._get_pjm_json(
            "operational_reserves",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "reserve_name,reserve_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=0.25,
            verbose=verbose,
        )

        return self._parse_operational_reserves(df)

    def _parse_operational_reserves(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "reserve_name": "Reserve Name",
                "reserve_mw": "Reserve",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Reserve Name",
                "Reserve",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_transfer_interface_information_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the transfer interface information from:
        https://dataminer2.pjm.com/feed/transfer_interface_infor/definition
        Only available in past 30 days.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with transfer interface information
            in 5 minute intervals.
        """

        df = self._get_pjm_json(
            "transfer_interface_infor",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,name,"
                "actual_flow,warning_level,transfer_limit",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._parse_transfer_interface_information_5_min(df)

    def _parse_transfer_interface_information_5_min(
        self,
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        df = df.rename(
            columns={
                "name": "Interface Name",
                "actual_flow": "Actual Flow",
                "warning_level": "Warning Level",
                "transfer_limit": "Transfer Limit",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Interface Name",
                "Actual Flow",
                "Warning Level",
                "Transfer Limit",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_transmission_limits(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the current transmission limit information from:
        https://dataminer2.pjm.com/feed/transfer_interface_infor/definition
        Only available in past 30 days. Data is published only when constraints
        exist for that five minute interval.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with transmission limit information
            in 5 minute intervals, when data is available.
        """

        df = self._get_pjm_json(
            "transmission_limits",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "constraint_name,constraint_type,contingency,shadow_price",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        return self._parse_transmission_limits(df, date, end)

    def _parse_transmission_limits(
        self,
        df: pd.DataFrame,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        df = df.rename(
            columns={
                "constraint_name": "Constraint Name",
                "constraint_type": "Constraint Type",
                "contingency": "Contingency",
                "shadow_price": "Shadow Price",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Constraint Name",
                "Constraint Type",
                "Contingency",
                "Shadow Price",
            ]
        ]

        # When there are no binding constraints, PJM publishes rows with "Constraint
        # Name" == "none". We do not want to return these rows.
        df = df[df["Constraint Name"] != "none"]

        if df.empty:
            raise NoDataFoundException(
                f"No transmission limits found for {date} to {end}",
            )

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_solar_generation_by_area(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the current solar generation information from:
        https://dataminer2.pjm.com/feed/solar_gen/definition
        Data is published daily around 7am market time.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with solar generation information.
        """

        df = self._get_pjm_json(
            "solar_gen",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "area,solar_generation_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_solar_generation_by_area(df)

    def _parse_solar_generation_by_area(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.pivot_table(
            index=["Time", "Interval Start", "Interval End"],
            columns="area",
            values="solar_generation_mw",
            aggfunc="first",
        ).reset_index()

        # On some days, such as May 22 to July 5, 2019, PJM has no values for OTHER.
        if "OTHER" not in df.columns:
            df["OTHER"] = float("nan")

        df = df[
            [
                "Interval Start",
                "Interval End",
                "MIDATL",
                "OTHER",
                "RFC",
                "RTO",
                "SOUTH",
                "WEST",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_wind_generation_by_area(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ):
        """
        Retrieves the current wind generation information from:
        https://dataminer2.pjm.com/feed/wind_gen/definition
        Data is published daily around 7am market time.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with wind generation information.
        """

        df = self._get_pjm_json(
            "wind_gen",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,"
                "area,wind_generation_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_wind_generation_by_area(df)

    def _parse_wind_generation_by_area(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.pivot_table(
            index=["Time", "Interval Start", "Interval End"],
            columns="area",
            values="wind_generation_mw",
            aggfunc="first",
        ).reset_index()

        # SOUTH and OTHER columns did not exist at the start of the
        # data, but we want them to be present, so make sure they exist.
        cols = ["SOUTH", "OTHER"]
        for col in cols:
            if col not in df.columns:
                df[col] = float("nan")

        df = df[
            [
                "Interval Start",
                "Interval End",
                "MIDATL",
                "OTHER",
                "RFC",
                "RTO",
                "SOUTH",
                "WEST",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_dam_as_market_results(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ):
        """
        Retrieves the day-ahead ancillary service market results from :
        https://dataminer2.pjm.com/feed/da_reserve_market_results/definition
        Data is published daily.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with day-ahead ancillary service
            market results.
        """

        df = self._get_pjm_json(
            "da_reserve_market_results",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,locale,"
                "service,mcp,mcp_capped,as_req_mw,total_mw,as_mw,ss_mw,ircmwt2,"
                "dsr_as_mw,nsr_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_dam_as_market_results(df)

    def _parse_dam_as_market_results(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "locale": "Locale",
                "service": "Service Type",
                "mcp": "Market Clearing Price",
                "mcp_capped": "Market Clearing Price Capped",
                "as_req_mw": "Ancillary Service Required",
                "total_mw": "Total MW",
                "as_mw": "Assigned MW",
                "ss_mw": "Self-Scheduled MW",
                "ircmwt2": "Interface Reserve Capability MW",
                "dsr_as_mw": "Demand Response MW Assigned",
                "nsr_mw": "Non-Synchronized Reserve MW Assigned",
            },
        )

        # Add new Ancillary Service column
        locale_full_name_to_abbreviation = {
            v: k for k, v in self.locale_abbreviated_to_full.items()
        }
        df["Ancillary Service"] = (
            df["Locale"].replace(locale_full_name_to_abbreviation)
            + "-"
            + df["Service Type"]
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Ancillary Service",
                "Locale",
                "Service Type",
                "Market Clearing Price",
                "Market Clearing Price Capped",
                "Ancillary Service Required",
                "Total MW",
                "Assigned MW",
                "Self-Scheduled MW",
                "Interface Reserve Capability MW",
                "Demand Response MW Assigned",
                "Non-Synchronized Reserve MW Assigned",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None, default_error="raise")
    def get_real_time_as_market_results(
        self: "PJM",
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the real-time ancillary service market results from :
        https://dataminer2.pjm.com/feed/reserve_market_results/definition
        This feed ends November 30, 2026. Use get_as_market_results_real_time_5_min()
        for the redesigned market from December 1, 2026.

        Data for the previous day is published daily on business days,
        typically between 11am and 12pm market time.

        Data granularity changed on Sep 1, 2022 so when querying data,
        start and end dates must both be before or both after that date.

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with real-time ancillary service
            market results.
        """

        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if date >= self.REGULATION_PRICES_CUTOVER or (
            end is not None and end > self.REGULATION_PRICES_CUTOVER
        ):
            raise ValueError(
                "Legacy real-time ancillary service market results end at "
                "2026-12-01 00:00 ET (exclusive). "
                "Use get_as_market_results_real_time_5_min() for later intervals.",
            )

        # Make sure start and end are both before or both after Sep 1, 2022
        # when data granularity changes
        cutoff_date = pd.Timestamp(
            self.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ).tz_localize(self.default_timezone)
        if date < cutoff_date:
            if end and end > cutoff_date:
                raise ValueError(
                    f"Both start and end dates must be before {cutoff_date}.",
                )
            interval_duration = 60
        else:
            interval_duration = 5

        df = self._get_pjm_json(
            "reserve_market_results",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,locale,"
                "service,mcp,mcp_capped,reg_ccp,reg_pcp,as_req_mw,total_mw,as_mw,"
                "ss_mw,tier1_mw,ircmwt2,dsr_as_mw,nsr_mw,regd_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=interval_duration,
            verbose=verbose,
        )

        return self._parse_real_time_as_market_results(df)

    @support_date_range(frequency=None)
    def get_as_market_results_real_time_5_min(
        self: "PJM",
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Five-minute PJM real-time ancillary service market results from Dec 1, 2026.

        PJM posts results daily on business days, with separate Regulation Up
        and Regulation Down products. For earlier results use
        get_real_time_as_market_results().
        """
        columns = {
            "locale": "Locale",
            "service": "Service Type",
            "mcp": "Market Clearing Price",
            "mcp_capped": "Market Clearing Price Capped",
            "reg_ccp": "Regulation Capability Clearing Price",
            "reg_mileagecp": "Regulation Mileage Clearing Price",
            "as_req_mw": "Ancillary Service Required",
            "total_mw": "Total MW",
            "as_mw": "Assigned MW",
            "ss_mw": "Self-Scheduled MW",
            "irc_mw": "Interface Reserve Capability MW",
            "dsr_as_mw": "Demand Response MW Assigned",
            "nsr_mw": "Non-Synchronized Reserve MW Assigned",
        }
        df = self._get_pjm_json(
            "ancillary_service_market_results",
            start=date,
            end=end,
            params={"fields": ",".join(["datetime_beginning_utc", *columns])},
            interval_duration_min=5,
            verbose=verbose,
        ).rename(columns=columns)
        df = self._label_as_market_results(df)
        return df[
            ["Interval Start", "Interval End", "Ancillary Service", *columns.values()]
        ].sort_values(["Interval Start", "Ancillary Service"], ignore_index=True)

    def _label_as_market_results(self: "PJM", df: pd.DataFrame) -> pd.DataFrame:
        """Build series labels from the source locale code and the service name."""
        df["Service Type"] = df["Service Type"].replace(
            self.service_type_abbreviated_to_full,
        )
        df["Ancillary Service"] = df["Locale"] + "-" + df["Service Type"]
        df["Locale"] = df["Locale"].replace(self.locale_abbreviated_to_full)
        return df

    def _parse_real_time_as_market_results(
        self: "PJM",
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        df = df.rename(
            columns={
                "locale": "Locale",
                "service": "Service Type",
                "mcp": "Market Clearing Price",
                "mcp_capped": "Market Clearing Price Capped",
                "reg_ccp": "Regulation Capability Clearing Price",
                "reg_pcp": "Regulation Performance Clearing Price",
                "as_req_mw": "Ancillary Service Required",
                "total_mw": "Total MW",
                "as_mw": "Assigned MW",
                "ss_mw": "Self-Scheduled MW",
                "tier1_mw": "Tier 1 MW",
                "ircmwt2": "Interface Reserve Capability MW",
                "dsr_as_mw": "Demand Response MW Assigned",
                "nsr_mw": "Non-Synchronized Reserve MW Assigned",
                "regd_mw": "REGD MW",
            },
        )
        df = self._label_as_market_results(df)

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Ancillary Service",
                "Locale",
                "Service Type",
                "Market Clearing Price",
                "Market Clearing Price Capped",
                "Regulation Capability Clearing Price",
                "Regulation Performance Clearing Price",
                "Ancillary Service Required",
                "Total MW",
                "Assigned MW",
                "Self-Scheduled MW",
                "Tier 1 MW",
                "Interface Reserve Capability MW",
                "Demand Response MW Assigned",
                "Non-Synchronized Reserve MW Assigned",
                "REGD MW",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None, default_error="raise")
    def get_as_market_results_real_time_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ):
        """
        Retrieves hourly real-time ancillary service market results prior to 2022-09-01.

        This method queries historical data before the granularity changed from hourly
        to 5-minute intervals. For data on or after September 1, 2022, use
        get_real_time_as_market_results().

        Arguments:
            date: Start date. Must be between 2013-06-14 and 2022-08-31.
            end: End date. Must be before 2022-09-01.
            verbose: Print verbose output.

        Returns:
            DataFrame with hourly AS market results.
        """

        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        # Validate date range
        start_date = pd.Timestamp(self.AS_MARKET_RESULTS_START_DATE).tz_localize(
            self.default_timezone,
        )
        cutoff_date = pd.Timestamp(
            self.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ).tz_localize(self.default_timezone)

        if date < start_date:
            raise ValueError(f"Date must be on or after {start_date}.")
        if date >= cutoff_date:
            raise ValueError(
                f"Date must be before {cutoff_date}. "
                "Use get_real_time_as_market_results() for later dates.",
            )
        if end is not None and end > cutoff_date:
            raise ValueError(
                f"End must be on or before {cutoff_date}. "
                "Use get_real_time_as_market_results() for later dates.",
            )

        df = self._get_pjm_json(
            "reserve_market_results",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,locale,"
                "service,mcp,mcp_capped,reg_ccp,reg_pcp,as_req_mw,total_mw,as_mw,"
                "ss_mw,tier1_mw,ircmwt2,dsr_as_mw,nsr_mw,regd_mw",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_real_time_as_market_results(df)

    @support_date_range(frequency=None)
    def get_load_metered_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ):
        """
        Retrieves the hourly metered load data from:

        https://dataminer2.pjm.com/feed/hrl_load_metered/definition
        """

        df = self._get_pjm_json(
            "hrl_load_metered",
            start=date,
            params={
                "fields": "datetime_beginning_ept,datetime_beginning_utc,is_verified,load_area,mkt_region,mw,nerc_region,zone",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )

        return self._parse_load_metered_hourly(df)

    def _parse_load_metered_hourly(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "load_area": "Load Area",
                "mkt_region": "Mkt Region",
                "mw": "MW",
                "nerc_region": "NERC Region",
                "zone": "Zone",
                "is_verified": "Is Verified",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "NERC Region",
                "Mkt Region",
                "Zone",
                "Load Area",
                "MW",
                "Is Verified",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_forecasted_generation_outages(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ):
        """
        Retrieves the forecasted generation outages for the next 90 days from:

        https://dataminer2.pjm.com/feed/frcstd_gen_outages/definition
        """

        df = self._get_pjm_json(
            "frcstd_gen_outages",
            start=date,
            params={
                "fields": "forecast_execution_date_ept,forecast_date,forecast_gen_outage_mw_rto,forecast_gen_outage_mw_west,forecast_gen_outage_mw_other",
            },
            end=end,
            filter_timestamp_name="forecast_execution_date",
            interval_duration_min=1440,
            verbose=verbose,
        )

        return self._parse_forecasted_generation_outages(df)

    def _parse_forecasted_generation_outages(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.rename(
            columns={
                "forecast_execution_date_ept": "Publish Time",
                "forecast_date": "Interval Start",
                "forecast_gen_outage_mw_rto": "RTO MW",
                "forecast_gen_outage_mw_west": "West MW",
                "forecast_gen_outage_mw_other": "Other MW",
            },
        )

        df["Interval Start"] = self.to_local_datetime(df, "Interval Start")
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)
        df["Publish Time"] = self.to_local_datetime(df, "Publish Time")

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "RTO MW",
                "West MW",
                "Other MW",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    @support_date_range(frequency=None)
    def get_marginal_value_real_time_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the marginal value data from:
        https://dataminer2.pjm.com/feed/rt_marginal_value/definition
        """
        df = self._get_pjm_json(
            "rt_marginal_value",
            start=date,
            params={
                "fields": "datetime_beginning_utc, datetime_ending_utc, monitored_facility, contingency_facility, transmission_constraint_penalty_factor, limit_control_percentage, shadow_price",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "monitored_facility": "Monitored Facility",
                "contingency_facility": "Contingency Facility",
                "transmission_constraint_penalty_factor": "Transmission Constraint Penalty Factor",
                "limit_control_percentage": "Limit Control Percentage",
                "shadow_price": "Shadow Price",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Monitored Facility",
                "Contingency Facility",
                "Transmission Constraint Penalty Factor",
                "Limit Control Percentage",
                "Shadow Price",
            ]
        ]
        return df

    @support_date_range(frequency=None)
    def get_marginal_value_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the marginal value data from:
        https://dataminer2.pjm.com/feed/da_marginal_value/definition
        """
        df = self._get_pjm_json(
            "da_marginal_value",
            start=date,
            params={
                "fields": "datetime_beginning_utc, datetime_ending_utc, monitored_facility, contingency_facility, shadow_price",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "monitored_facility": "Monitored Facility",
                "contingency_facility": "Contingency Facility",
                "shadow_price": "Shadow Price",
            },
        )
        df = df[
            [
                "Interval Start",
                "Interval End",
                "Monitored Facility",
                "Contingency Facility",
                "Shadow Price",
            ]
        ]
        return df

    @support_date_range(frequency=None)
    def get_transmission_constraints_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the transmission constraints data from:
        https://dataminer2.pjm.com/feed/da_transconstraints/definition
        """
        df = self._get_pjm_json(
            "da_transconstraints",
            start=date,
            params={
                "fields": "datetime_beginning_utc,datetime_ending_utc,duration, day_ahead_congestion_event, monitored_facility, contingency_facility",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "duration": "Duration",
                "day_ahead_congestion_event": "Day Ahead Congestion Event",
                "monitored_facility": "Monitored Facility",
                "contingency_facility": "Contingency Facility",
            },
        )
        df = df[
            [
                "Interval Start",
                "Interval End",
                "Duration",
                "Day Ahead Congestion Event",
                "Monitored Facility",
                "Contingency Facility",
            ]
        ]
        return df

    @support_date_range(frequency=None)
    def get_day_ahead_demand_bids(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the day ahead demand bids data from:
        https://dataminer2.pjm.com/feed/hrl_dmd_bids/definition
        """

        df = self._get_pjm_json(
            "hrl_dmd_bids",
            start=date,
            params={
                "fields": "area,datetime_beginning_utc,hrly_da_demand_bid",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=60,
            verbose=verbose,
        ).rename(
            columns={
                "hrly_da_demand_bid": "Demand Bid",
                "area": "Area",
            },
        )

        df = df[["Interval Start", "Interval End", "Area", "Demand Bid"]].sort_values(
            ["Interval Start", "Area"],
        )

        return df

    @support_date_range(frequency=None)
    def get_area_control_error(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the area control error data from:
        https://dataminer2.pjm.com/feed/area_control_error/definition
        """

        df = self._get_pjm_json(
            "area_control_error",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,ace_mw",
            },
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "ace_mw": "Area Control Error",
            },
        )
        return df[["Time", "Area Control Error"]]

    @support_date_range(frequency=None)
    def get_dispatched_reserves_prelim(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the dispatched reserves preliminary data from:
        https://dataminer2.pjm.com/feed/dispatched_reserves/definition
        """

        df = self._get_pjm_json(
            "dispatched_reserves",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,area,reserve_type,reserve_quantity,reserve_requirement,reliability_requirement,extended_requirement,mw_adjustment,market_clearing_price,shortage_indicator",
            },
            interval_duration_min=5,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "area": "Area",
                "reserve_type": "Reserve Type",
                "reserve_quantity": "Reserve Quantity",
                "reserve_requirement": "Reserve Requirement",
                "reliability_requirement": "Reliability Requirement",
                "extended_requirement": "Extended Requirement",
                "mw_adjustment": "MW Adjustment",
                "market_clearing_price": "Market Clearing Price",
                "shortage_indicator": "Shortage Indicator",
            },
        )

        df["Area"] = df["Area"].str.replace("Mid-Atlantic/Dominion", "MAD")
        df["Ancillary Service"] = df["Area"] + "-" + df["Reserve Type"]

        df = df.replace({"Area": self.locale_abbreviated_to_full})

        return df[
            [
                "Interval Start",
                "Interval End",
                "Ancillary Service",
                "Area",
                "Reserve Type",
                "Reserve Quantity",
                "Reserve Requirement",
                "Reliability Requirement",
                "Extended Requirement",
                "MW Adjustment",
                "Market Clearing Price",
                "Shortage Indicator",
            ]
        ]

    @support_date_range(frequency=None)
    def get_dispatched_reserves_verified(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the dispatched reserves verified data from:
        https://dataminer2.pjm.com/feed/rt_dispatch_reserves/definition
        """

        df = self._get_pjm_json(
            "rt_dispatch_reserves",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,area,reserve_type,total_reserve_mw,reserve_reqmt_mw,reliability_reqmt_mw,extended_reqmt_mw,additional_extended_reqmt_mw,deficit_mw",
            },
            interval_duration_min=5,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "area": "Area",
                "reserve_type": "Reserve Type",
                "total_reserve_mw": "Total Reserve",
                "reserve_reqmt_mw": "Reserve Requirement",
                "reliability_reqmt_mw": "Reliability Requirement",
                "extended_reqmt_mw": "Extended Requirement",
                "additional_extended_reqmt_mw": "Additional Extended Requirement",
                "deficit_mw": "Deficit",
            },
        )
        full_name_to_abbreviation = {
            v: k for k, v in self.locale_abbreviated_to_full.items()
        }
        df["Ancillary Service"] = (
            df["Area"].replace(full_name_to_abbreviation) + "-" + df["Reserve Type"]
        )

        return df[
            [
                "Interval Start",
                "Interval End",
                "Ancillary Service",
                "Area",
                "Reserve Type",
                "Total Reserve",
                "Reserve Requirement",
                "Reliability Requirement",
                "Extended Requirement",
                "Additional Extended Requirement",
                "Deficit",
            ]
        ]

    @support_date_range(frequency=None)
    def get_regulation_market_monthly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the PJM Regulation Market Monthly data from:
        https://dataminer2.pjm.com/feed/reg_market_results/definition
        """

        df = self._get_pjm_json(
            "reg_market_results",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,rega_procure,regd_procure,rega_ssmw,regd_ssmw,requirement,total_mw,deficiency,rto_perfscore,rega_mileage,regd_mileage,rega_hourly,regd_hourly,is_approved,modified_datetime_utc",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        has_30_minute_intervals = (
            df["Interval Start"] >= self.REGULATION_MARKET_30_MINUTE_START
        )
        df["Interval End"] = df["Interval Start"] + has_30_minute_intervals.map(
            {True: pd.Timedelta(minutes=30), False: pd.Timedelta(minutes=60)},
        )
        df = df.rename(
            columns={
                "datetime_beginning_utc": "Interval Start",
                "rega_procure": "RegA Procure",
                "regd_procure": "RegD Procure",
                "rega_ssmw": "RegA SSMW",
                "regd_ssmw": "RegD SSMW",
                "requirement": "Requirement",
                "total_mw": "Total MW",
                "deficiency": "Deficiency",
                "rto_perfscore": "RTO Perfscore",
                "rega_mileage": "RegA Mileage",
                "regd_mileage": "RegD Mileage",
                "rega_hourly": "RegA Hourly",
                "regd_hourly": "RegD Hourly",
                "is_approved": "Is Approved",
                "modified_datetime_utc": "Modified Datetime UTC",
            },
        )

        df = df.astype(
            {
                "RegD SSMW": float,
                "RegA SSMW": float,
                "RegD Procure": float,
                "RegA Procure": float,
                "Total MW": float,
                "Deficiency": float,
                "RTO Perfscore": float,
                "RegA Mileage": float,
                "RegD Mileage": float,
                "RegA Hourly": float,
                "RegD Hourly": float,
                "Is Approved": int,
            },
        )

        df["Modified Datetime UTC"] = pd.to_datetime(
            df["Modified Datetime UTC"],
            utc=True,
        )

        return df[
            [
                "Interval Start",
                "Interval End",
                "Requirement",
                "RegD SSMW",
                "RegA SSMW",
                "RegD Procure",
                "RegA Procure",
                "Total MW",
                "Deficiency",
                "RTO Perfscore",
                "RegA Mileage",
                "RegD Mileage",
                "RegA Hourly",
                "RegD Hourly",
                "Is Approved",
                "Modified Datetime UTC",
            ]
        ]

    @support_date_range(frequency=None, default_error="raise")
    def get_regulation_prices_5_min(
        self: "PJM",
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieve five-minute regulation prices before December 1, 2026 (PJM time).
        For later intervals use get_regulation_prices_real_time_5_min().

        https://api.pjm.com/api/v1/reg_prices
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if date >= self.REGULATION_PRICES_CUTOVER or (
            end is not None and end > self.REGULATION_PRICES_CUTOVER
        ):
            raise ValueError(
                "Legacy regulation prices end at 2026-12-01 00:00 ET (exclusive). "
                "Use get_regulation_prices_real_time_5_min() for later intervals.",
            )

        params = {
            "fields": (
                "datetime_beginning_utc,area,reserve_quantity,reserve_requirement,market_clearing_price,market_capped_clearing_price,capability_clearing_price,performance_clearing_price"
            ),
        }

        df = self._get_pjm_json(
            "reg_prices",
            start=date,
            end=end,
            params=params,
            verbose=verbose,
            interval_duration_min=5,
        )

        df = df.rename(
            columns={
                "area": "Area",
                "reserve_quantity": "Regulation Quantity",
                "reserve_requirement": "Regulation Requirement",
                "market_clearing_price": "Market Clearing Price",
                "market_capped_clearing_price": "Market Capped Clearing Price",
                "capability_clearing_price": "Capability Clearing Price",
                "performance_clearing_price": "Performance Clearing Price",
            },
        )

        return df[
            [
                "Interval Start",
                "Interval End",
                "Area",
                "Regulation Quantity",
                "Regulation Requirement",
                "Market Clearing Price",
                "Market Capped Clearing Price",
                "Capability Clearing Price",
                "Performance Clearing Price",
            ]
        ]

    @support_date_range(frequency=None)
    def get_regulation_prices_real_time_5_min(
        self,
        date: str | pd.Timestamp | tuple[pd.Timestamp, pd.Timestamp],
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """Get preliminary five-minute Regulation Up and Down prices and quantities.

        PJM began publishing this feed on December 1, 2026 and retains 30 days.
        Source: https://dataminer2.pjm.com/feed/regulation_prices/definition
        """
        columns = {
            "area": "Area",
            "regulation_type": "Regulation Type",
            "reg_totalmw": "Total Regulation MW",
            "reg_requirement": "Regulation Requirement",
            "reg_mcp": "Regulation Market Clearing Price",
            "reg_mcp_capped": "Regulation Market Capped Clearing Price",
            "reg_ccp": "Regulation Capability Clearing Price",
            "reg_mileagecp": "Regulation Mileage Clearing Price",
        }
        df = self._get_pjm_json(
            "regulation_prices",
            start=date,
            end=end,
            params={"fields": ",".join(["datetime_beginning_utc", *columns])},
            interval_duration_min=5,
            verbose=verbose,
        )
        return df.rename(columns=columns)[
            ["Interval Start", "Interval End", *columns.values()]
        ].sort_values(["Interval Start", "Area", "Regulation Type"], ignore_index=True)

    @support_date_range(frequency=None)
    def get_tie_flows_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the PJM Tie Flows 5 Minute data from:
        https://dataminer2.pjm.com/feed/tie_flows/definition
        """

        df = self._get_pjm_json(
            "five_min_tie_flows",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,tie_flow_name, actual_mw, scheduled_mw",
            },
            interval_duration_min=5,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "tie_flow_name": "Tie Flow Name",
                "actual_mw": "Actual",
                "scheduled_mw": "Scheduled",
            },
        )

        # NB: The data has an extra second on each timestamp like 2025-05-20 12:00:01,
        # so we need to floor to the minute. The flooring needs to be done on UTC
        # timestamps to avoid DST transition issues
        df["Interval Start"] = (
            pd.to_datetime(df["Interval Start"], utc=True)
            .dt.floor("min")
            .dt.tz_convert(self.default_timezone)
        )
        df["Interval End"] = (
            pd.to_datetime(df["Interval End"], utc=True)
            .dt.floor("min")
            .dt.tz_convert(self.default_timezone)
        )

        return df[
            ["Interval Start", "Interval End", "Tie Flow Name", "Actual", "Scheduled"]
        ]

    @support_date_range(frequency=None)
    def get_instantaneous_dispatch_rates(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the instantaneous dispatch rate data from:
        https://dataminer2.pjm.com/feed/inst_dispatch_rate/definition
        """

        df = self._get_pjm_json(
            "inst_dispatch_rates",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,dispatch_rate,zone",
            },
            interval_duration_min=0.25,
            verbose=verbose,
        )

        df = df.rename(
            columns={"zone": "Zone", "dispatch_rate": "Instantaneous Dispatch Rate"},
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Zone",
                    "Instantaneous Dispatch Rate",
                ]
            ]
            .sort_values(
                "Interval Start",
            )
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_hourly_net_exports_by_state(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the hourly net exports by state data from:
        https://dataminer2.pjm.com/feed/state_net_interchange/definition
        """

        df = self._get_pjm_json(
            "state_net_interchange",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,state,net_interchange",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "state": "State",
                "net_interchange": "Net Interchange",
            },
        )
        return df[["Interval Start", "Interval End", "State", "Net Interchange"]]

    @support_date_range(frequency=None)
    def get_hourly_transfer_limits_and_flows(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the hourly transfer limits and flows data from:
        https://dataminer2.pjm.com/feed/transfer_limits_and_flows/definition
        """

        df = self._get_pjm_json(
            "transfer_limits_and_flows",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,datetime_ending_utc,transfer_limit_area,transfers,transfer_limit",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "transfer_limit_area": "Transfer Limit Area",
                "transfers": "Average Transfers",
                "transfer_limit": "Average Transfer Limit",
            },
        )
        return df[
            [
                "Interval Start",
                "Interval End",
                "Transfer Limit Area",
                "Average Transfers",
                "Average Transfer Limit",
            ]
        ]

    @support_date_range(frequency=None)
    def get_actual_and_scheduled_interchange_summary(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the actual and scheduled interchange summary data from:
        https://dataminer2.pjm.com/feed/actual_and_scheduled_interchange_summary/definition
        """

        df = self._get_pjm_json(
            "act_sch_interchange",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,datetime_ending_utc,tie_line,actual_flow,sched_flow,inadv_flow",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "tie_line": "Tie Line",
                "actual_flow": "Actual Flow",
                "sched_flow": "Scheduled Flow",
                "inadv_flow": "Inadvertent Flow",
            },
        )
        return df[
            [
                "Interval Start",
                "Interval End",
                "Tie Line",
                "Actual Flow",
                "Scheduled Flow",
                "Inadvertent Flow",
            ]
        ]

    @support_date_range(frequency=None)
    def get_scheduled_interchange_real_time(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the scheduled interchange real time data from:
        https://dataminer2.pjm.com/feed/rt_scheduled_interchange/definition
        """

        df = self._get_pjm_json(
            "rt_scheduled_interchange",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,datetime_ending_utc,tie_line, hrly_net_tie_sched",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "tie_line": "Tie Line",
                "hrly_net_tie_sched": "Hourly Net Tie Schedule",
            },
        ).sort_values("Interval Start")
        return df[
            ["Interval Start", "Interval End", "Tie Line", "Hourly Net Tie Schedule"]
        ]

    @support_date_range(frequency=None)
    def get_interface_flows_and_limits_day_ahead(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the interface flows and limit day ahead data from:
        https://dataminer2.pjm.com/feed/da_interface_flows_and_limits/definition
        """

        df = self._get_pjm_json(
            "da_interface_flows_and_limits",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,interface_limit_name,flow_mw,limit_mw",
            },
            interval_duration_min=60,
            verbose=verbose,
        )
        df = df.rename(
            columns={
                "interface_limit_name": "Interface Limit Name",
                "flow_mw": "Flow",
                "limit_mw": "Limit",
            },
        )
        return df[
            ["Interval Start", "Interval End", "Interface Limit Name", "Flow", "Limit"]
        ]

    @support_date_range(frequency=None)
    def get_projected_peak_tie_flow(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the projected peak tie flow data from:
        https://dataminer2.pjm.com/feed/ops_sum_prjctd_tie_flow/definition
        """

        df = self._get_pjm_json(
            "ops_sum_prjctd_tie_flow",
            start=date,
            end=end,
            params={
                "fields": "projected_peak_datetime_utc,generated_at_ept,interface,scheduled_tie_flow",
            },
            interval_duration_min=60,
            verbose=verbose,
            filter_timestamp_name="generated_at",
        )

        df["Publish Time"] = pd.to_datetime(df["generated_at_ept"]).dt.tz_localize(
            self.default_timezone,
        )

        df["Projected Peak Time"] = (
            pd.to_datetime(
                df["projected_peak_datetime_utc"],
                format="ISO8601",
            )
            .dt.tz_localize("UTC")
            .dt.tz_convert(self.default_timezone)
        )

        df["Interval Start"] = df["Projected Peak Time"].dt.floor("D")
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)
        df = df.rename(
            columns={
                "interface": "Interface",
                "scheduled_tie_flow": "Scheduled Tie Flow",
            },
        )
        return df[
            [
                "Interval Start",
                "Interval End",
                "Publish Time",
                "Projected Peak Time",
                "Interface",
                "Scheduled Tie Flow",
            ]
        ]

    @support_date_range(frequency=None)
    def get_actual_operational_statistics(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the actual operational statistics data from:
        https://dataminer2.pjm.com/feed/ops_sum_prev_period/definition
        """

        df = self._get_pjm_json(
            "ops_sum_prev_period",
            start=date,
            end=end,
            params={
                "fields": "datetime_beginning_utc,datetime_ending_utc,generated_at_ept,area,area_load_forecast,actual_load,dispatch_rate",
            },
            filter_timestamp_name="generated_at",
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "generated_at_ept": "Publish Time",
                "area": "Area",
                "area_load_forecast": "Area Load Forecast",
                "actual_load": "Actual Load",
                "dispatch_rate": "Dispatch Rate",
            },
        )
        df["Publish Time"] = pd.to_datetime(df["Publish Time"]).dt.tz_localize(
            self.default_timezone,
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "Area",
                    "Area Load Forecast",
                    "Actual Load",
                    "Dispatch Rate",
                ]
            ]
            .sort_values(["Interval Start", "Area"])
            .reset_index(drop=True)
        )

    def _filter_active_records(
        self,
        df: pd.DataFrame,
        as_of: pd.Timestamp | None,
    ) -> pd.DataFrame:
        """Filter out records that are terminated before the given date"""
        df["Effective Date"] = pd.to_datetime(
            df["Effective Date"],
            errors="coerce",
        ).dt.tz_localize(
            self.default_timezone,
        )

        df["Termination Date"] = df["Termination Date"].replace(
            "9999-12-31T00:00:00",
            None,
        )
        df["Termination Date"] = pd.to_datetime(
            df["Termination Date"],
            errors="coerce",
        ).dt.tz_localize(
            self.default_timezone,
        )

        if as_of is None:
            return df

        return df[(df["Termination Date"].isna()) | (df["Termination Date"] > as_of)]

    def get_pricing_nodes(
        self,
        as_of: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the pricing nodes data from:
        https://dataminer2.pjm.com/feed/pnode/definition
        """
        if as_of == "now":
            return self.get_pricing_nodes(
                as_of=pd.Timestamp.now(tz=self.default_timezone),
            )
        as_of = utils._handle_date(as_of, tz=self.default_timezone)

        df = self._get_pjm_json(
            "pnode",
            start=None,
            end=None,
            params={
                "fields": "pnode_id,pnode_name,pnode_type,pnode_subtype,zone,voltage_level,effective_date,termination_date",
            },
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "pnode_id": "Pricing Node ID",
                "pnode_name": "Pricing Node Name",
                "pnode_type": "Pricing Node Type",
                "pnode_subtype": "Pricing Node SubType",
                "zone": "Zone",
                "voltage_level": "Voltage Level",
                "effective_date": "Effective Date",
                "termination_date": "Termination Date",
            },
        )

        df = self._filter_active_records(df, as_of)

        return (
            df[
                [
                    "Pricing Node ID",
                    "Pricing Node Name",
                    "Pricing Node Type",
                    "Pricing Node SubType",
                    "Zone",
                    "Voltage Level",
                    "Effective Date",
                    "Termination Date",
                ]
            ]
            .sort_values(["Effective Date", "Pricing Node Name"])
            .reset_index(drop=True)
        )

    def get_reserve_subzone_resources(
        self,
        as_of: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the reserve subzone resources data from:
        https://dataminer2.pjm.com/feed/sync_pri_reserves_resources_list/definition
        """
        if as_of == "now":
            return self.get_reserve_subzone_resources(
                as_of=pd.Timestamp.now(tz=self.default_timezone),
                verbose=verbose,
            )
        as_of = utils._handle_date(as_of, tz=self.default_timezone)

        df = self._get_pjm_json(
            "sync_pri_reserves_resources_list",
            start=None,
            params={
                "fields": "effective_date,terminate_date,subzone,resource_id,resource_name,resource_type,zone",
            },
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "effective_date": "Effective Date",
                "terminate_date": "Termination Date",
                "subzone": "Subzone",
                "resource_id": "Resource ID",
                "resource_name": "Resource Name",
                "resource_type": "Resource Type",
                "zone": "Zone",
            },
        )

        df = self._filter_active_records(df, as_of)

        return (
            df[
                [
                    "Resource ID",
                    "Resource Name",
                    "Resource Type",
                    "Zone",
                    "Subzone",
                    "Effective Date",
                    "Termination Date",
                ]
            ]
            .sort_values("Effective Date")
            .reset_index(drop=True)
        )

    def get_reserve_subzone_buses(
        self,
        as_of: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the reserve subzone buses data from:
        https://dataminer2.pjm.com/feed/sync_pri_reserves_buses_list/definition
        """
        if as_of == "now":
            return self.get_reserve_subzone_buses(
                as_of=pd.Timestamp.now(tz=self.default_timezone),
                verbose=verbose,
            )
        as_of = utils._handle_date(as_of, tz=self.default_timezone)

        df = self._get_pjm_json(
            "sync_pri_reserves_buses_list",
            start=None,
            params={
                "fields": "effective_date,terminate_date,subzone,pnode_id,pnode_name,pnode_type",
            },
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "effective_date": "Effective Date",
                "terminate_date": "Termination Date",
                "subzone": "Subzone",
                "pnode_id": "Pricing Node ID",
                "pnode_name": "Pricing Node Name",
                "pnode_type": "Pricing Node Type",
            },
        )

        df = self._filter_active_records(df, as_of)
        return (
            df[
                [
                    "Pricing Node ID",
                    "Pricing Node Name",
                    "Pricing Node Type",
                    "Subzone",
                    "Effective Date",
                    "Termination Date",
                ]
            ]
            .sort_values(["Effective Date", "Pricing Node Name"])
            .reset_index(drop=True)
        )

    def get_weight_average_aggregation_definition(
        self,
        as_of: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the weight average aggregation definition data from:
        https://dataminer2.pjm.com/feed/agg_definitions/definition
        """
        if as_of == "now":
            return self.get_weight_average_aggregation_definition(
                as_of=pd.Timestamp.now(tz=self.default_timezone),
                verbose=verbose,
            )
        as_of = utils._handle_date(as_of, tz=self.default_timezone)

        df = self._get_pjm_json(
            "agg_definitions",
            start=None,
            end=None,
            params={
                "fields": "effective_date_ept,terminate_date_ept,agg_pnode_id,agg_pnode_name,bus_pnode_id,bus_pnode_name,bus_pnode_factor",
            },
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "effective_date_ept": "Effective Date",
                "terminate_date_ept": "Termination Date",
                "agg_pnode_id": "Aggregate Node ID",
                "agg_pnode_name": "Aggregate Node Name",
                "bus_pnode_id": "Bus Node ID",
                "bus_pnode_name": "Bus Node Name",
                "bus_pnode_factor": "Bus Node Factor",
            },
        )

        df = self._filter_active_records(df, as_of)

        return (
            df[
                [
                    "Aggregate Node ID",
                    "Aggregate Node Name",
                    "Bus Node ID",
                    "Bus Node Name",
                    "Bus Node Factor",
                    "Effective Date",
                    "Termination Date",
                ]
            ]
            .sort_values(["Effective Date", "Aggregate Node Name"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_generation_capacity_daily(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the daily generation capacity data from:
        https://dataminer2.pjm.com/feed/day_gen_capacity/definition
        """

        df = self._get_pjm_json(
            "day_gen_capacity",
            start=date,
            end=end,
            params={
                "fields": "bid_datetime_beginning_ept,bid_datetime_beginning_utc,eco_max,emerg_max,total_committed",
            },
            filter_timestamp_name="bid_datetime_beginning",
            verbose=verbose,
        )

        df["Interval Start"] = (
            pd.to_datetime(df["bid_datetime_beginning_utc"], format="ISO8601")
            .dt.tz_localize("UTC")
            .dt.tz_convert(self.default_timezone)
        )
        df["Interval End"] = df["Interval Start"] + pd.Timedelta(hours=1)

        # Data Miner includes the hour that starts at end
        if end is not None:
            df = df[df["Interval Start"] < end]
            if df.empty:
                raise NoDataFoundException(f"No data found between {date} and {end}")

        df = df.rename(
            columns={
                "eco_max": "Economic Max MW",
                "emerg_max": "Emergency Max MW",
                "total_committed": "Total Committed MW",
            },
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Economic Max MW",
                    "Emergency Max MW",
                    "Total Committed MW",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_cleared_virtuals_daily(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the daily cleared virtual transactions data from:
        https://dataminer2.pjm.com/feed/day_inc_dec_utc/definition
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if end is None:
            end = date + pd.DateOffset(days=1)
            end = end - pd.DateOffset(seconds=1)

        # NOTE: Need to do this manually since the timestamp_filter_name is not supported by _get_pjm_json
        params = {
            "fields": "day_ahead_market_date,dec_mw,inc_mw,utc_mw",
            "day_ahead_market_date": (
                date.strftime("%Y-%m-%dT%H:%M:%S.0000000")
                + " to "
                + end.strftime("%Y-%m-%dT%H:%M:%S.0000000")
            ),
            "startRow": 1,
            "rowCount": 50000,
        }

        r = self._get_json(
            "https://api.pjm.com/api/v1/day_inc_dec_utc",
            verbose=verbose,
            retries=self.retries,
            params=params,
            headers=self._api_headers(),
        )

        if "errors" in r:
            raise RuntimeError(r["errors"])

        if r["totalRows"] == 0:
            raise NoDataFoundException("No data found for day_inc_dec_utc")

        df = pd.DataFrame(r["items"])

        df["Interval Start"] = pd.to_datetime(
            df["day_ahead_market_date"],
        ).dt.tz_localize(
            self.default_timezone,
            ambiguous="infer",
            nonexistent="shift_forward",
        )
        df["Interval End"] = df["Interval Start"] + pd.DateOffset(days=1)

        # Data Miner includes the day that starts at end
        df = df[df["Interval Start"] < end]

        df = df.rename(
            columns={
                "dec_mw": "Dec MW",
                "inc_mw": "Inc MW",
                "utc_mw": "UTC MW",
            },
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Dec MW",
                    "Inc MW",
                    "UTC MW",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_inc_and_dec_bids_day_ahead_hourly(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the hourly day-ahead increment and decrement bids data from:
        https://dataminer2.pjm.com/feed/hrl_da_incs_decs/definition

        Note: This data has a 4-month publication delay.
        """

        df = self._get_pjm_json(
            "hrl_da_incs_decs",
            start=date,
            end=end,
            params={
                "fields": "bid_datetime_beginning_ept,bid_datetime_beginning_utc,modified_datetime_utc,price_point,inc_mw,dec_mw",
            },
            filter_timestamp_name="bid_datetime_beginning",
            verbose=verbose,
        )

        df["Interval Start"] = (
            pd.to_datetime(df["bid_datetime_beginning_utc"], format="ISO8601")
            .dt.tz_localize("UTC")
            .dt.tz_convert(self.default_timezone)
        )
        df["Interval End"] = df["Interval Start"] + pd.Timedelta(hours=1)

        # Data Miner includes the hour that starts at end
        if end is not None:
            df = df[df["Interval Start"] < end]
            if df.empty:
                raise NoDataFoundException(f"No data found between {date} and {end}")

        df = df.rename(
            columns={
                "modified_datetime_utc": "Publish Time",
                "price_point": "Price Point",
                "inc_mw": "Inc MW",
                "dec_mw": "Dec MW",
            },
        )

        df["Publish Time"] = (
            pd.to_datetime(df["Publish Time"], format="ISO8601")
            .dt.tz_localize("UTC")
            .dt.tz_convert(self.default_timezone)
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Publish Time",
                    "Price Point",
                    "Inc MW",
                    "Dec MW",
                ]
            ]
            .sort_values(["Interval Start", "Publish Time", "Price Point"])
            .reset_index(drop=True)
        )

    def get_sync_reserve_events(
        self,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the synchronized reserve events data from:
        https://dataminer2.pjm.com/feed/sync_reserve_events/definition
        """
        df = self._get_pjm_json(
            "sync_reserve_events",
            start=None,
            end=None,
            params={
                "fields": "event_start_ept,event_end_ept,duration,synchronized_reserve_zone,synchronized_sub_zone,percent_deployed",
            },
            verbose=verbose,
        )

        df["Interval Start"] = pd.to_datetime(df["event_start_ept"]).dt.tz_localize(
            self.default_timezone,
            ambiguous="infer",
            nonexistent="shift_forward",
        )
        df["Interval End"] = pd.to_datetime(df["event_end_ept"]).dt.tz_localize(
            self.default_timezone,
            ambiguous="infer",
            nonexistent="shift_forward",
        )

        df = df.rename(
            columns={
                "duration": "Duration",
                "synchronized_reserve_zone": "Synchronized Reserve Zone",
                "synchronized_sub_zone": "Synchronized Subzone",
                "percent_deployed": "Percent Deployed",
            },
        )
        df["Duration"] = df["Duration"].astype(str)
        df["Duration Minutes"] = (
            pd.to_timedelta(df["Duration"]).dt.total_seconds().astype(int) // 60
        )

        return (
            df[
                [
                    "Interval Start",
                    "Interval End",
                    "Duration",
                    "Duration Minutes",
                    "Synchronized Reserve Zone",
                    "Synchronized Subzone",
                    "Percent Deployed",
                ]
            ]
            .sort_values("Interval Start")
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_emergency_postings(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves PJM emergency procedure postings.

        Uses the public REST endpoint documented in the PJM CLI user guide.

        The XML contains Publish Time, Canceled Time, proper UTC start/end
        timestamps, and individual Region elements (one DataFrame row per
        message-region pair).
        """
        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        if end is None:
            end = date

        logger.info(
            f"GET emergency postings REST from {EMERGENCY_POSTINGS_PUBLIC_REST_URL}...",
        )
        # The endpoint excludes postings made on the stop date, so stop the day after
        # end to include postings made on the day of end
        response = requests.get(
            EMERGENCY_POSTINGS_PUBLIC_REST_URL,
            params={
                "start": date.strftime("%m-%d-%Y"),
                "stop": (end + pd.DateOffset(days=1)).strftime("%m-%d-%Y"),
            },
            headers={"User-Agent": "Mozilla/5.0 (compatible; gridstatus)"},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        return self._parse_emergency_xml(response.content)

    def _parse_emergency_xml(self, xml_bytes: bytes) -> pd.DataFrame:
        root = ET.fromstring(xml_bytes)
        rows: list[dict] = []
        for msg in root.iter("EmergencyMessage"):
            mid = msg.findtext("messageId")
            if mid is None:
                continue

            regions = msg.findall("Region")
            region_names = (
                [r.findtext("regionName") for r in regions] if regions else [None]
            )

            is_drill = (msg.findtext("pjmDrill") or "false").strip().lower() == "true"

            for rn in region_names:
                rows.append(
                    {
                        "Message ID": int(mid.strip()),
                        "Message Type": msg.findtext("messageType"),
                        "Priority": msg.findtext("priority"),
                        "Emergency Message": msg.findtext("message"),
                        "Region": rn,
                        "Effective Start": msg.findtext("effectiveStartTime"),
                        "Effective End": msg.findtext("effectiveEndTime"),
                        "Applicable Start": msg.findtext("applicableStartTime"),
                        "Applicable End": msg.findtext("applicableEndTime"),
                        "Publish Time": msg.findtext("postedTimestamp"),
                        "Canceled Time": msg.findtext("canceledTimestamp"),
                        "Is Drill": is_drill,
                    },
                )

        if not rows:
            return pd.DataFrame(
                columns=[
                    "Message ID",
                    "Applicable Start",
                    "Applicable End",
                    "Publish Time",
                    "Message Type",
                    "Priority",
                    "Region",
                    "Effective Start",
                    "Effective End",
                    "Canceled Time",
                    "Emergency Message",
                    "Is Drill",
                ],
            )

        df = pd.DataFrame(rows)
        for col in (
            "Effective Start",
            "Effective End",
            "Applicable Start",
            "Applicable End",
            "Publish Time",
            "Canceled Time",
        ):
            df[col] = pd.to_datetime(df[col], utc=True).dt.tz_convert(
                self.default_timezone,
            )

        return (
            df[
                [
                    "Message ID",
                    "Applicable Start",
                    "Applicable End",
                    "Publish Time",
                    "Message Type",
                    "Priority",
                    "Region",
                    "Effective Start",
                    "Effective End",
                    "Canceled Time",
                    "Emergency Message",
                    "Is Drill",
                ]
            ]
            .sort_values(["Effective Start", "Message ID", "Region"])
            .reset_index(drop=True)
        )

    @support_date_range(frequency=None)
    def get_pai_intervals_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the 5-minute Performance Assessment Intervals (PAI) data from PJM.

        This dataset contains information on the status of Performance Assessment Intervals
        (PAIs) across PJM and subzones, updated every 5 minutes. Performance during these
        PAIs is used by PJM to determine potential penalties, or compensation, for capacity
        obligations. This dataset has 3 potential responses in the Performance Assessment
        Interval column: "No PAI", "PAI in Active Subzone", and "PAI in RTO and Active Subzone".

        Source: https://dataminer2.pjm.com/feed/fivemin_pai_interval/definition

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with 5-minute PAI intervals data.
        """

        df = self._get_pjm_json(
            "fivemin_pai_interval",
            start=date,
            params={
                "fields": "datetime_beginning_utc,datetime_beginning_ept,pai_description",
            },
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "pai_description": "Performance Assessment Interval",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Performance Assessment Interval",
            ]
        ]

        return df.sort_values("Interval Start").reset_index(drop=True)

    # The feed has the same archive date and range limits as the 5-minute LMPs.
    @support_date_range(
        frequency=None,
        update_dates=lambda dates, args_dict: pjm_update_dates(
            dates,
            {**args_dict, "market": Markets.REAL_TIME_5_MIN},
        ),
    )
    def get_marginal_emission_rates_5_min(
        self,
        date: str | pd.Timestamp,
        end: str | pd.Timestamp | None = None,
        verbose: bool = False,
    ) -> pd.DataFrame:
        """
        Retrieves the 5-minute marginal emission rates data from PJM.

        PJM estimates marginal emissions every five minutes for load zones across the grid.
        These estimates include CO₂, SO₂, and NOₓ, expressed in lbs/MWh. The calculation
        reflects the physical costs of power flows, capturing the impact of congestion on
        nodal emissions. When imports are marginal at a node, PJM assigns them zero emissions
        because the fuel source is unknown.

        Source: https://dataminer2.pjm.com/feed/fivemin_marginal_emissions/definition

        Arguments:
            date (str or pandas.Timestamp): Start datetime for data
            end: (str or pandas.Timestamp, optional): End datetime for data.
                Defaults to one day past `date` if not specified.
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            pandas.DataFrame: A DataFrame with 5-minute marginal emission rates data.
        """

        if date == "latest":
            raise NotSupported(LATEST_NOT_SUPPORTED)

        date_ts = utils._handle_date(date)
        archive_date = _get_pjm_archive_date(Markets.REAL_TIME_5_MIN)
        is_archived = date_ts < archive_date

        params: dict[str, str] = {}
        if not is_archived:
            params["fields"] = (
                "datetime_beginning_utc,datetime_beginning_ept,pnode_name,pnode_id,marginal_co2_rate,marginal_so2_rate,marginal_nox_rate"
            )

        df = self._get_pjm_json(
            "fivemin_marginal_emissions",
            start=date,
            params=params,
            end=end,
            filter_timestamp_name="datetime_beginning",
            interval_duration_min=5,
            verbose=verbose,
        )

        df = df.rename(
            columns={
                "pnode_name": "Pnode Name",
                "pnode_id": "Pnode ID",
                "marginal_co2_rate": "Marginal CO2 Rate",
                "marginal_so2_rate": "Marginal SO2 Rate",
                "marginal_nox_rate": "Marginal NOx Rate",
            },
        )

        df = df[
            [
                "Interval Start",
                "Interval End",
                "Pnode Name",
                "Pnode ID",
                "Marginal CO2 Rate",
                "Marginal SO2 Rate",
                "Marginal NOx Rate",
            ]
        ]

        return df.sort_values(["Interval Start", "Pnode Name"]).reset_index(drop=True)

    # NOTE: This file can only be accessed once per 30 minutes from the same IP address.
    # Otherwise the CSV will return a rate limit message inside the file.
    def get_voltage_limits(
        self,
        verbose: bool = False,
    ) -> str:
        """
        Downloads the raw voltage limits CSV file from EDART.

        The URL returns a ZIP file containing the CSV. This method extracts and returns
        the CSV content as a string.

        Source: https://edart.pjm.com/reports/voltagelimits.csv

        Arguments:
            verbose (bool, optional): print verbose output. Defaults to False.

        Returns:
            str: The CSV content as a string.

        Raises:
            NoDataFoundException: If the server returns a rate limit message.
        """
        url = "https://edart.pjm.com/reports/voltagelimits.csv"
        logger.info(f"Requesting {url}...")

        z = utils.get_zip_folder(url, verbose=verbose)

        csv_filename = "voltagelimits.csv"
        if csv_filename not in z.namelist():
            raise RuntimeError(
                f"Expected {csv_filename} in ZIP archive, found: {z.namelist()}",
            )

        csv_content = z.read(csv_filename).decode("utf-8")

        if "throttle" in csv_content.lower():
            rate_limit_message = csv_content.strip()
            raise NoDataFoundException(rate_limit_message)

        return self._parse_voltage_limits(csv_content)

    def _parse_voltage_limits(
        self,
        csv_content: str,
    ) -> pd.DataFrame:
        lines = csv_content.split("\n")

        timestamp_str = lines[0].strip().replace("TIMESTAMP:", "").strip()
        publish_time = pd.to_datetime(timestamp_str).tz_localize(self.default_timezone)

        header_row_idx = None
        for i, line in enumerate(lines):
            if line.strip().startswith("Company") and "Voltage" in line:
                header_row_idx = i
                break

        if header_row_idx is None:
            raise ValueError("Could not find header row starting with 'Company'")

        csv_clean = "\n".join(lines[header_row_idx:])
        df = pd.read_csv(io.StringIO(csv_clean))

        df.columns = df.columns.str.strip()

        df = df.rename(
            columns={
                "Emergency Low(KV)": "Emergency Low",
                "Normal Low(KV)": "Normal Low",
                "Normal High(KV)": "Normal High",
                "Emergency High(KV)": "Emergency High",
                "Voltage Drop Warning(%)": "Voltage Drop Warning Percent",
                "Voltage Drop Limit(%)": "Voltage Drop Limit Percent",
            },
        )

        df["Publish Time"] = publish_time

        df = df[
            [
                "Publish Time",
                "Company",
                "Voltage",
                "Follow PJM",
                "Station",
                "Load Dump",
                "Emergency Low",
                "Normal Low",
                "Normal High",
                "Emergency High",
                "Voltage Drop Warning Percent",
                "Voltage Drop Limit Percent",
            ]
        ]

        return df
