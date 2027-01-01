import io
import json
import os
import zipfile
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
import pytest

import gridstatus
from gridstatus import PJM, NotSupported
from gridstatus.base import Markets, NoDataFoundException
from gridstatus.decorators import _get_pjm_archive_date
from gridstatus.tests.base_test_iso import BaseTestISO
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

pjm_vcr = setup_vcr(
    source="pjm",
    record_mode=RECORD_MODE,
)


class TestPJM(BaseTestISO):
    iso = PJM()

    test_dates = [
        ("2024-09-02", "2024-09-04"),
    ]

    @pytest.mark.parametrize(
        "method",
        [
            "get_as_market_results_real_time_hourly",
            "get_cleared_virtuals_daily",
            "get_emergency_postings",
            "get_fuel_mix",
            "get_load",
            "get_load_forecast",
            "get_load_forecast_historical",
            "get_marginal_emission_rates_5_min",
            "get_real_time_as_market_results",
            "get_regulation_prices_5_min",
        ],
    )
    def test_latest_not_supported(self, method):
        with pytest.raises(NotSupported, match="latest"):
            getattr(self.iso, method)("latest")

    @mock.patch.dict(os.environ, {"PJM_API_KEY": "test_env"})
    def test_api_key_from_env(self):
        # test that api key is set from env var
        pjm = PJM()
        assert pjm.api_key == "test_env"

    def test_api_key_from_arg(self):
        # test that api key is set from arg
        pjm = PJM(api_key="test")
        assert pjm.api_key == "test"

    @mock.patch.dict(os.environ, {"PJM_API_KEY": ""})
    def test_api_key_raises_if_missing(self):
        """The key is needed by the methods that read api.pjm.com, not to build the
        class: the interconnection queue is public."""
        pjm = PJM(api_key=None)
        with (
            mock.patch.object(pjm, "_make_api_call") as make_api_call,
            pytest.raises(ValueError, match="PJM_API_KEY"),
        ):
            pjm.get_fuel_mix("2026-06-01")
        make_api_call.assert_not_called()

        with (
            mock.patch.object(pjm, "_get_json") as get_json,
            pytest.raises(ValueError, match="PJM_API_KEY"),
        ):
            pjm.get_cleared_virtuals_daily("2026-06-01")
        get_json.assert_not_called()

    """get_fuel_mix"""

    @pytest.mark.parametrize("date", ["2000-01-14"])
    def test_get_fuel_mix_no_data(self, date):
        with pjm_vcr.use_cassette(f"test_get_fuel_mix_no_data_{date}.yaml"):
            with pytest.raises(NoDataFoundException):
                self.iso.get_fuel_mix(start=date)

    @pytest.mark.parametrize("date", ["2021-11-07"])
    def test_get_fuel_mix_dst_shift_back(self, date):
        with pjm_vcr.use_cassette(f"test_get_fuel_mix_dst_shift_back_{date}.yaml"):
            df = self.iso.get_fuel_mix(start=date)

        assert (
            len(df["Interval Start"]) == 25
        )  # 25 hours due to shift backwards in time
        assert (df["Interval Start"].dt.strftime("%Y-%m-%d") == date).all()

    @pytest.mark.parametrize("date", ["2021-03-14"])
    def test_get_fuel_mix_dst_shift_forward(self, date):
        with pjm_vcr.use_cassette(f"test_get_fuel_mix_dst_shift_forward_{date}.yaml"):
            df = self.iso.get_fuel_mix(start=date)

            assert (
                len(df["Interval Start"]) == 23
            )  # 23 hours due to shift forwards in time
            assert (df["Interval Start"].dt.strftime("%Y-%m-%d") == date).all()

    """get_lmp"""

    # override for base test case
    lmp_cols = [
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

    @pytest.mark.parametrize("market", [Markets.DAY_AHEAD_HOURLY])
    def test_lmp_date_range(self, market: Markets):
        with pjm_vcr.use_cassette(f"test_lmp_date_range_{market}.yaml"):
            end = pd.Timestamp.now(
                tz=self.iso.default_timezone,
            ).date() - pd.DateOffset(days=0)
            start = end - pd.Timedelta(days=1)
            df_1 = self.iso.get_lmp(start=start, end=end, market=market)
            df_2 = self.iso.get_lmp(date=(start, end), market=market)
            self._check_lmp_columns(df_1, market)
            assert df_1.equals(df_2)

    @pytest.mark.parametrize(
        "market",
        [
            Markets.REAL_TIME_5_MIN,
            Markets.REAL_TIME_HOURLY,
            Markets.DAY_AHEAD_HOURLY,
        ],
    )
    def test_get_lmp_historical(self, market: Markets):
        # Use a recent date (within archive window) so server-side filtering
        # by pnode_id works, avoiding downloading millions of rows
        date = (self.local_today() - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
        with pjm_vcr.use_cassette(f"test_get_lmp_historical_{market}.yaml"):
            hist = self.iso.get_lmp(
                date,
                market=market,
                locations="hubs",
            )
            assert isinstance(hist, pd.DataFrame)
            self._check_lmp_columns(hist, market)

    @pytest.mark.parametrize(
        "market",
        [
            Markets.REAL_TIME_HOURLY,
            Markets.REAL_TIME_5_MIN,
            Markets.DAY_AHEAD_HOURLY,
        ],
    )
    def test_get_lmp_today(self, market: Markets):
        with pjm_vcr.use_cassette(f"test_get_lmp_today_{market}.yaml"):
            if market in [Markets.REAL_TIME_HOURLY]:
                # PJM posts these prices on the next business day
                with pytest.raises(
                    NoDataFoundException,
                    match="No data found for rt_hrl_lmps",
                ):
                    self.iso.get_lmp("today", market=market)
            else:
                with self.travel_to_yesterday(hours=12):
                    df = self.iso.get_lmp("today", market=market)
                    today = self.local_today()
                assert isinstance(df, pd.DataFrame)
                self._check_lmp_columns(df, market)
                assert (df["Interval Start"].dt.date == today).all()

    def test_get_lmp_real_time_5_min_last_two_hours(self):
        # PJM posts verified prices on the next business day, so the last two hours
        # come from the unverified feed at any time of day
        end = self.local_now()
        start = end - pd.Timedelta(hours=2)
        with pjm_vcr.use_cassette("test_get_lmp_real_time_5_min_last_two_hours.yaml"):
            df = self.iso.get_lmp(
                start=start,
                end=end,
                market=Markets.REAL_TIME_5_MIN,
            )

        self._check_lmp_columns(df, Markets.REAL_TIME_5_MIN)
        assert set(df["Location Id"]) == set(map(int, self.iso.hub_node_ids))
        assert df["Interval Start"].min() >= start.floor("5min")
        assert end - pd.Timedelta(hours=1) <= df["Interval Start"].max() < end

    @pytest.mark.parametrize(
        "date",
        [
            pd.Timestamp.now().normalize() + pd.DateOffset(days=10),
        ],
    )
    def test_get_lmp_no_data(self, date: pd.Timestamp):
        with pytest.raises(NoDataFoundException):
            self.iso.get_lmp(
                date=date,
                market="REAL_TIME_5_MIN",
            )

    @pytest.mark.parametrize(
        "market",
        [
            Markets.REAL_TIME_HOURLY,
            Markets.DAY_AHEAD_HOURLY,
        ],
    )
    def test_get_lmp_hourly(self, market: Markets):
        with pjm_vcr.use_cassette(f"test_get_lmp_hourly_{market}.yaml"):
            self._lmp_tests(market)

    @pytest.mark.parametrize(
        "date, end",
        [
            ("04-06-2023 17:45", "04-06-2023 17:50"),
        ],
    )
    def test_get_lmp_returns_latest(self, date: str, end: str):
        # this interval has two LMP versions
        # make sure only one is returned
        # for each location
        with pjm_vcr.use_cassette(f"test_get_lmp_returns_latest_{date}_{end}.yaml"):
            df = self.iso.get_lmp(
                start=date,
                end=end,
                market="REAL_TIME_5_MIN",
            )
            assert isinstance(df, pd.DataFrame)
            assert not df.empty
            assert df.duplicated(["Interval Start", "Location Id"]).sum() == 0

    @pytest.mark.parametrize(
        "date",
        [
            "Oct 20, 2022",
        ],
    )
    def test_get_lmp_query_by_location_type(self, date: str):
        with pjm_vcr.use_cassette(f"test_get_lmp_query_by_location_type_{date}.yaml"):
            df = self.iso.get_lmp(
                date=date,
                market="DAY_AHEAD_HOURLY",
                location_type="ZONE",
                verbose=True,
            )
            assert isinstance(df, pd.DataFrame)

    @pytest.mark.parametrize(
        "date",
        [
            "Jan 1, 2022",
        ],
    )
    def test_get_lmp_all_pnodes(self, date: str):
        with pjm_vcr.use_cassette(f"test_get_lmp_all_pnodes_{date}.yaml"):
            df = self.iso.get_lmp(
                date=date,
                end=pd.Timestamp(date) + pd.Timedelta(hours=1),
                market="REAL_TIME_HOURLY",
                locations="ALL",
            )

            assert len(df) > 0

    def test_get_lmp_keeps_retired_pnodes(self):
        """Historical LMPs cover nodes PJM has since retired.

        Those rows used to be dropped by an inner merge against the
        active-only pnode directory, so a node retired after the fact lost its
        whole price history.
        """
        with pjm_vcr.use_cassette("test_get_lmp_keeps_retired_pnodes.yaml"):
            df = self.iso.get_lmp_day_ahead_hourly(
                date="2021-06-03 00:00",
                end="2021-06-03 01:00",
            )
            active = self.iso.get_pnode_ids()
            everything = self.iso.get_pnode_ids(include_terminated=True)

        first_hour = df[df["Interval Start"] == df["Interval Start"].min()]
        retired = set(everything["pnode_id"]) - set(active["pnode_id"])

        # The day predates the retirement of some of the nodes priced on it.
        assert len(set(first_hour["Location Id"]) & retired) > 0
        # Every row is labelled, retired nodes included, and the merge on a
        # unique id adds no rows.
        assert first_hour["Location Name"].notna().all()
        assert first_hour["Location Id"].is_unique

    def test_add_pnode_info_builds_full_names_from_short_name_voltage_and_equipment(
        self,
    ):
        """The day-ahead and verified feeds send the short name, voltage and
        equipment. Nodes without equipment, such as hubs and EHV buses, are
        named by the short name alone, as PJM's directory names them. So are
        nodes with longer names, whose last characters some older days repeat
        in the equipment."""
        feed = pd.DataFrame(
            {
                "pnode_id": [
                    2156122635,
                    51288,
                    52443,
                    2156122415,
                    22515686,
                    34509209,
                ],
                "pnode_name": [
                    "SUSQUEHA",
                    "WESTERN HUB",
                    "ALBURTIS",
                    "CENTERBU",
                    "WILLIAMSPORT - AP",
                    "NORTH PROCTORVILLE",
                ],
                "voltage": ["230 KV", None, "500 KV", "34.5 KV", None, "765 KV"],
                "equipment": ["L2", None, None, "HARV1BSP", "P", "LE"],
            },
        )

        named = self.iso._add_pnode_info_to_lmp_data(feed)

        assert named["pnode_name"].tolist() == [
            "SUSQUEHA230 KV  L2",
            "WESTERN HUB",
            "ALBURTIS",
            "CENTERBU34.5 KV HARV1BSP",
            "WILLIAMSPORT - AP",
            "NORTH PROCTORVILLE",
        ]
        assert named["pnode_short_name"].tolist() == [
            "SUSQUEHA",
            "WESTERN HUB",
            "ALBURTIS",
            "CENTERBU",
            "WILLIAMSPORT - AP",
            "NORTH PROCTORVILLE",
        ]

    def test_add_pnode_info_reads_short_names_from_full_names(self):
        """The unverified and IT SCED feeds send the full name. Its short name
        is the first 8 characters when a voltage and equipment follow, and the
        whole name otherwise."""
        feed = pd.DataFrame(
            {
                "pnode_id": [2156122635, 51288, 51281, 2156122437],
                "pnode_name": [
                    "SUSQUEHA230 KV  L2",
                    "WESTERN HUB",
                    "WALLENPAUPACK",
                    "BUNKER  34.5 KV LD1",
                ],
            },
        )

        named = self.iso._add_pnode_info_to_lmp_data(feed)

        assert named["pnode_name"].tolist() == feed["pnode_name"].tolist()
        assert named["pnode_short_name"].tolist() == [
            "SUSQUEHA",
            "WESTERN HUB",
            "WALLENPAUPACK",
            "BUNKER",
        ]

    """get_it_sced_lmp_5_min"""

    def _check_it_sced_lmp_5_min(self, df):
        assert df.columns.tolist() == [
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

        assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
            minutes=5,
        )

        assert np.allclose(
            df["LMP"],
            df["Energy"] + df["Congestion"] + df["Loss"],
        )

    @pytest.mark.parametrize(
        "date",
        [
            "today",
        ],
    )
    def test_get_it_sced_lmp_5_min_today(self, date: str):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_it_sced_lmp_5_min_{date}.yaml"),
        ):
            df = self.iso.get_it_sced_lmp_5_min(date)

            self._check_it_sced_lmp_5_min(df)
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert (
                df["Case Approval Time"].dt.date.unique()
                == [(self.local_today() - pd.Timedelta(days=1)), self.local_today()]
            ).all()

    def test_get_it_sced_lmp_5_min_historical_date_range(self):
        start_date = self.local_today() - pd.Timedelta(days=5)
        end_date = start_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_it_sced_lmp_5_min_historical_date_range_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_it_sced_lmp_5_min(start_date, end_date)
            self._check_it_sced_lmp_5_min(df)

            assert df["Interval Start"].min() == self.local_start_of_day(start_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                end_date,
            ) + pd.DateOffset(minutes=-10)

            assert df["Case Approval Time"].dt.date.min() == start_date - pd.Timedelta(
                days=1,
            )
            assert df["Case Approval Time"].dt.date.max() == end_date - pd.Timedelta(
                days=1,
            )

    """ get_load """

    @pytest.mark.parametrize(
        "date",
        [
            "today",
        ],
    )
    def test_get_load_today(self, date: str):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette("test_get_load_today.yaml"),
        ):
            df = self.iso.get_load(date)
            self._check_load(df)
            today = pd.Timestamp.now(tz=self.iso.default_timezone).date()

            # okay as long as one of these columns is only today
            assert (
                (df["Time"].dt.date == today).all()
                or (df["Interval Start"].dt.date == today).all()
                or (df["Interval End"].dt.date == today).all()
            )

            assert df.columns.tolist() == [
                "Time",
                "Interval Start",
                "Interval End",
                "Load",
                "AE",
                "AEP",
                "APS",
                "ATSI",
                "BC",
                "COMED",
                "DAYTON",
                "DEOK",
                "DOM",
                "DPL",
                "DUQ",
                "EKPC",
                "JC",
                "ME",
                "PE",
                "PEP",
                "PJM MID ATLANTIC REGION",
                "PJM RTO",
                "PJM SOUTHERN REGION",
                "PJM WESTERN REGION",
                "PL",
                "PN",
                "PS",
                "RECO",
                "UG",
            ]

    """get_load_forecast"""

    load_forecast_columns = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Load Forecast",
        "AE_MIDATL",
        "AEP",
        "AP",
        "ATSI",
        "BGE_MIDATL",
        "COMED",
        "DAYTON",
        "DEOK",
        "DOMINION",
        "DPL_MIDATL",
        "DUQUESNE",
        "EKPC",
        "JCPL_MIDATL",
        "METED_MIDATL",
        "MID_ATLANTIC_REGION",
        "PECO_MIDATL",
        "PENELEC_MIDATL",
        "PEPCO_MIDATL",
        "PPL_MIDATL",
        "PSEG_MIDATL",
        "RECO_MIDATL",
        "RTO_COMBINED",
        "SOUTHERN_REGION",
        "UGI_MIDATL",
        "WESTERN_REGION",
    ]

    def test_get_load_forecast_today(self):
        with pjm_vcr.use_cassette("test_get_load_forecast_today.yaml"):
            df = self.iso.get_load_forecast("today")
            assert df.columns.tolist() == self.load_forecast_columns
            assert df["Publish Time"].dt.floor("min").nunique() == 1

            # The feed holds only the newest forecast, which starts on the day it was
            # published. Until about 12:20 AM that is the day before.
            publish_time = df["Publish Time"].max()
            assert (
                self.local_now() - pd.Timedelta(days=1)
                < publish_time
                <= self.local_now()
            )
            assert df["Interval Start"].min() == publish_time.normalize()
            assert df["Interval End"].max() == publish_time.normalize() + pd.DateOffset(
                days=7,
            )

    def test_get_load_forecast_in_past_raises_error(self):
        start_date = self.local_today() - pd.Timedelta(days=1)
        with pjm_vcr.use_cassette("test_get_load_forecast_in_past_raises_error.yaml"):
            with pytest.raises(NotSupported):
                self.iso.get_load_forecast(start_date)

    """get_load_forecast_historical"""

    load_forecast_columns_historical = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Load Forecast",
        "AEP",
        "APS",
        "ATSI",
        "COMED",
        "DAY",
        "DEOK",
        "DOM",
        "DUQ",
        "EKPC",
        "MIDATL",
        "RTO",
    ]

    @pytest.mark.parametrize(
        "date",
        [
            "2023-05-01",
        ],
    )
    def test_get_load_forecast_historical(self, date: str):
        with pjm_vcr.use_cassette(f"test_get_load_forecast_historical_{date}.yaml"):
            df = self.iso.get_load_forecast_historical(date)

            assert df.columns.tolist() == self.load_forecast_columns_historical
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval End"].max() == self.local_start_of_day(
                date,
                # End is inclusive in this case
            ) + pd.DateOffset(days=1, hours=1)

            assert df["Interval Start"].value_counts().max() == 10
            assert df["Publish Time"].nunique() == 5 * 2

    @pytest.mark.parametrize(
        "date, end",
        [
            ("2022-10-17", "2022-10-20"),
        ],
    )
    def test_get_load_forecast_historical_with_date_range(self, date: str, end: str):
        with pjm_vcr.use_cassette(
            f"test_get_load_forecast_historical_with_date_range_{date}_{end}.yaml",
        ):
            df = self.iso.get_load_forecast_historical(date, end)

            assert df.columns.tolist() == self.load_forecast_columns_historical
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval End"].max() == self.local_start_of_day(
                end,
            ) + pd.DateOffset(days=1, hours=1)

            assert df["Interval Start"].value_counts().max() == 10
            assert df["Publish Time"].nunique() == 5 * 5

    """get_pnode_ids"""

    def test_get_pnode_ids(self):
        with pjm_vcr.use_cassette("test_get_pnode_ids.yaml"):
            df = self.iso.get_pnode_ids()
            assert len(df) > 0
            assert df["pnode_id"].is_unique

    def test_get_pnode_ids_include_terminated(self):
        with pjm_vcr.use_cassette("test_get_pnode_ids_include_terminated.yaml"):
            active = self.iso.get_pnode_ids()
            everything = self.iso.get_pnode_ids(include_terminated=True)

        # Retired pnodes are a superset of the active ones, and the dedup still
        # leaves exactly one row per id so a merge on it cannot fan out.
        assert len(everything) > len(active)
        assert everything["pnode_id"].is_unique
        assert set(active["pnode_id"]) <= set(everything["pnode_id"])

    """get_status"""

    def test_get_status_latest(self):
        with pytest.raises(NotImplementedError):
            super().test_get_status_latest()

    """get_storage"""

    def test_get_storage_historical(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_historical()

    def test_get_storage_today(self):
        with pytest.raises(NotImplementedError):
            super().test_get_storage_today()

    """pjm_update_dates"""

    @pytest.mark.parametrize(
        "dates",  # across the year change
        [
            [
                pd.Timestamp("2018-12-31 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2019-01-01 00:00:00-0500", tz="US/Eastern"),
            ],
        ],
    )
    def test_pjm_update_dates(self, dates: list[pd.Timestamp]):
        args_dict = {
            "self": gridstatus.PJM(),
            "market": Markets.REAL_TIME_5_MIN,
        }

        with pjm_vcr.use_cassette(
            f"test_pjm_update_dates_{dates[0].strftime('%Y-%m-%d')}.yaml",
        ):
            new_dates = gridstatus.pjm.pjm_update_dates(dates, args_dict)
            assert new_dates == [
                pd.Timestamp("2018-12-31 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2018-12-31 23:59:00-0500", tz="US/Eastern"),
            ]

    @pytest.mark.parametrize(
        "dates",  # across the year change
        [
            [
                pd.Timestamp("2018-12-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2019-01-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2019-02-01 00:00:00-0500", tz="US/Eastern"),
            ],
        ],
    )
    def test_pjm_update_dates_cross_year_with_multiple_dates(
        self,
        dates: list[pd.Timestamp],
    ):
        args_dict = {
            "self": gridstatus.PJM(),
            "market": Markets.REAL_TIME_5_MIN,
        }

        with pjm_vcr.use_cassette(
            f"test_pjm_update_dates_cross_year_with_multiple_dates_{dates[0].strftime('%Y-%m-%d')}.yaml",
        ):
            new_dates = gridstatus.pjm.pjm_update_dates(dates, args_dict)
            assert new_dates == [
                pd.Timestamp("2018-12-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2018-12-31 23:59:00-0500", tz="US/Eastern"),
                None,
                pd.Timestamp("2019-01-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2019-02-01 00:00:00-0500", tz="US/Eastern"),
            ]

    @pytest.mark.parametrize(
        "dates",  # across the year change
        [
            [
                pd.Timestamp("2017-12-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2020-02-01 00:00:00-0500", tz="US/Eastern"),
            ],
        ],
    )
    def test_pjm_update_dates_cross_multiple_years(self, dates: list[pd.Timestamp]):
        args_dict = {
            "self": gridstatus.PJM(),
            "market": Markets.REAL_TIME_5_MIN,
        }

        with pjm_vcr.use_cassette(
            f"test_pjm_update_dates_cross_multiple_years_{dates[0].strftime('%Y-%m-%d')}.yaml",
        ):
            new_dates = gridstatus.pjm.pjm_update_dates(dates, args_dict)
            assert new_dates == [
                pd.Timestamp("2017-12-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2017-12-31 23:59:00-0500", tz="US/Eastern"),
                None,
                pd.Timestamp("2018-01-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2018-12-31 23:59:00-0500", tz="US/Eastern"),
                None,
                pd.Timestamp("2019-01-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2019-12-31 23:59:00-0500", tz="US/Eastern"),
                None,
                pd.Timestamp("2020-01-01 00:00:00-0500", tz="US/Eastern"),
                pd.Timestamp("2020-02-01 00:00:00-0500", tz="US/Eastern"),
            ]

    def test_pjm_update_dates_cross_archive_date(self):
        args_dict = {
            "self": gridstatus.PJM(),
            "market": Markets.REAL_TIME_5_MIN,
        }
        archive_date = _get_pjm_archive_date(args_dict["market"])
        start = archive_date - pd.DateOffset(days=1)
        end = archive_date + pd.DateOffset(days=1)
        new_dates = gridstatus.pjm.pjm_update_dates([start, end], args_dict)

        day_before_archive = archive_date - pd.DateOffset(days=1)
        before_archive = pd.Timestamp(
            year=day_before_archive.year,
            month=day_before_archive.month,
            day=day_before_archive.day,
            hour=23,
            minute=59,
            tz=args_dict["self"].default_timezone,
        )
        with pjm_vcr.use_cassette(
            f"test_pjm_update_dates_cross_archive_date_{start.strftime('%Y-%m-%d')}.yaml",
        ):
            assert new_dates == [
                start,
                before_archive,
                None,
                archive_date,
                end,
            ]

    def sample_forecast_data(self, request):
        with pjm_vcr.use_cassette(f"test_sample_forecast_data_{request.param}.yaml"):
            filename = request.param
            current_dir = Path(__file__).parent.parent
            file_path = os.path.join(current_dir, "fixtures", "pjm", filename)
            with open(file_path, "r") as f:
                return json.load(f)

    @pytest.mark.parametrize(
        "endpoint",
        [("five_min_solar_power_forecast")],
    )
    def test_get_pjm_json(self, endpoint):
        start = self.local_start_of_today() - pd.Timedelta(days=1)
        end = start + pd.Timedelta(days=1)
        with pjm_vcr.use_cassette(
            f"test_get_pjm_json_{endpoint}_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            result = self.iso._get_pjm_json(
                endpoint=endpoint,
                start=start,
                params={
                    "fields": "datetime_beginning_ept,datetime_beginning_utc,datetime_ending_ept,datetime_ending_utc,evaluated_at_ept,evaluated_at_utc,solar_forecast_btm_mwh,solar_forecast_mwh",
                },
                end=end,
                filter_timestamp_name="evaluated_at",
                interval_duration_min=5,
                verbose=False,
            )

            assert isinstance(result, pd.DataFrame)
            assert not result.empty
            actual_columns = set(result.columns)
            expected_dt_columns = ["Interval Start", "Interval End", "Publish Time"]
            for col in set(expected_dt_columns) & set(actual_columns):
                assert isinstance(
                    result[col].dtype,
                    pd.DatetimeTZDtype,
                ), f"{col} is not a timezone-aware datetime column"
                assert str(result[col].dt.tz) == str(
                    self.iso.default_timezone,
                ), f"{col} timezone doesn't match the default timezone"

    def _check_solar_forecast(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Solar Forecast BTM",
            "Solar Forecast",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize("date", ["today"])
    def test_get_solar_forecast_hourly_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_solar_forecast_hourly_{date}.yaml"),
        ):
            df = self.iso.get_solar_forecast_hourly(date)

            self._check_solar_forecast(df)
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() >= self.local_start_of_today() + pd.Timedelta(
                days=2,
            )
            assert (
                df["Publish Time"].dt.tz_convert(self.iso.default_timezone).dt.date
                == self.local_today()
            ).all()

    def test_get_solar_forecast_hourly_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_solar_forecast_hourly_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_forecast_hourly(past_date, past_end_date)
            assert isinstance(df, pd.DataFrame)
            assert not df.empty
            self._check_solar_forecast(df)

    def test_get_solar_forecast_hourly_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_solar_forecast_hourly_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_forecast_hourly(past_date)
            self._check_solar_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() >= self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(days=2)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # NB: When end date is generated this data
            # doesn't include forecast on the next day
            assert df["Publish Time"].max() < self.local_start_of_day(
                past_date,
            ) + pd.DateOffset(days=1)

    @pytest.mark.parametrize("date", ["today"])
    def test_get_solar_forecast_5_min_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_solar_forecast_5_min_{date}.yaml"),
        ):
            df = self.iso.get_solar_forecast_5_min(date)
            self._check_solar_forecast(df)
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df["Interval End"].max() >= df["Publish Time"].max() + pd.Timedelta(
                hours=2,
            )
            assert (df["Publish Time"].dt.date == self.local_today()).all()

    def test_get_solar_forecast_5_min_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_solar_forecast_5_min_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_forecast_5_min(past_date)

            self._check_solar_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() >= self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(hours=3)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # NB: When end date is generated this data
            # doesn't include forecast on the next day
            assert df["Publish Time"].max() < self.local_start_of_day(
                past_date,
            ) + pd.DateOffset(days=1)

    def test_get_solar_forecast_5_min_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_solar_forecast_5_min_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_forecast_5_min(past_date, past_end_date)

            self._check_solar_forecast(df)
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() >= self.local_start_of_day(
                past_end_date,
            ) + pd.Timedelta(hours=3)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # NB: This data also includes one forecast time on the next day
            assert df["Publish Time"].max() == self.local_start_of_day(past_end_date)

    """get_wind_forecast tests"""

    def _check_wind_forecast(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Wind Forecast",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize("date", ["today"])
    def test_get_wind_forecast_hourly_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_wind_forecast_hourly_{date}.yaml"),
        ):
            df = self.iso.get_wind_forecast_hourly(date)

            self._check_wind_forecast(df)
            # NB: For some reason, the start of the forecast is 5 hours after the day start
            assert df[
                "Interval Start"
            ].min() == self.local_start_of_today() + pd.Timedelta(
                hours=5,
            )
            assert df[
                "Interval End"
            ].max() >= self.local_start_of_today() + pd.Timedelta(
                days=2,
                hours=5,
            )

            assert (
                df["Publish Time"].dt.tz_convert(self.iso.default_timezone).dt.date
                == self.local_today()
            ).all()

    def test_get_wind_forecast_hourly_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_wind_forecast_hourly_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_forecast_hourly(past_date, past_end_date)
            self._check_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(hours=5)
            assert df["Interval End"].max() >= self.local_start_of_day(
                past_end_date,
            ) + pd.Timedelta(days=2)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # NB: This data also includes one forecast time on the next day
            assert df["Publish Time"].max() == self.local_start_of_day(past_end_date)

    @pytest.mark.parametrize("date", ["today"])
    def test_get_wind_forecast_5_min_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_wind_forecast_5_min_{date}.yaml"),
        ):
            df = self.iso.get_wind_forecast_5_min(date)
            self._check_wind_forecast(df)
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() >= self.local_start_of_today() + pd.Timedelta(
                hours=6,
            )

            assert (
                df["Publish Time"].dt.tz_convert(self.iso.default_timezone).dt.date
                == self.local_today()
            ).all()

    def test_get_wind_forecast_5_min_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_wind_forecast_5_min_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_forecast_5_min(past_date)
            self._check_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(
                past_date,
            )
            assert df["Interval End"].max() >= self.local_start_of_day(
                past_date,
            ) + pd.Timedelta(hours=6)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # NB: When end date is generated this data
            # doesn't include forecast on the next day
            assert df["Publish Time"].max() < self.local_start_of_day(
                past_date,
            ) + pd.DateOffset(days=1)

    def test_get_wind_forecast_5_min_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_wind_forecast_5_min_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_forecast_5_min(past_date, past_end_date)
            self._check_wind_forecast(df)

            assert df["Interval Start"].min() == self.local_start_of_day(
                past_date,
            )

            assert df["Interval End"].max() >= self.local_start_of_day(
                past_end_date,
            ) + pd.Timedelta(hours=4)

            assert df["Publish Time"].min() == self.local_start_of_day(past_date)
            # This data also includes one forecast time on the next day
            assert df["Publish Time"].max() == self.local_start_of_day(past_end_date)

    """_lmp_tests"""

    def _lmp_tests(self, m):
        # uses location_type hub because it has the fewest results, so runs faster

        # Test spanning the archive date
        archive_date = _get_pjm_archive_date(m)
        start = archive_date - pd.DateOffset(days=1)
        end = archive_date + pd.DateOffset(days=1)
        hist = self.iso.get_lmp(
            start=start,
            end=end,
            location_type="hub",
            market=m,
        )
        assert isinstance(hist, pd.DataFrame)
        self._check_lmp_columns(hist, m)
        # 2 days worth of data for each location
        assert (
            hist.groupby("Location Id")["Interval Start"].agg(
                lambda x: x.dt.day.nunique(),
            )
            == 2
        ).all()

        # span calendar year
        hist = self.iso.get_lmp(
            start="2018-12-31",
            end="2019-01-01",
            location_type="hub",
            market=m,
        )
        assert isinstance(hist, pd.DataFrame)
        self._check_lmp_columns(hist, m)
        # 1 day worth of data for each location
        assert (hist.groupby("Location Id")["Interval Start"].count() == 24).all()

    @pytest.mark.parametrize("date", ["today"])
    def test_get_gen_outages_by_type_with_latest(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_gen_outages_by_type_{date}.yaml"),
        ):
            start_date_local = self.local_today()
            df = self.iso.get_gen_outages_by_type(date)
            self._check_gen_outages_by_type(df)

            expected_date = self.to_local_datetime(start_date_local) + pd.DateOffset(
                hour=6,
            )
            assert (df["Publish Time"] == expected_date).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    def test_get_gen_outages_by_type_with_past_date(self):
        start_date_local = self.local_today() - pd.DateOffset(days=3)
        start_date_time_local = self.local_start_of_day(start_date_local)
        with pjm_vcr.use_cassette(
            f"test_get_gen_outages_by_type_{start_date_time_local.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_gen_outages_by_type(start_date_time_local)
            self._check_gen_outages_by_type(df)

            expected_date = self.to_local_datetime(start_date_local) + pd.DateOffset(
                hour=6,
            )
            assert (df["Publish Time"] == expected_date).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    @pytest.mark.parametrize(
        "date, end",
        [
            (
                pd.Timestamp("2024-04-30 00:00:00-04:00"),
                pd.Timestamp("2024-05-01 23:59:59-04:00"),
            ),
        ],
    )
    def test_get_gen_outages_by_type_with_multi_day_range(self, date, end):
        expected_date_1 = "2024-04-30 06:00:00-04:00"
        expected_date_2 = "2024-05-01 06:00:00-04:00"
        expected_dates = {expected_date_1, expected_date_2}

        with pjm_vcr.use_cassette(
            f"test_get_gen_outages_by_type_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_gen_outages_by_type(
                date,
                end,
            )
            self._check_gen_outages_by_type(df)
            assert (df["Publish Time"].isin(expected_dates)).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    @pytest.mark.parametrize(
        "execution_date, expected_publish_time",
        [
            ("2024-01-15", "2024-01-15 11:00:00+00:00"),
            ("2024-07-15", "2024-07-15 10:00:00+00:00"),
            ("2024-03-10", "2024-03-10 10:00:00+00:00"),
            ("2024-11-03", "2024-11-03 11:00:00+00:00"),
        ],
    )
    def test_parse_gen_outages_by_type_publish_time(
        self,
        execution_date,
        expected_publish_time,
    ):
        raw = pd.DataFrame(
            {
                "forecast_execution_date_ept": [f"{execution_date}T00:00:00"] * 2,
                "forecast_date": [
                    execution_date,
                    str(pd.Timestamp(execution_date).date() + pd.Timedelta(days=6)),
                ],
                "region": ["RTO", "West"],
                "planned_outages_mw": [100.0, 200.0],
                "maintenance_outages_mw": [10.0, 20.0],
                "forced_outages_mw": [1.0, 2.0],
                "total_outages_mw": [111.0, 222.0],
            },
        )

        df = self.iso._parse_gen_outages_by_type(raw)

        self._check_gen_outages_by_type(df)
        assert (df["Publish Time"].dt.hour == 6).all()
        assert (df["Publish Time"] == pd.Timestamp(expected_publish_time)).all()
        assert df["Interval Start"].tolist() == [
            pd.Timestamp(date, tz=self.iso.default_timezone)
            for date in raw["forecast_date"]
        ]
        assert (
            df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
        ).all()
        assert df["Region"].tolist() == raw["region"].tolist()
        assert df.iloc[:, 4:].values.tolist() == raw.iloc[:, 3:].values.tolist()

    def to_local_datetime(self, date_local):
        return pd.to_datetime(date_local).tz_localize(
            self.iso.default_timezone,
        )

    def _check_gen_outages_by_type(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Region",
            "Planned Outages MW",
            "Maintenance Outages MW",
            "Forced Outages MW",
            "Total Outages MW",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    """get_projected_rto_statistics_at_peak"""

    def _check_projected_rto_statistics_at_peak(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Projected Peak Time",
            "Area",
            "Internal Scheduled Capacity",
            "Scheduled Tie Flow Total",
            "Capacity Adjustments",
            "Total Scheduled Capacity",
            "Load Forecast",
            "Operating Reserve",
            "Unscheduled Steam Capacity",
        ]

        assert (
            df["Total Scheduled Capacity"]
            == df["Load Forecast"] + df["Operating Reserve"]
        ).all()

    @pytest.mark.parametrize("date", ["today"])
    def test_projected_rto_statistics_at_peak_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_projected_rto_statistics_at_peak_{date}.yaml"),
        ):
            df = self.iso.get_projected_rto_statistics_at_peak(date)

            self._check_projected_rto_statistics_at_peak(df)

            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() >= self.local_start_of_today() + pd.DateOffset(
                days=1,
            )

    def test_projected_rto_statistics_at_peak_historical_date(self):
        past_date = self.local_today() - pd.DateOffset(days=10)

        with pjm_vcr.use_cassette(
            f"test_projected_rto_statistics_at_peak_{pd.Timestamp(past_date).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_projected_rto_statistics_at_peak(past_date)

            self._check_projected_rto_statistics_at_peak(df)
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.DateOffset(days=1)

    @pytest.mark.parametrize("date", test_dates)
    def test_projected_rto_statistics_at_peak_historical_date_range(self, date):
        with pjm_vcr.use_cassette(
            f"test_projected_rto_statistics_at_peak_{pd.Timestamp(date[0]).strftime('%Y-%m-%d')}_{pd.Timestamp(date[1]).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_projected_rto_statistics_at_peak(date)

            self._check_projected_rto_statistics_at_peak(df)
            assert df["Interval Start"].min() == self.local_start_of_day(date[0])
            assert df["Interval End"].max() == self.local_start_of_day(date[1])

    """get_projected_area_statistics_at_peak"""

    def _check_projected_area_statistics_at_peak(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Projected Peak Time",
            "Area",
            "Internal Scheduled Capacity",
            "PJM Load Forecast",
            "Unscheduled Steam Capacity",
        ]

        assert set(df["Area"].unique().tolist()) == {
            "DAYTON",
            "AEP",
            "ATSI",
            "COMED",
            "MIDATL",
            "EKPC",
            "DOM",
            "DEOK",
            "DUQ",
            "OVEC",
            "AP",
        }

    @pytest.mark.parametrize("date", ["today"])
    def test_projected_area_statistics_at_peak_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_projected_area_statistics_at_peak_{date}.yaml",
            ),
        ):
            df = self.iso.get_projected_area_statistics_at_peak(date)

            self._check_projected_area_statistics_at_peak(df)

            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() == self.local_start_of_today() + pd.DateOffset(
                days=1,
            )

    @pytest.mark.parametrize("date", test_dates)
    def test_projected_area_statistics_at_peak_historical_date(self, date):
        with pjm_vcr.use_cassette(
            f"test_projected_area_statistics_at_peak_{pd.Timestamp(date[0]).strftime('%Y-%m-%d')}_{pd.Timestamp(date[1]).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_projected_area_statistics_at_peak(date)

            self._check_projected_area_statistics_at_peak(df)
            assert df["Interval Start"].min() == self.local_start_of_day(date[0])
            assert df["Interval End"].max() == self.local_start_of_day(
                date[1],
            )

    """get_solar_generation_5_min"""

    def _check_pjm_response(self, df, expected_cols, start, end):
        assert df.columns.tolist() == expected_cols

        is_single_day = start.date == end.date
        if is_single_day:
            # Make sure all the intervals start on the specified day
            assert (df["Interval Start"].dt.day == start.day).all()

        # There could be missing data at the start or end, so we
        # can only assert that all of the values are between the specified
        # start and stop times.
        assert df["Interval Start"].min() >= start
        assert df["Interval Start"].max() < end

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    expected_five_min_solar_gen_cols = [
        "Interval Start",
        "Interval End",
        "Solar Generation",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_solar_generation_5_min_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_solar_generation_5_min_{date}.yaml"),
        ):
            df = self.iso.get_solar_generation_5_min(date)

            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)
            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_five_min_solar_gen_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_solar_generation_5_min_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)
        with pjm_vcr.use_cassette(
            f"test_get_solar_generation_5_min_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_generation_5_min(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_five_min_solar_gen_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_solar_generation_5_min_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)
        with pjm_vcr.use_cassette(
            f"test_get_solar_generation_5_min_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_generation_5_min(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_five_min_solar_gen_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_solar_generation_5_min_rounds_to_the_minute(self):
        rows = [
            {"datetime_beginning_utc": "2026-12-26T11:00:01", "solar_generation_mw": 1},
            {"datetime_beginning_utc": "2026-12-26T11:05:00", "solar_generation_mw": 2},
            {
                "datetime_beginning_utc": "2026-12-26T11:09:58.955",
                "solar_generation_mw": 3,
            },
        ]
        with mock.patch.object(
            self.iso,
            "_make_api_call",
            return_value={"totalRows": 3, "items": rows},
        ):
            df = self.iso.get_solar_generation_5_min("2026-12-26")

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-12-26 06:00", tz=self.iso.default_timezone),
            pd.Timestamp("2026-12-26 06:05", tz=self.iso.default_timezone),
            pd.Timestamp("2026-12-26 06:10", tz=self.iso.default_timezone),
        ]
        assert (
            df["Interval End"] == df["Interval Start"] + pd.Timedelta(minutes=5)
        ).all()

    """get_wind_generation_instantaneous"""

    expected_wind_gen_cols = [
        "Interval Start",
        "Interval End",
        "Wind Generation",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_wind_generation_instantaneous_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_get_wind_generation_instantaneous_{date}.yaml",
            ),
        ):
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)
            df = self.iso.get_wind_generation_instantaneous(date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_wind_gen_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_wind_generation_instantaneous_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)
        with pjm_vcr.use_cassette(
            f"test_get_wind_generation_instantaneous_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_generation_instantaneous(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_wind_gen_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_wind_generation_instantaneous_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)
        with pjm_vcr.use_cassette(
            f"test_get_wind_generation_instantaneous_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_generation_instantaneous(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_wind_gen_cols,
                start=range_start,
                end=range_end,
            )

    """get_operational_reserves"""

    expected_operational_reserves_cols = [
        "Interval Start",
        "Interval End",
        "Reserve Name",
        "Reserve",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_operational_reserves_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_operational_reserves_{date}.yaml"),
        ):
            df = self.iso.get_operational_reserves(date)
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_operational_reserves_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_operational_reserves_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_operational_reserves_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_operational_reserves(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_operational_reserves_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_operational_reserves_historical_range(self):
        range_start = self.local_start_of_today() - pd.DateOffset(days=5)
        range_end = range_start + pd.Timedelta(hours=2)

        with pjm_vcr.use_cassette(
            f"test_get_operational_reserves_historical_range_{range_start:%Y-%m-%d}.yaml",
        ):
            df = self.iso.get_operational_reserves(range_start, range_end)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_operational_reserves_cols,
                start=range_start,
                end=range_end,
            )

    """get_transfer_interface_information_5_min"""

    expected_transfer_interface_info_cols = [
        "Interval Start",
        "Interval End",
        "Interface Name",
        "Actual Flow",
        "Warning Level",
        "Transfer Limit",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_transfer_interface_information_5_min_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_get_transfer_interface_information_5_min_{date}.yaml",
            ),
        ):
            df = self.iso.get_transfer_interface_information_5_min(date)
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transfer_interface_info_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_transfer_interface_information_5_min_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_transfer_interface_information_5_min_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transfer_interface_information_5_min(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transfer_interface_info_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_transfer_interface_information_5_min_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_transfer_interface_information_5_min_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transfer_interface_information_5_min(
                past_date,
                past_end_date,
            )

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transfer_interface_info_cols,
                start=range_start,
                end=range_end,
            )

    """get_transmission_limits"""

    expected_transmission_limits_cols = [
        "Interval Start",
        "Interval End",
        "Constraint Name",
        "Constraint Type",
        "Contingency",
        "Shadow Price",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_transmission_limits_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_transmission_limits_{date}.yaml"),
        ):
            df = self.iso.get_transmission_limits(date)
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transmission_limits_cols,
                start=range_start,
                end=range_end,
            )

        assert "none" not in df["Constraint Name"].values

    def test_get_transmission_limits_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_transmission_limits_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transmission_limits(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transmission_limits_cols,
                start=range_start,
                end=range_end,
            )

        assert "none" not in df["Constraint Name"].values

    def test_get_transmission_limits_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_transmission_limits_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_transmission_limits(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_transmission_limits_cols,
                start=range_start,
                end=range_end,
            )

        assert "none" not in df["Constraint Name"].values

    """get_solar_generation_by_area"""

    expected_solar_wind_gen_by_area_cols = [
        "Interval Start",
        "Interval End",
        "MIDATL",
        "OTHER",
        "RFC",
        "RTO",
        "SOUTH",
        "WEST",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_solar_generation_by_area_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_solar_generation_by_area_{date}.yaml"),
        ):
            df = self.iso.get_solar_generation_by_area(date)
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_solar_wind_gen_by_area_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_solar_generation_by_area_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_solar_generation_by_area_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_generation_by_area(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_solar_wind_gen_by_area_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_solar_generation_by_area_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_solar_generation_by_area_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_solar_generation_by_area(past_date, past_end_date)

        self._check_pjm_response(
            df=df,
            expected_cols=self.expected_solar_wind_gen_by_area_cols,
            start=range_start,
            end=range_end,
        )

    def test_parse_wind_generation_by_area_without_south_or_other(self):
        interval_start = pd.Timestamp("2012-01-01", tz=self.iso.default_timezone)
        areas = ["MIDATL", "RFC", "RTO", "WEST"]
        df = self.iso._parse_wind_generation_by_area(
            pd.DataFrame(
                {
                    "Time": interval_start,
                    "Interval Start": interval_start,
                    "Interval End": interval_start + pd.Timedelta(hours=1),
                    "area": areas,
                    "wind_generation_mw": [172.0, 2788.0, 2788.0, 2616.0],
                },
            ),
        )

        assert df[["SOUTH", "OTHER"]].isna().all(axis=None)
        assert (df[["SOUTH", "OTHER"]].dtypes == "float64").all()

    def test_get_solar_generation_by_area_day_without_other(self):
        # PJM has no solar generation for OTHER on this day
        areas = ["MIDATL", "RFC", "RTO", "SOUTH", "WEST"]
        interval_start = pd.Timestamp("2019-05-25 12:00", tz=self.iso.default_timezone)
        rows = pd.DataFrame(
            {
                "Time": interval_start,
                "Interval Start": interval_start,
                "Interval End": interval_start + pd.Timedelta(hours=1),
                "area": areas,
                "solar_generation_mw": [200.0, 250.0, 700.0, 450.0, 50.0],
            },
        )
        with mock.patch.object(self.iso, "_get_pjm_json", return_value=rows):
            df = self.iso.get_solar_generation_by_area("2019-05-25")

        assert df.columns.tolist() == self.expected_solar_wind_gen_by_area_cols
        assert df["OTHER"].isna().all()
        assert df["OTHER"].dtype == np.float64
        assert df["RTO"].tolist() == [700.0]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_wind_generation_by_area_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_wind_generation_by_area_{date}.yaml"),
        ):
            df = self.iso.get_wind_generation_by_area(date)
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_solar_wind_gen_by_area_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_wind_generation_by_area_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_wind_generation_by_area_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_generation_by_area(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_solar_wind_gen_by_area_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_wind_generation_by_area_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_wind_generation_by_area_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_wind_generation_by_area(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_solar_wind_gen_by_area_cols,
                start=range_start,
                end=range_end,
            )

    expected_dam_as_market_results_cols = [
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

    @pytest.mark.parametrize("date", ["today"])
    def test_get_dam_as_market_results_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_dam_as_market_results_{date}.yaml"),
        ):
            range_start = self.local_start_of_today()
            range_end = self.local_start_of_today() + pd.DateOffset(days=1)
            df = self.iso.get_dam_as_market_results(date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_dam_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_dam_as_market_results_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)
        with pjm_vcr.use_cassette(
            f"test_get_dam_as_market_results_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_dam_as_market_results(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_dam_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_dam_as_market_results_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_dam_as_market_results_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_dam_as_market_results(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_dam_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

            # Should have full values for locale and service type without abbreviations
            assert df["Locale"].isin(self.iso.locale_abbreviated_to_full.values()).all()
            assert (
                df["Service Type"]
                .isin(self.iso.service_type_abbreviated_to_full.values())
                .all()
            )

            # Should contain new Ancillary Service that is concatenation of
            # abbreviated locale and full service values
            assert "Ancillary Service" in df.columns
            for row in df.iterrows():
                prefix, suffix = row[1]["Ancillary Service"].split("-")
                assert prefix in self.iso.locale_abbreviated_to_full
                assert suffix in self.iso.service_type_abbreviated_to_full.values()

    expected_real_time_as_market_results_cols = [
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

    def test_get_real_time_as_market_results_historical_date(self: "TestPJM") -> None:
        past_date = pd.Timestamp("2026-11-30")
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            f"test_get_real_time_as_market_results_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_real_time_as_market_results(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_real_time_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

    def test_get_real_time_as_market_results_historical_range(self: "TestPJM") -> None:
        past_date = pd.Timestamp("2026-11-29")
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            f"test_get_real_time_as_market_results_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_real_time_as_market_results(past_date, past_end_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_real_time_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

            # Should replace abbreviations with full values
            assert df["Locale"].isin(self.iso.locale_abbreviated_to_full.values()).all()
            assert (
                df["Service Type"]
                .isin(self.iso.service_type_abbreviated_to_full.values())
                .all()
            )

            # Should contain new Ancillary Service that is concatenation of
            # abbreviated locale and full service values
            assert "Ancillary Service" in df.columns
            for row in df.iterrows():
                prefix, suffix = row[1]["Ancillary Service"].split("-")
                assert prefix in self.iso.locale_abbreviated_to_full
                assert suffix in self.iso.service_type_abbreviated_to_full.values()

    @pytest.mark.parametrize(
        ("start", "end"),
        [
            ("2026-12-01", None),
            ("2026-12-02", None),
            ("2026-11-30T23:55:00-05:00", "2026-12-01T05:05:00Z"),
        ],
    )
    def test_get_real_time_as_market_results_rejects_retired_intervals(
        self: "TestPJM",
        start: str,
        end: str | None,
    ) -> None:
        with (
            mock.patch.object(self.iso, "_get_pjm_json") as fetch,
            pytest.raises(ValueError, match="get_as_market_results_real_time_5_min"),
        ):
            self.iso.get_real_time_as_market_results(start, end)
        fetch.assert_not_called()

    def test_get_real_time_as_market_results_valid_dates_before_cutoff(self):
        start = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) - pd.Timedelta(
            days=5,
        )
        end = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) - pd.Timedelta(
            days=3,
        )
        with pjm_vcr.use_cassette(
            f"test_get_real_time_as_market_results_valid_dates_before_cutoff_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_real_time_as_market_results(date=start, end=end)
            interval_start = df.iloc[0, :]["Interval Start"]
            interval_end = df.iloc[0, :]["Interval End"]
            assert interval_end - interval_start == pd.Timedelta(hours=1)

    def test_get_real_time_as_market_results_valid_dates_after_cutoff(self):
        start = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) + pd.Timedelta(
            days=3,
        )
        end = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) + pd.Timedelta(
            days=5,
        )
        with pjm_vcr.use_cassette(
            f"test_get_real_time_as_market_results_valid_dates_after_cutoff_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_real_time_as_market_results(date=start, end=end)
            interval_start = df.iloc[0, :]["Interval Start"]
            interval_end = df.iloc[0, :]["Interval End"]
            assert interval_end - interval_start == pd.Timedelta(minutes=5)

    def test_get_real_time_as_market_results_invalid_dates(self):
        start = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) - pd.Timedelta(
            days=5,
        )
        end = pd.Timestamp(
            PJM.AS_MARKET_RESULTS_GRANULARITY_CHANGE_DATE,
        ) + pd.Timedelta(
            days=3,
        )
        with pjm_vcr.use_cassette(
            f"test_get_real_time_as_market_results_invalid_dates_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            with pytest.raises(
                ValueError,
                match="Both start and end dates must be before",
            ):
                self.iso.get_real_time_as_market_results(
                    date=start,
                    end=end,
                    error="raise",
                )

    def test_get_as_market_results_real_time_5_min(self: "TestPJM") -> None:
        start = pd.Timestamp("2026-12-01 12:00", tz=self.iso.default_timezone)
        end = start + pd.Timedelta(hours=1)
        with pjm_vcr.use_cassette("test_as_market_results_real_time_5_min.yaml"):
            df = self.iso.get_as_market_results_real_time_5_min(start, end)

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Ancillary Service",
            "Locale",
            "Service Type",
            "Market Clearing Price",
            "Market Clearing Price Capped",
            "Regulation Capability Clearing Price",
            "Regulation Mileage Clearing Price",
            "Ancillary Service Required",
            "Total MW",
            "Assigned MW",
            "Self-Scheduled MW",
            "Interface Reserve Capability MW",
            "Demand Response MW Assigned",
            "Non-Synchronized Reserve MW Assigned",
        ]
        expected_series = {
            "PJM_RTO-Regulation Up",
            "PJM_RTO-Regulation Down",
            "PJM_RTO-Thirty Minutes Reserve",
            "PJM_RTO-Primary Reserve",
            "PJM_RTO-Synchronized Reserve",
            "MAD-Primary Reserve",
            "MAD-Synchronized Reserve",
        }
        by_interval = df.groupby("Interval Start")["Ancillary Service"]
        assert by_interval.size().index.tolist() == list(
            pd.date_range(start, end, freq="5min", inclusive="left"),
        )
        assert (by_interval.size() == len(expected_series)).all()
        assert all(labels == expected_series for labels in by_interval.agg(set))
        assert (df["Interval End"] - df["Interval Start"] == pd.Timedelta("5min")).all()
        assert set(df["Locale"]) == {
            "PJM RTO Reserve Zone",
            "Mid-Atlantic/Dominion Reserve Subzone",
        }
        regulation = df["Service Type"].isin(["Regulation Up", "Regulation Down"])
        assert df.loc[regulation, "Regulation Mileage Clearing Price"].notna().all()
        assert df.loc[~regulation, "Regulation Mileage Clearing Price"].isna().all()

    """get_as_market_results_real_time_hourly"""

    def test_get_as_market_results_real_time_hourly_historical_date(self):
        # Test a date before Sep 1, 2022
        past_date = pd.Timestamp("2022-08-15")
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_date) + pd.DateOffset(days=1)

        with pjm_vcr.use_cassette(
            "test_get_as_market_results_real_time_hourly_historical_date_2022-08-15.yaml",
        ):
            df = self.iso.get_as_market_results_real_time_hourly(past_date)

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_real_time_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

            # Verify hourly intervals
            interval_start = df.iloc[0, :]["Interval Start"]
            interval_end = df.iloc[0, :]["Interval End"]
            assert interval_end - interval_start == pd.Timedelta(hours=1)

    def test_get_as_market_results_real_time_hourly_rejects_end_after_cutoff(self):
        with pytest.raises(ValueError, match="End must be on or before"):
            self.iso.get_as_market_results_real_time_hourly("2022-08-31", "2022-09-02")

    def test_get_as_market_results_real_time_hourly_historical_range(self):
        # Test a date range before Sep 1, 2022
        past_date = pd.Timestamp("2022-08-10")
        past_end_date = past_date + pd.Timedelta(days=2)
        range_start = self.local_start_of_day(past_date)
        range_end = self.local_start_of_day(past_end_date)

        with pjm_vcr.use_cassette(
            "test_get_as_market_results_real_time_hourly_historical_range_2022-08-10_2022-08-13.yaml",
        ):
            df = self.iso.get_as_market_results_real_time_hourly(
                past_date,
                past_end_date,
            )

            self._check_pjm_response(
                df=df,
                expected_cols=self.expected_real_time_as_market_results_cols,
                start=range_start,
                end=range_end,
            )

            # Verify hourly intervals
            interval_start = df.iloc[0, :]["Interval Start"]
            interval_end = df.iloc[0, :]["Interval End"]
            assert interval_end - interval_start == pd.Timedelta(hours=1)

    def test_get_as_market_results_real_time_hourly_rejects_date_after_cutoff(self):
        # Test that dates on or after Sep 1, 2022 are rejected
        date_after_cutoff = pd.Timestamp("2022-09-02")

        with pytest.raises(ValueError, match="Date must be before"):
            self.iso.get_as_market_results_real_time_hourly(date_after_cutoff)

    def test_get_as_market_results_real_time_hourly_rejects_date_before_start(self):
        # Test that dates before the start date are rejected
        date_before_start = pd.Timestamp("2013-06-13")

        with pytest.raises(ValueError, match="Date must be on or after"):
            self.iso.get_as_market_results_real_time_hourly(date_before_start)

    def test_get_interconnection_queue(self):
        from gridstatus.base import _interconnection_columns

        with pjm_vcr.use_cassette("test_get_interconnection_queue.yaml"):
            queue = self.iso.get_interconnection_queue()
            # TODO: make sure datetime columns are right type
            assert isinstance(queue, pd.DataFrame)
            assert queue.shape[0] > 0
            assert set(_interconnection_columns).issubset(queue.columns)

    """get_load_metered_hourly"""

    def _check_load_metered_hourly(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "NERC Region",
            "Mkt Region",
            "Zone",
            "Load Area",
            "MW",
            "Is Verified",
        ]

        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

        assert set(df["Mkt Region"]) == {
            "WEST",
            "SOUTH",
            "MIDATL",
            "RTO",
        }

        assert set(df["NERC Region"]) == {"RFC", "SERC", "RTO"}

    def test_get_load_metered_hourly_historical_date(self):
        date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_load_metered_hourly_historical_date_{date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_metered_hourly(date)

            self._check_load_metered_hourly(df)
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval End"].max() == self.local_start_of_day(
                date,
            ) + pd.DateOffset(
                days=1,
            )

    def test_get_load_metered_hourly_historical_date_range(self) -> None:
        # PJM can take more than five days to publish metered load over holidays.
        date = pd.Timestamp("2026-12-14")
        end_date = date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_load_metered_hourly_historical_date_range_{date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_metered_hourly(date, end_date)

            self._check_load_metered_hourly(df)
            assert df["Interval Start"].min() == self.local_start_of_day(date)
            assert df["Interval End"].max() == self.local_start_of_day(end_date)

    """get_forecasted_generation_outages"""

    def _check_forecasted_gen_outages(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "RTO MW",
            "West MW",
            "Other MW",
        ]

        self._check_time_columns(
            df,
            instant_or_interval="interval",
            skip_column_named_time=True,
        )

    @pytest.mark.parametrize("date", ["today"])
    def test_get_forecasted_generation_outages_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_get_forecasted_generation_outages_{date}.yaml",
            ),
        ):
            start_date_local = self.local_today()
            expected_date = self.to_local_datetime(start_date_local)
            df = self.iso.get_forecasted_generation_outages(date)
            self._check_forecasted_gen_outages(df)
            assert (df["Publish Time"] == expected_date).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    def test_get_forecasted_generation_outages_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_forecasted_generation_outages_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_forecasted_generation_outages(past_date)
            self._check_forecasted_gen_outages(df)
            expected_date = self.to_local_datetime(past_date)

            assert (df["Publish Time"] == expected_date).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    @pytest.mark.parametrize(
        "date, end",
        [("2024-04-30 00:00:00-04:00", "2024-05-01 23:59:59-04:00")],
    )
    def test_get_forecasted_generation_outages_historical_range(self, date, end):
        expected_dates = {
            pd.Timestamp(date),
            pd.Timestamp(date) + pd.DateOffset(days=1),
        }

        with pjm_vcr.use_cassette(
            f"test_get_forecasted_generation_outages_historical_range_{pd.Timestamp(date).strftime('%Y-%m-%d')}_{pd.Timestamp(end).strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_forecasted_generation_outages(
                date,
                end,
            )
            self._check_forecasted_gen_outages(df)
            assert (df["Publish Time"].isin(expected_dates)).all()
            assert (
                df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
            ).all()

    @pytest.mark.parametrize(
        "date,end",
        test_dates,
    )
    def test_get_marginal_value_real_time_5_min(self, date, end):
        cassette_name = f"test_get_marginal_value_real_time_5_min_{date}_{end}.yaml"
        with pjm_vcr.use_cassette(cassette_name):
            result = self.iso.get_marginal_value_real_time_5_min(date=date, end=end)

            assert isinstance(result, pd.DataFrame)
            assert list(result.columns) == [
                "Interval Start",
                "Interval End",
                "Monitored Facility",
                "Contingency Facility",
                "Transmission Constraint Penalty Factor",
                "Limit Control Percentage",
                "Shadow Price",
            ]

            assert min(result["Interval Start"]).date() == pd.Timestamp(date).date()
            assert max(result["Interval End"]).date() <= pd.Timestamp(end).date()
            assert result["Monitored Facility"].dtype == object
            assert result["Contingency Facility"].dtype == object
            assert result["Shadow Price"].dtype in [np.int64, np.float64]
            assert result["Transmission Constraint Penalty Factor"].dtype in [
                np.int64,
                np.float64,
            ]
            assert result["Limit Control Percentage"].dtype in [np.int64, np.float64]

    @pytest.mark.parametrize(
        "date,end",
        test_dates,
    )
    def test_get_marginal_value_day_ahead_hourly(self, date, end):
        cassette_name = f"test_get_marginal_value_day_ahead_hourly_{date}_{end}.yaml"
        with pjm_vcr.use_cassette(cassette_name):
            result = self.iso.get_marginal_value_day_ahead_hourly(date=date, end=end)

            assert isinstance(result, pd.DataFrame)
            assert list(result.columns) == [
                "Interval Start",
                "Interval End",
                "Monitored Facility",
                "Contingency Facility",
                "Shadow Price",
            ]

            assert min(result["Interval Start"]).date() == pd.Timestamp(date).date()
            assert max(result["Interval End"]).date() <= pd.Timestamp(end).date()
            assert result["Monitored Facility"].dtype == object
            assert result["Contingency Facility"].dtype == object
            assert result["Shadow Price"].dtype in [np.int64, np.float64]

    @pytest.mark.parametrize(
        "date,end",
        test_dates,
    )
    def test_get_transmission_constraints_day_ahead_hourly(self, date, end):
        cassette_name = (
            f"test_get_transmission_constraints_day_ahead_hourly_{date}_{end}.yaml"
        )
        with pjm_vcr.use_cassette(cassette_name):
            result = self.iso.get_transmission_constraints_day_ahead_hourly(
                date=date,
                end=end,
            )

            assert isinstance(result, pd.DataFrame)
            assert list(result.columns) == [
                "Interval Start",
                "Interval End",
                "Duration",
                "Day Ahead Congestion Event",
                "Monitored Facility",
                "Contingency Facility",
            ]

            assert min(result["Interval Start"]).date() == pd.Timestamp(date).date()
            assert max(result["Interval End"]).date() <= pd.Timestamp(end).date()
            assert result["Day Ahead Congestion Event"].dtype == object
            assert result["Monitored Facility"].dtype == object
            assert result["Contingency Facility"].dtype == object
            assert result["Duration"].dtype in [np.int64, np.float64]

    def test_get_settlements_verified_lmp_5_min_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=30)
        end = start + pd.Timedelta(hours=4)

        with pjm_vcr.use_cassette(
            f"test_get_settlements_verified_lmp_5_min_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_settlements_verified_lmp_5_min(start=start, end=end)

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location Id",
                "Location Name",
                "Location Type",
                "Voltage",
                "Equipment",
                "Zone",
                "LMP",
                "Energy",
                "Congestion",
                "Loss",
            ]

            assert df["Interval Start"].min() == start
            assert df["Interval End"].max() == end
            assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
                minutes=5,
            )

    def test_get_settlements_verified_lmp_hourly_date_range(self):
        # PJM posts each month on the fifth business day of the next month
        start = self.local_start_of_today() - pd.DateOffset(days=45)
        end = start + pd.Timedelta(hours=4)
        with pjm_vcr.use_cassette(
            f"test_get_settlements_verified_lmp_hourly_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_settlements_verified_lmp_hourly(start=start, end=end)

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Location Id",
                "Location Name",
                "Location Type",
                "Voltage",
                "Equipment",
                "Zone",
                "LMP RT",
                "Energy RT",
                "Congestion RT",
                "Loss RT",
                "LMP DA",
                "Energy DA",
                "Congestion DA",
                "Loss DA",
            ]

            assert df["Interval Start"].min() == start
            assert df["Interval End"].max() == end
            assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
                hours=1,
            )

    def test_get_day_ahead_demand_bids_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=30)
        end = start + pd.Timedelta(hours=4)

        with pjm_vcr.use_cassette(
            f"test_get_day_ahead_demand_bids_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_day_ahead_demand_bids(start=start, end=end)

            assert df.columns.tolist() == [
                "Interval Start",
                "Interval End",
                "Area",
                "Demand Bid",
            ]

            assert df["Interval Start"].min() == start
            assert df["Interval End"].max() == end
            assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(
                hours=1,
            )

    def test_get_area_control_error_date_range(self):
        date = self.local_start_of_today() - pd.Timedelta(days=5)
        end = date + pd.Timedelta(days=2)
        """Test getting area control error data for a date range"""
        with pjm_vcr.use_cassette(
            f"test_get_area_control_error_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_area_control_error(date=date, end=end)

            assert isinstance(df, pd.DataFrame)
            assert df.columns.tolist() == [
                "Time",
                "Area Control Error",
            ]

            assert df["Area Control Error"].dtype in [np.float64, np.int64]
            assert df["Time"].min().date() == pd.Timestamp(date).date()

    @pytest.mark.parametrize("date", ["today"])
    def test_get_area_control_error_today(self, date: str):
        """Test getting area control error data for today"""
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_area_control_error_{date}.yaml"),
        ):
            df = self.iso.get_area_control_error(date)

            assert isinstance(df, pd.DataFrame)
            assert df.columns.tolist() == [
                "Time",
                "Area Control Error",
            ]

            assert df["Area Control Error"].dtype in [np.float64, np.int64]
            assert df["Time"].min() <= self.local_start_of_today() + pd.Timedelta(
                seconds=15,
            )
            assert df["Time"].max() <= self.local_start_of_today() + pd.DateOffset(
                days=1,
            )

    """get_dispatched_reserves_prelim"""

    expected_dispatched_reserves_prelim_cols = [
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

    expected_reserve_areas = [
        "PJM RTO Reserve Zone",
        "Mid-Atlantic/Dominion Reserve Subzone",
    ]
    expected_ancillary_services = [
        "MAD-Primary Reserve",
        "MAD-Synchronized Reserve",
        "PJM_RTO-Primary Reserve",
        "PJM_RTO-Synchronized Reserve",
        "PJM_RTO-Thirty-Minute Reserve",
    ]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_dispatched_reserves_prelim_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_get_dispatched_reserves_prelim_today_{date}.yaml",
            ),
        ):
            df = self.iso.get_dispatched_reserves_prelim(date)

            assert isinstance(df, pd.DataFrame)
            assert df.columns.tolist() == self.expected_dispatched_reserves_prelim_cols

            assert df["Interval Start"].min() >= self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() <= self.local_start_of_today() + pd.DateOffset(days=1)

            assert df["Ancillary Service"].dtype == object
            assert df["Area"].dtype == object
            assert set(df["Area"]) == set(self.expected_reserve_areas)
            assert set(df["Ancillary Service"]) == set(self.expected_ancillary_services)
            assert df["Reserve Type"].dtype == object
            assert df["Reserve Quantity"].dtype in [np.float64, np.int64]
            assert df["Reserve Requirement"].dtype in [np.float64, np.int64]
            assert df["Reliability Requirement"].dtype in [np.float64, np.int64]
            assert df["Extended Requirement"].dtype in [np.float64, np.int64]
            assert df["MW Adjustment"].dtype in [np.float64, np.int64]
            assert df["Market Clearing Price"].dtype in [np.float64, np.int64]
            assert df["Shortage Indicator"].dtype in [bool]

    def test_get_dispatched_reserves_prelim_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_dispatched_reserves_prelim_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_dispatched_reserves_prelim(past_date, past_end_date)

            assert isinstance(df, pd.DataFrame)
            assert df.columns.tolist() == self.expected_dispatched_reserves_prelim_cols

            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            assert df["Interval End"].max() <= self.local_start_of_day(
                past_end_date,
            ) + pd.DateOffset(days=1)

            assert df["Ancillary Service"].dtype == object
            assert df["Area"].dtype == object
            assert set(df["Area"]) == set(self.expected_reserve_areas)
            assert set(df["Ancillary Service"]) == set(self.expected_ancillary_services)
            assert df["Reserve Type"].dtype == object
            assert df["Reserve Quantity"].dtype in [np.float64, np.int64]
            assert df["Reserve Requirement"].dtype in [np.float64, np.int64]
            assert df["Reliability Requirement"].dtype in [np.float64, np.int64]
            assert df["Extended Requirement"].dtype in [np.float64, np.int64]
            assert df["MW Adjustment"].dtype in [np.float64, np.int64]
            assert df["Market Clearing Price"].dtype in [np.float64, np.int64]
            assert df["Shortage Indicator"].dtype in [bool]

    """get_dispatched_reserves_verified"""

    expected_dispatched_reserves_verified_cols = [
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

    def test_get_dispatched_reserves_verified_historical_range(self):
        # PJM posts these on business days, so a long weekend delays them
        past_date = self.local_today() - pd.Timedelta(days=10)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_dispatched_reserves_verified_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_dispatched_reserves_verified(past_date, past_end_date)

            assert isinstance(df, pd.DataFrame)
            assert (
                df.columns.tolist() == self.expected_dispatched_reserves_verified_cols
            )

            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            assert df["Interval End"].max() <= self.local_start_of_day(
                past_end_date,
            ) + pd.DateOffset(days=1)

            assert df["Ancillary Service"].dtype == object
            assert df["Area"].dtype == object
            assert set(df["Area"]) == set(self.expected_reserve_areas)
            assert set(df["Ancillary Service"]) == set(self.expected_ancillary_services)
            assert df["Reserve Type"].dtype == object
            assert df["Total Reserve"].dtype in [np.float64, np.int64]
            assert df["Reserve Requirement"].dtype in [np.float64, np.int64]
            assert df["Reliability Requirement"].dtype in [np.float64, np.int64]
            assert df["Extended Requirement"].dtype in [np.float64, np.int64]
            assert df["Additional Extended Requirement"].dtype in [np.float64, np.int64]
            assert df["Deficit"].dtype in [np.float64, np.int64]

    expected_regulation_market_monthly_cols = [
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

    def test_get_regulation_market_monthly_historical_range(self):
        past_date = self.local_today() - pd.DateOffset(months=3)
        past_end_date = past_date + pd.DateOffset(months=1)

        with pjm_vcr.use_cassette(
            f"test_get_regulation_market_monthly_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_regulation_market_monthly(past_date, past_end_date)

            assert isinstance(df, pd.DataFrame)
            assert df.columns.tolist() == self.expected_regulation_market_monthly_cols

            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            # Data is in 30-minute intervals, so last interval ends 30 min after midnight
            assert df["Interval End"].max() <= self.local_start_of_day(
                past_end_date,
            ) + pd.Timedelta(minutes=30)

            numeric_cols = [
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
            ]
            for col in numeric_cols:
                assert df[col].dtype in [np.float64, np.int64]

    def test_get_regulation_market_monthly_has_30_minute_intervals_from_october_2025(
        self,
    ):
        with pjm_vcr.use_cassette(
            "test_get_regulation_market_monthly_2025-09-30_2025-10-01.yaml",
        ):
            df = self.iso.get_regulation_market_monthly(
                pd.Timestamp("2025-09-30 22:00", tz=self.iso.default_timezone),
                pd.Timestamp("2025-10-01 01:00", tz=self.iso.default_timezone),
            )

        assert df["Interval Start"].dt.strftime("%m-%d %H:%M").tolist() == [
            "09-30 22:00",
            "09-30 23:00",
            "10-01 00:00",
            "10-01 00:30",
        ]
        assert (df["Interval End"] - df["Interval Start"]).tolist() == [
            pd.Timedelta(minutes=60),
            pd.Timedelta(minutes=60),
            pd.Timedelta(minutes=30),
            pd.Timedelta(minutes=30),
        ]

    expected_lmp_real_time_unverified_hourly_cols = [
        "Interval Start",
        "Interval End",
        "Location",
        "Location Type",
        "LMP",
        "Energy",
        "Congestion",
        "Loss",
    ]

    def _check_lmp_real_time_unverified_hourly(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_lmp_real_time_unverified_hourly_cols
        numeric_cols = ["LMP", "Energy", "Congestion", "Loss"]
        for col in numeric_cols:
            assert df[col].dtype in [np.float64, np.int64]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_lmp_real_time_unverified_hourly_latest(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(
                f"test_get_lmp_real_time_unverified_hourly_{date}.yaml",
            ),
        ):
            df = self.iso.get_lmp_real_time_unverified_hourly(
                date,
                location_type="hub",
            )

            self._check_lmp_real_time_unverified_hourly(df)
            assert set(df["Location Type"]) == {"HUB"}
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() <= self.local_start_of_today() + pd.DateOffset(days=1)

    def test_get_lmp_real_time_unverified_hourly_historical_range(self):
        past_date = self.local_start_of_today() - pd.DateOffset(days=4)
        past_end_date = past_date + pd.Timedelta(hours=2)

        with pjm_vcr.use_cassette(
            f"test_get_lmp_real_time_unverified_hourly_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_lmp_real_time_unverified_hourly(past_date, past_end_date)

            self._check_lmp_real_time_unverified_hourly(df)
            assert df["Interval Start"].min() == past_date
            assert df["Interval End"].max() == past_end_date

    @pytest.mark.parametrize(
        "locations, expected",
        [
            ("hubs", ["WESTERN HUB"]),
            ("zones", ["PSEG"]),
            (["PSEG", "WESTERN HUB"], ["PSEG", "WESTERN HUB"]),
            ("ALL", ["PSEG", "SUSQUEHA230 KV  L2", "WESTERN HUB"]),
            (None, ["PSEG", "SUSQUEHA230 KV  L2", "WESTERN HUB"]),
        ],
    )
    def test_get_lmp_real_time_unverified_hourly_locations(self, locations, expected):
        interval_start = pd.Timestamp("2026-12-20", tz=self.iso.default_timezone)
        rows = pd.DataFrame(
            {
                "Interval Start": interval_start,
                "Interval End": interval_start + pd.Timedelta(hours=1),
                "pnode_name": ["PSEG", "SUSQUEHA230 KV  L2", "WESTERN HUB"],
                "type": ["ZONE", "BUS", "HUB"],
                "total_lmp_rt": [30.0, 31.0, 32.0],
                "congestion_price_rt": [1.0, 2.0, 3.0],
                "marginal_loss_price_rt": [0.5, 0.5, 0.5],
            },
        )
        with mock.patch.object(self.iso, "_get_pjm_json", return_value=rows):
            df = self.iso.get_lmp_real_time_unverified_hourly(
                "2026-12-20",
                locations=locations,
            )

        self._check_lmp_real_time_unverified_hourly(df)
        assert sorted(df["Location"]) == expected

    """get_load_forecast_5_min"""

    def test_get_load_forecast_5_min_historical_range(self):
        past_date = self.local_start_of_today() - pd.DateOffset(days=8)
        past_end_date = past_date + pd.Timedelta(hours=1)
        with pjm_vcr.use_cassette(
            f"test_get_load_forecast_5_min_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_load_forecast_5_min(past_date, past_end_date)
            assert isinstance(df, pd.DataFrame)
            assert not df.empty
            assert df.columns.tolist() == self.load_forecast_columns
            assert df["Interval Start"].min() == past_date
            assert (
                df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
            ).all()
            assert df["Interval End"].max() == past_end_date + pd.Timedelta(hours=2)

    def test_get_load_forecast_5_min_intervals_are_five_minutes(self):
        rows = pd.DataFrame(
            {
                "evaluated_at_utc": ["2026-12-20T05:00:00"] * 2,
                "forecast_datetime_beginning_utc": [
                    "2026-12-20T05:00:00",
                    "2026-12-20T05:05:00",
                ],
                "forecast_datetime_ending_utc": [
                    "2026-12-20T05:05:00",
                    "2026-12-20T05:10:00",
                ],
                "forecast_area": ["RTO_COMBINED"] * 2,
                "forecast_load_mw": [90000.0, 90100.0],
            },
        )
        with mock.patch.object(self.iso, "_get_pjm_json", return_value=rows):
            df = self.iso.get_load_forecast_5_min("2026-12-20")

        assert df["Interval End"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-12-20 05:05", tz="UTC"),
            pd.Timestamp("2026-12-20 05:10", tz="UTC"),
        ]

    """get_regulation_prices_5_min"""

    regulation_prices_5_min_columns = [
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

    def test_get_regulation_prices_5_min_historical_range(self: "TestPJM") -> None:
        # The last trading interval ages out of PJM's rolling retention window.
        start = pd.Timestamp("2026-11-30 23:55", tz=self.iso.default_timezone)
        end = start + pd.Timedelta(minutes=5)
        last_row = {
            "datetime_beginning_utc": "2026-12-01T04:55:00",
            "area": "PJM_RTO",
            "reserve_quantity": 750.0,
            "reserve_requirement": 750.0,
            "market_clearing_price": 25.35,
            "market_capped_clearing_price": 25.35,
            "capability_clearing_price": 25.24,
            "performance_clearing_price": 0.11,
        }
        with mock.patch.object(
            self.iso,
            "_data_miner_page",
            return_value={"items": [last_row], "totalRows": 1},
        ) as page:
            df = self.iso.get_regulation_prices_5_min(start, end)

        assert page.call_args.args[0] == "reg_prices"
        assert df.columns.tolist() == self.regulation_prices_5_min_columns
        assert df["Interval Start"].tolist() == [start]
        assert df["Interval End"].tolist() == [end]
        assert df["Market Clearing Price"].tolist() == [25.35]

    @pytest.mark.parametrize(
        ("start", "end"),
        [
            ("2026-12-01", None),
            ("2026-12-01T05:00:00Z", "2026-12-01T05:05:00Z"),
            ("2026-11-30 23:55", "2026-12-01 00:05"),
        ],
    )
    def test_get_regulation_prices_5_min_rejects_retired_intervals(
        self: "TestPJM",
        start: str,
        end: str | None,
    ) -> None:
        with (
            mock.patch.object(self.iso, "_get_pjm_json") as fetch,
            pytest.raises(ValueError, match="get_regulation_prices_real_time_5_min"),
        ):
            self.iso.get_regulation_prices_5_min(start, end)
        fetch.assert_not_called()

    def test_get_regulation_prices_real_time_5_min(self: "TestPJM") -> None:
        # Keep the request inside PJM's rolling 30-day retention window.
        start = self.local_start_of_today() - pd.Timedelta(hours=12)
        end = start + pd.Timedelta(hours=1)
        with pjm_vcr.use_cassette(f"test_regulation_prices_real_time_{start:%F}.yaml"):
            df = self.iso.get_regulation_prices_real_time_5_min(start, end)

        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Area",
            "Regulation Type",
            "Total Regulation MW",
            "Regulation Requirement",
            "Regulation Market Clearing Price",
            "Regulation Market Capped Clearing Price",
            "Regulation Capability Clearing Price",
            "Regulation Mileage Clearing Price",
        ]
        assert df["Interval Start"].nunique() > 1
        assert df["Interval Start"].min() >= start
        assert df["Interval End"].max() <= end
        assert (df["Interval End"] - df["Interval Start"] == pd.Timedelta("5min")).all()
        assert not df.duplicated(["Interval Start", "Area", "Regulation Type"]).any()
        directions = df.groupby(["Interval Start", "Area"])["Regulation Type"].agg(set)
        assert all(pair == {"Regulation Up", "Regulation Down"} for pair in directions)
        assert df.iloc[:, 4:].apply(pd.api.types.is_numeric_dtype).all()

    """get_tie_flows_5_min"""

    expected_tie_flows_5_min_cols = [
        "Interval Start",
        "Interval End",
        "Tie Flow Name",
        "Actual",
        "Scheduled",
    ]

    def _check_tie_flows_5_min(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_tie_flows_5_min_cols
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(minutes=5)
        ).all()
        assert df["Tie Flow Name"].dtype == object
        assert df["Actual"].dtype in [np.float64, np.int64]
        assert df["Scheduled"].dtype in [np.float64, np.int64]

    @pytest.mark.parametrize("date", ["today"])
    def test_get_tie_flows_5_min_today(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_tie_flows_5_min_{date}.yaml"),
        ):
            df = self.iso.get_tie_flows_5_min(date)
            self._check_tie_flows_5_min(df)
            assert df["Interval Start"].min() == self.local_start_of_today()
            assert df[
                "Interval End"
            ].max() <= self.local_start_of_today() + pd.DateOffset(days=1)

    def test_get_tie_flows_5_min_historical_date(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        with pjm_vcr.use_cassette(
            f"test_get_tie_flows_5_min_historical_date_{past_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_tie_flows_5_min(past_date)
            self._check_tie_flows_5_min(df)
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(
                past_date,
            ) + pd.DateOffset(days=1)

    def test_get_tie_flows_5_min_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=5)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_tie_flows_5_min_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_tie_flows_5_min(past_date, past_end_date)
            self._check_tie_flows_5_min(df)
            assert df["Interval Start"].min() == self.local_start_of_day(past_date)
            assert df["Interval End"].max() == self.local_start_of_day(past_end_date)

    """get_instantaneous_dispatch_rates"""

    def _check_instantaneous_dispatch_rates(self, df):
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Zone",
            "Instantaneous Dispatch Rate",
        ]

        assert (
            (df["Interval End"] - df["Interval Start"]) == pd.Timedelta(seconds=15)
        ).all()
        assert df["Zone"].dtype == object
        assert df["Instantaneous Dispatch Rate"].dtype == np.float64

    def test_get_instantaneous_dispatch_rates_today(self):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette("test_get_instantaneous_dispatch_rates_today.yaml"),
        ):
            df = self.iso.get_instantaneous_dispatch_rates("today")
            self._check_instantaneous_dispatch_rates(df)

            # The minimum interval start should be within 15 seconds of the local start
            # of today
            assert (
                self.local_start_of_today()
                <= df["Interval Start"].min()
                <= self.local_start_of_today() + pd.Timedelta(seconds=15)
            )

            assert df[
                "Interval Start"
            ].max() < self.local_start_of_today() + pd.DateOffset(days=1)

    def test_get_instantaneous_dispatch_rates_last_ten_minutes(self):
        end = self.local_now()
        start = end - pd.Timedelta(minutes=10)
        with pjm_vcr.use_cassette(
            "test_get_instantaneous_dispatch_rates_last_ten_minutes.yaml",
        ):
            df = self.iso.get_instantaneous_dispatch_rates(start, end)

        self._check_instantaneous_dispatch_rates(df)
        assert df["Interval Start"].min() >= start.floor("min")
        # The newest rate should be within 30 seconds of the requested end
        assert end - pd.Timedelta(seconds=30) <= df["Interval Start"].max() < end

    def test_get_instantaneous_dispatch_rates_date_range(self):
        start = self.local_start_of_today() - pd.DateOffset(days=2)
        end = start + pd.Timedelta(hours=4)

        with pjm_vcr.use_cassette(
            f"test_get_instantaneous_dispatch_rates_date_range_{start.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_instantaneous_dispatch_rates(start, end)
            self._check_instantaneous_dispatch_rates(df)

            # Minimum interval start should be within 15 seconds of the start date
            assert (
                start <= df["Interval Start"].min() <= start + pd.Timedelta(seconds=15)
            )

            # Maximum interval start should be within 15 seconds of the end date
            assert end - pd.Timedelta(seconds=15) <= df["Interval Start"].max() <= end

    def _check_hourly_net_exports_by_state(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "State",
            "Net Interchange",
        ]
        assert not df.empty
        assert df["Interval Start"].is_monotonic_increasing

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_hourly_net_exports_by_state_historical_date_range(self, date, end):
        with pjm_vcr.use_cassette(
            f"test_get_hourly_net_exports_by_state_{date}_{end}.yaml",
        ):
            df = self.iso.get_hourly_net_exports_by_state(date, end)
            self._check_hourly_net_exports_by_state(df)
            assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
            assert df["Interval End"].max().date() <= pd.Timestamp(
                end,
            ).date() + pd.Timedelta(days=1)

    def _check_hourly_transfer_limits_and_flows(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Transfer Limit Area",
            "Average Transfers",
            "Average Transfer Limit",
        ]
        assert not df.empty

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_hourly_transfer_limits_and_flows_historical_date_range(
        self,
        date,
        end,
    ):
        with pjm_vcr.use_cassette(
            f"test_get_hourly_transfer_limits_and_flows_{date}_{end}.yaml",
        ):
            df = self.iso.get_hourly_transfer_limits_and_flows(date, end)
            self._check_hourly_transfer_limits_and_flows(df)
            assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
            assert df["Interval End"].max().date() <= pd.Timestamp(end).date()

    def _check_actual_and_scheduled_interchange_summary(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Tie Line",
            "Actual Flow",
            "Scheduled Flow",
            "Inadvertent Flow",
        ]
        assert not df.empty

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_actual_and_scheduled_interchange_summary_historical_date_range(
        self,
        date,
        end,
    ):
        with pjm_vcr.use_cassette(
            f"test_get_actual_and_scheduled_interchange_summary_{date}_{end}.yaml",
        ):
            df = self.iso.get_actual_and_scheduled_interchange_summary(date, end)
            self._check_actual_and_scheduled_interchange_summary(df)
            assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
            assert df["Interval End"].max().date() <= pd.Timestamp(
                end,
            ).date() + pd.Timedelta(days=1)

    def _check_scheduled_interchange_real_time(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Tie Line",
            "Hourly Net Tie Schedule",
        ]
        assert not df.empty
        assert df["Interval Start"].is_monotonic_increasing

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_scheduled_interchange_real_time_historical_date_range(self, date, end):
        with pjm_vcr.use_cassette(
            f"test_get_scheduled_interchange_real_time_{date}_{end}.yaml",
        ):
            df = self.iso.get_scheduled_interchange_real_time(date, end)
            self._check_scheduled_interchange_real_time(df)
            assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
            assert df["Interval End"].max().date() <= pd.Timestamp(
                end,
            ).date() + pd.Timedelta(days=1)

    def _check_interface_flows_and_limits_day_ahead(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Interface Limit Name",
            "Flow",
            "Limit",
        ]
        assert not df.empty

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_interface_flows_and_limits_day_ahead_historical_date_range(
        self,
        date,
        end,
    ):
        with pjm_vcr.use_cassette(
            f"test_get_interface_flows_and_limits_day_ahead_{date}_{end}.yaml",
        ):
            df = self.iso.get_interface_flows_and_limits_day_ahead(date, end)
            self._check_interface_flows_and_limits_day_ahead(df)
            assert df["Interval Start"].min().date() == pd.Timestamp(date).date()
            assert df["Interval End"].max().date() <= pd.Timestamp(
                end,
            ).date() + pd.Timedelta(days=1)

    def _check_projected_peak_tie_flow(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Projected Peak Time",
            "Interface",
            "Scheduled Tie Flow",
        ]
        assert not df.empty

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_projected_peak_tie_flow_historical_date_range(self, date, end):
        with pjm_vcr.use_cassette(
            f"test_get_projected_peak_tie_flow_{date}_{end}.yaml",
        ):
            df = self.iso.get_projected_peak_tie_flow(date, end)
            self._check_projected_peak_tie_flow(df)

    """get_actual_operational_statistics"""

    def _check_actual_operational_statistics(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Publish Time",
            "Area",
            "Area Load Forecast",
            "Actual Load",
            "Dispatch Rate",
        ]
        assert not df.empty
        assert df["Area"].dtype == object
        assert df["Area Load Forecast"].dtype in [np.float64, np.int64]
        assert df["Actual Load"].dtype in [np.float64, np.int64]
        assert df["Dispatch Rate"].dtype in [np.float64, np.int64]

    @pytest.mark.parametrize("date, end", test_dates)
    def test_get_actual_operational_statistics_historical_date_range(self, date, end):
        with pjm_vcr.use_cassette(
            f"test_get_actual_operational_statistics_{date}_{end}.yaml",
        ):
            df = self.iso.get_actual_operational_statistics(date, end)
            self._check_actual_operational_statistics(df)
            expected_start_date = pd.Timestamp(date).date() - pd.Timedelta(days=1)
            assert df["Interval Start"].min().date() == expected_start_date
            assert df["Interval End"].max().date() <= pd.Timestamp(
                end,
            ).date() - pd.Timedelta(days=1)

    """get_pricing_nodes"""

    def _check_pricing_nodes(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Pricing Node ID",
            "Pricing Node Name",
            "Pricing Node Type",
            "Pricing Node SubType",
            "Zone",
            "Voltage Level",
            "Effective Date",
            "Termination Date",
        ]
        assert not df.empty
        assert df["Pricing Node ID"].dtype in [np.int64, np.float64]
        assert df["Pricing Node Name"].dtype == object
        assert df["Pricing Node Type"].dtype == object
        assert df["Zone"].dtype == object

    @pytest.mark.parametrize("as_of", ["now", None])
    def test_get_pricing_nodes_as_of(self, as_of):
        with pjm_vcr.use_cassette(f"test_get_pricing_nodes_as_of_{as_of}.yaml"):
            df = self.iso.get_pricing_nodes(as_of=as_of)
            self._check_pricing_nodes(df)
            if as_of == "now":
                # Should filter out terminated records
                assert (
                    df["Termination Date"].isna()
                    | (
                        df["Termination Date"]
                        > pd.Timestamp.now(tz=self.iso.default_timezone)
                    )
                ).all()

    def test_get_pricing_nodes_with_specific_date(self):
        specific_date = pd.Timestamp("2024-01-01", tz=self.iso.default_timezone)
        with pjm_vcr.use_cassette(
            f"test_get_pricing_nodes_specific_date_{specific_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_pricing_nodes(as_of=specific_date)
            self._check_pricing_nodes(df)
            # Should filter out records terminated before the specific date
            assert (
                df["Termination Date"].isna() | (df["Termination Date"] > specific_date)
            ).all()

    @pytest.mark.parametrize(
        "method",
        [
            "get_pricing_nodes",
            "get_reserve_subzone_resources",
            "get_reserve_subzone_buses",
            "get_weight_average_aggregation_definition",
        ],
    )
    def test_as_of_now_is_the_current_eastern_time(self, method):
        class ReachedFilter(Exception):
            pass

        with (
            mock.patch.object(self.iso, "_get_pjm_json", return_value=pd.DataFrame()),
            mock.patch.object(
                self.iso,
                "_filter_active_records",
                side_effect=ReachedFilter,
            ) as mock_filter,
            pytest.raises(ReachedFilter),
        ):
            getattr(self.iso, method)(as_of="now")

        as_of = mock_filter.call_args.args[1]
        assert abs(as_of - pd.Timestamp.now(tz="UTC")) < pd.Timedelta(minutes=1)

    """get_reserve_subzone_resources"""

    def _check_reserve_subzone_resources(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Resource ID",
            "Resource Name",
            "Resource Type",
            "Zone",
            "Subzone",
            "Effective Date",
            "Termination Date",
        ]
        assert not df.empty
        assert df["Resource ID"].dtype in [object, np.int64, np.float64]
        assert df["Resource Name"].dtype == object
        assert df["Resource Type"].dtype == object
        assert df["Subzone"].dtype == object
        assert df["Zone"].dtype == object

    @pytest.mark.parametrize("as_of", ["now", None])
    def test_get_reserve_subzone_resources_as_of(self, as_of):
        with pjm_vcr.use_cassette(
            f"test_get_reserve_subzone_resources_as_of_{as_of}.yaml",
        ):
            df = self.iso.get_reserve_subzone_resources(as_of=as_of)
            self._check_reserve_subzone_resources(df)
            if as_of == "now":
                # Should filter out terminated records
                assert (
                    df["Termination Date"].isna()
                    | (
                        df["Termination Date"]
                        > pd.Timestamp.now(tz=self.iso.default_timezone)
                    )
                ).all()

    def test_get_reserve_subzone_resources_with_specific_date(self):
        specific_date = pd.Timestamp("2024-01-01", tz=self.iso.default_timezone)
        with pjm_vcr.use_cassette(
            f"test_get_reserve_subzone_resources_specific_date_{specific_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_reserve_subzone_resources(as_of=specific_date)
            self._check_reserve_subzone_resources(df)
            # Should filter out records terminated before the specific date
            assert (
                df["Termination Date"].isna() | (df["Termination Date"] > specific_date)
            ).all()

    """get_reserve_subzone_buses"""

    def _check_reserve_subzone_buses(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Pricing Node ID",
            "Pricing Node Name",
            "Pricing Node Type",
            "Subzone",
            "Effective Date",
            "Termination Date",
        ]
        assert not df.empty
        assert df["Pricing Node ID"].dtype in [np.int64, np.float64]
        assert df["Pricing Node Name"].dtype == object
        assert df["Pricing Node Type"].dtype == object
        assert df["Subzone"].dtype == object

    @pytest.mark.parametrize("as_of", ["now", None])
    def test_get_reserve_subzone_buses_as_of(self, as_of):
        with pjm_vcr.use_cassette(f"test_get_reserve_subzone_buses_as_of_{as_of}.yaml"):
            df = self.iso.get_reserve_subzone_buses(as_of=as_of)
            self._check_reserve_subzone_buses(df)
            if as_of == "now":
                # Should filter out terminated records
                assert (
                    df["Termination Date"].isna()
                    | (
                        df["Termination Date"]
                        > pd.Timestamp.now(tz=self.iso.default_timezone)
                    )
                ).all()

    def test_get_reserve_subzone_buses_with_specific_date(self):
        specific_date = pd.Timestamp("2024-01-01", tz=self.iso.default_timezone)
        with pjm_vcr.use_cassette(
            f"test_get_reserve_subzone_buses_specific_date_{specific_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_reserve_subzone_buses(as_of=specific_date)
            self._check_reserve_subzone_buses(df)
            # Should filter out records terminated before the specific date
            assert (
                df["Termination Date"].isna() | (df["Termination Date"] > specific_date)
            ).all()

    """get_weight_average_aggregation_definition"""

    def _check_weight_average_aggregation_definition(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Aggregate Node ID",
            "Aggregate Node Name",
            "Bus Node ID",
            "Bus Node Name",
            "Bus Node Factor",
            "Effective Date",
            "Termination Date",
        ]
        assert not df.empty
        assert df["Aggregate Node ID"].dtype in [np.int64, np.float64]
        assert df["Aggregate Node Name"].dtype == object
        assert df["Bus Node ID"].dtype in [np.int64, np.float64]
        assert df["Bus Node Name"].dtype == object
        assert df["Bus Node Factor"].dtype in [np.float64, np.int64]

    def test_get_weight_average_aggregation_definition(self):
        """The whole feed is about a million rows and takes over a minute, so ask
        for one aggregate that has both current and terminated records."""
        fetch = self.iso._get_pjm_json
        atsi_generation_hub = 116013751

        def fetch_one_aggregate(endpoint, *args, params, **kwargs):
            return fetch(
                endpoint,
                *args,
                params=params | {"agg_pnode_id": atsi_generation_hub},
                **kwargs,
            )

        specific_date = pd.Timestamp("2024-01-01", tz=self.iso.default_timezone)

        with (
            pjm_vcr.use_cassette(
                "test_get_weight_average_aggregation_definition.yaml",
            ),
            mock.patch.object(
                self.iso,
                "_get_pjm_json",
                side_effect=fetch_one_aggregate,
            ),
        ):
            everything = self.iso.get_weight_average_aggregation_definition()
            current = self.iso.get_weight_average_aggregation_definition(as_of="now")
            dated = self.iso.get_weight_average_aggregation_definition(
                as_of=specific_date,
            )

        for df in [everything, current, dated]:
            self._check_weight_average_aggregation_definition(df)

        now = pd.Timestamp.now(tz=self.iso.default_timezone)
        for df, as_of in [(current, now), (dated, specific_date)]:
            assert len(df) < len(everything)
            assert (
                df["Termination Date"].isna() | (df["Termination Date"] > as_of)
            ).all()

    """get_generation_capacity_daily"""

    expected_generation_capacity_daily_cols = [
        "Interval Start",
        "Interval End",
        "Economic Max MW",
        "Emergency Max MW",
        "Total Committed MW",
    ]

    def _check_generation_capacity_daily(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_generation_capacity_daily_cols
        assert not df.empty
        assert df["Economic Max MW"].dtype in [np.float64, np.int64]
        assert df["Emergency Max MW"].dtype in [np.float64, np.int64]
        assert df["Total Committed MW"].dtype in [np.float64, np.int64]

    def test_get_generation_capacity_daily_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_generation_capacity_daily_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_generation_capacity_daily(past_date, past_end_date)
            self._check_generation_capacity_daily(df)
            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            assert df["Interval End"].max() <= self.local_start_of_day(past_end_date)

    def test_get_generation_capacity_daily_end_is_exclusive(self):
        rows = pd.DataFrame(
            {
                "bid_datetime_beginning_utc": [
                    "2026-12-21T04:00:00",
                    "2026-12-21T05:00:00",
                ],
                "eco_max": [150000.0, 151000.0],
                "emerg_max": [160000.0, 161000.0],
                "total_committed": [110000.0, 111000.0],
            },
        )
        with mock.patch.object(self.iso, "_get_pjm_json", return_value=rows):
            df = self.iso.get_generation_capacity_daily("2026-12-20", "2026-12-21")

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-12-20 23:00", tz=self.iso.default_timezone),
        ]

    def test_get_generation_capacity_daily_only_row_at_end(self):
        rows = pd.DataFrame(
            {
                "bid_datetime_beginning_utc": ["2026-12-26T12:00:00"],
                "eco_max": [150000.0],
                "emerg_max": [160000.0],
                "total_committed": [110000.0],
            },
        )
        with (
            mock.patch.object(self.iso, "_get_pjm_json", return_value=rows),
            pytest.raises(NoDataFoundException),
        ):
            self.iso.get_generation_capacity_daily(
                "2026-12-26 06:30",
                "2026-12-26 07:00",
            )

    """get_cleared_virtuals_daily"""

    expected_cleared_virtuals_daily_cols = [
        "Interval Start",
        "Interval End",
        "Dec MW",
        "Inc MW",
        "UTC MW",
    ]

    def _check_cleared_virtuals_daily(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_cleared_virtuals_daily_cols
        assert not df.empty
        assert df["Dec MW"].dtype in [np.float64, np.int64]
        assert df["Inc MW"].dtype in [np.float64, np.int64]
        assert df["UTC MW"].dtype in [np.float64, np.int64]
        assert (
            df["Interval End"] == df["Interval Start"] + pd.DateOffset(days=1)
        ).all()

    @pytest.mark.parametrize("date", ["today"])
    def test_get_cleared_virtuals_daily_latest(self, date):
        with (
            self.travel_to_yesterday(hours=12),
            pjm_vcr.use_cassette(f"test_get_cleared_virtuals_daily_{date}.yaml"),
        ):
            df = self.iso.get_cleared_virtuals_daily(date)
            self._check_cleared_virtuals_daily(df)
            assert df["Interval Start"].min() >= self.local_start_of_today()

    def test_get_cleared_virtuals_daily_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=10)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_cleared_virtuals_daily_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_cleared_virtuals_daily(past_date, past_end_date)
            self._check_cleared_virtuals_daily(df)
            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            assert df["Interval End"].max() <= self.local_start_of_day(past_end_date)

    def test_get_cleared_virtuals_daily_end_is_exclusive(self):
        response = {
            "totalRows": 2,
            "items": [
                {
                    "day_ahead_market_date": f"2026-12-{day}T00:00:00",
                    "dec_mw": 146822.5,
                    "inc_mw": 130018.1,
                    "utc_mw": 186545.4,
                }
                for day in (20, 21)
            ],
        }
        with mock.patch.object(self.iso, "_get_json", return_value=response):
            df = self.iso.get_cleared_virtuals_daily("2026-12-20", "2026-12-21")

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-12-20", tz=self.iso.default_timezone),
        ]

    """get_inc_and_dec_bids_day_ahead_hourly"""

    expected_inc_and_dec_bids_day_ahead_hourly_cols = [
        "Interval Start",
        "Interval End",
        "Publish Time",
        "Price Point",
        "Inc MW",
        "Dec MW",
    ]

    def _check_inc_and_dec_bids_day_ahead_hourly(self, df):
        assert isinstance(df, pd.DataFrame)
        assert (
            df.columns.tolist() == self.expected_inc_and_dec_bids_day_ahead_hourly_cols
        )
        assert not df.empty
        assert pd.api.types.is_datetime64tz_dtype(df["Publish Time"])
        assert df["Price Point"].dtype in [np.float64, np.int64]
        assert df["Inc MW"].dtype in [np.float64, np.int64]
        assert df["Dec MW"].dtype in [np.float64, np.int64]
        assert (
            df["Interval End"] - df["Interval Start"] == pd.Timedelta(hours=1)
        ).all()

    def test_get_inc_and_dec_bids_day_ahead_hourly_historical_range(self):
        past_date = self.local_today() - pd.Timedelta(days=200)
        past_end_date = past_date + pd.Timedelta(days=2)
        with pjm_vcr.use_cassette(
            f"test_get_inc_and_dec_bids_day_ahead_hourly_historical_range_{past_date.strftime('%Y-%m-%d')}_{past_end_date.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_inc_and_dec_bids_day_ahead_hourly(
                past_date,
                past_end_date,
            )
            self._check_inc_and_dec_bids_day_ahead_hourly(df)
            assert df["Interval Start"].min() >= self.local_start_of_day(past_date)
            assert df["Interval End"].max() <= self.local_start_of_day(past_end_date)

    def test_get_inc_and_dec_bids_day_ahead_hourly_end_is_exclusive(self):
        rows = pd.DataFrame(
            {
                "bid_datetime_beginning_utc": [
                    "2026-06-20T04:00:00",
                    "2026-06-20T05:00:00",
                ],
                "modified_datetime_utc": ["2026-11-01T04:00:00"] * 2,
                "price_point": [10.0, 10.0],
                "inc_mw": [1.0, 2.0],
                "dec_mw": [3.0, 4.0],
            },
        )
        with mock.patch.object(self.iso, "_get_pjm_json", return_value=rows):
            df = self.iso.get_inc_and_dec_bids_day_ahead_hourly(
                "2026-06-20 00:00",
                "2026-06-20 01:00",
            )

        assert df["Interval Start"].tolist() == [
            pd.Timestamp("2026-06-20", tz=self.iso.default_timezone),
        ]

    """get_sync_reserve_events"""

    expected_sync_reserve_events_cols = [
        "Interval Start",
        "Interval End",
        "Duration",
        "Duration Minutes",
        "Synchronized Reserve Zone",
        "Synchronized Subzone",
        "Percent Deployed",
    ]

    def _check_sync_reserve_events(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == self.expected_sync_reserve_events_cols
        assert not df.empty
        assert df["Duration"].dtype == object
        assert df["Duration Minutes"].dtype == np.int64
        assert df["Synchronized Reserve Zone"].dtype == object
        assert df["Synchronized Subzone"].dtype == object
        assert df["Percent Deployed"].dtype == np.float64

    def test_get_sync_reserve_events(self):
        with pjm_vcr.use_cassette("test_get_sync_reserve_events.yaml"):
            df = self.iso.get_sync_reserve_events()
            self._check_sync_reserve_events(df)

    """get_emergency_postings"""

    expected_emergency_postings_cols = [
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

    SAMPLE_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<ns2:EmergencyProcedures xmlns:ns2="http://www.pjm.com/external/schemas/emergencyprocedures/v1">
<EmergencyMessage>
<messageId>1</messageId>
<messageType>Test</messageType>
<postedTimestamp>2016-07-05T19:37Z</postedTimestamp>
<pjmDrill>false</pjmDrill>
<priority>Warning</priority>
<message>Hello</message>
<effectiveStartTime>2016-07-05T19:33Z</effectiveStartTime>
<effectiveEndTime>2016-07-06T04:18Z</effectiveEndTime>
<applicableStartTime>2016-07-06T08:00Z</applicableStartTime>
<applicableEndTime>2016-07-07T03:59Z</applicableEndTime>
<Region><regionName>AEP</regionName><regionType>Control Area</regionType></Region>
</EmergencyMessage>
</ns2:EmergencyProcedures>"""

    def _get_emergency_postings_from_xml(self, xml_bytes, date):
        mock_response = mock.Mock()
        mock_response.content = xml_bytes
        with mock.patch(
            "gridstatus.pjm.requests.get",
            return_value=mock_response,
        ):
            return self.iso.get_emergency_postings(date=date)

    def test_get_emergency_postings_columns(self):
        df = self._get_emergency_postings_from_xml(self.SAMPLE_XML, "2016-07-05")

        assert df.columns.tolist() == self.expected_emergency_postings_cols
        assert len(df) == 1
        assert df["Message ID"].iloc[0] == 1
        assert df["Region"].iloc[0] == "AEP"
        assert df["Message Type"].iloc[0] == "Test"
        assert not bool(df["Is Drill"].iloc[0])
        assert df["Priority"].iloc[0] == "Warning"
        assert isinstance(df["Effective Start"].dtype, pd.DatetimeTZDtype)
        assert str(df["Effective Start"].dt.tz) == str(self.iso.default_timezone)
        assert isinstance(df["Effective End"].dtype, pd.DatetimeTZDtype)
        assert isinstance(df["Applicable Start"].dtype, pd.DatetimeTZDtype)
        assert isinstance(df["Applicable End"].dtype, pd.DatetimeTZDtype)
        assert isinstance(df["Publish Time"].dtype, pd.DatetimeTZDtype)

    def test_get_emergency_postings_multi_region(self):
        xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<ns2:EmergencyProcedures xmlns:ns2="http://www.pjm.com/external/schemas/emergencyprocedures/v1">
<EmergencyMessage>
<messageId>99</messageId>
<messageType>Hot Weather Alert</messageType>
<postedTimestamp>2026-04-13T12:00Z</postedTimestamp>
<pjmDrill>false</pjmDrill>
<priority>Alert</priority>
<message>Body</message>
<effectiveStartTime>2026-04-13T12:00Z</effectiveStartTime>
<effectiveEndTime>2026-04-17T03:59Z</effectiveEndTime>
<applicableStartTime>2026-04-13T14:00Z</applicableStartTime>
<applicableEndTime>2026-04-17T03:59Z</applicableEndTime>
<Region><regionName>SOUTHERN</regionName></Region>
<Region><regionName>MIDATL</regionName></Region>
</EmergencyMessage>
</ns2:EmergencyProcedures>"""
        df = self._get_emergency_postings_from_xml(xml, "2026-04-13")

        assert len(df) == 2
        assert set(df["Region"]) == {"SOUTHERN", "MIDATL"}
        assert df["Message ID"].iloc[0] == 99
        assert not df["Is Drill"].any()

    def test_get_emergency_postings_is_drill(self):
        xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<ns2:EmergencyProcedures xmlns:ns2="http://www.pjm.com/external/schemas/emergencyprocedures/v1">
<EmergencyMessage>
<messageId>103331</messageId>
<messageType>Manual Load Dump Action - Capacity Emergency - NERC EEA 3</messageType>
<postedTimestamp>2021-11-03T17:45Z</postedTimestamp>
<pjmDrill>true</pjmDrill>
<pjmCP>true</pjmCP>
<priority>Action</priority>
<message>A Manual Load Dump Action of 2500 MW and an EEA3 have been requested.</message>
<effectiveStartTime>2021-11-03T17:45Z</effectiveStartTime>
<effectiveEndTime>2021-11-03T18:45Z</effectiveEndTime>
<applicableStartTime>2021-11-03T17:45Z</applicableStartTime>
<applicableEndTime>2021-11-03T18:45Z</applicableEndTime>
<Region><regionName>PJM-RTO</regionName><regionType>RTO</regionType></Region>
</EmergencyMessage>
</ns2:EmergencyProcedures>"""
        df = self._get_emergency_postings_from_xml(xml, "2021-11-03")

        assert len(df) == 1
        assert df["Message ID"].iloc[0] == 103331
        assert bool(df["Is Drill"].iloc[0]) is True
        assert (
            df["Message Type"].iloc[0]
            == "Manual Load Dump Action - Capacity Emergency - NERC EEA 3"
        )

    def test_get_emergency_postings_rest_date_range(self):
        mock_response = mock.Mock()
        mock_response.content = self.SAMPLE_XML
        mock_response.status_code = 200
        mock_response.headers = {"Content-Type": "application/xml"}
        mock_response.raise_for_status = mock.Mock()

        with mock.patch(
            "gridstatus.pjm.requests.get",
            return_value=mock_response,
        ) as mock_get:
            df = self.iso.get_emergency_postings(
                date="2016-01-01",
                end="2016-12-31",
            )

        mock_get.assert_called_once()
        assert mock_get.call_args.kwargs["params"] == {
            "start": "01-01-2016",
            "stop": "01-01-2017",
        }
        assert len(df) == 1
        assert df["Message ID"].iloc[0] == 1

    def test_get_emergency_postings_rest_empty(self):
        empty_xml = (
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b"<ns2:EmergencyProcedures "
            b'xmlns:ns2="http://www.pjm.com/external/schemas/emergencyprocedures/v1"/>'
        )
        mock_response = mock.Mock()
        mock_response.content = empty_xml
        mock_response.status_code = 200
        mock_response.headers = {"Content-Type": "application/xml"}
        mock_response.raise_for_status = mock.Mock()

        with mock.patch(
            "gridstatus.pjm.requests.get",
            return_value=mock_response,
        ):
            df = self.iso.get_emergency_postings(date="2026-01-01")

        assert df.empty
        assert df.columns.tolist() == self.expected_emergency_postings_cols

    def test_get_emergency_postings_rest_includes_postings_on_end_date(self):
        # PJM posted messages 105540 and 105541 on 2026-10-01. A range ending
        # partway through that day still returns them
        with pjm_vcr.use_cassette(
            "test_get_emergency_postings_rest_includes_postings_on_end_date.yaml",
        ):
            df = self.iso.get_emergency_postings(
                date="2026-09-21",
                end=pd.Timestamp("2026-10-01 22:00", tz=self.iso.default_timezone),
            )

        assert df.columns.tolist() == self.expected_emergency_postings_cols
        assert {105540, 105541} <= set(df["Message ID"])

    @pytest.mark.parametrize(
        "date, stop",
        [
            ("2026-03-08", "03-09-2026"),
            ("2026-11-01", "11-02-2026"),
        ],
    )
    def test_get_emergency_postings_rest_stops_the_day_after_a_dst_day(
        self,
        date,
        stop,
    ):
        mock_response = mock.Mock()
        mock_response.content = self.SAMPLE_XML
        with mock.patch(
            "gridstatus.pjm.requests.get",
            return_value=mock_response,
        ) as mock_get:
            self.iso.get_emergency_postings(date=date)

        assert mock_get.call_args.kwargs["params"]["stop"] == stop

    """get_voltage_limits"""

    def _check_voltage_limits(self, df):
        assert df.columns.tolist() == [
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
        assert not df.empty
        assert isinstance(df["Publish Time"].dtype, pd.DatetimeTZDtype)
        assert str(df["Publish Time"].dt.tz) == str(self.iso.default_timezone)
        assert df["Company"].dtype == object
        assert df["Voltage"].dtype == object
        assert df["Follow PJM"].dtype == object
        assert df["Station"].dtype == object
        assert df["Load Dump"].dtype in [np.float64, np.int64]
        assert df["Emergency Low"].dtype in [np.float64, np.int64]
        assert df["Normal Low"].dtype in [np.float64, np.int64]
        assert df["Normal High"].dtype in [np.float64, np.int64]
        assert df["Emergency High"].dtype in [np.float64, np.int64]
        assert df["Voltage Drop Warning Percent"].dtype in [np.float64, np.int64]
        assert df["Voltage Drop Limit Percent"].dtype in [np.float64, np.int64]

    def test_get_voltage_limits(self):
        """PJM has stopped serving this file, so parse a sample in its old layout."""
        content = (
            "TIMESTAMP: 2024-01-01 12:00:00\n"
            "\n"
            "Company,Voltage,Follow PJM,Station,Load Dump,Emergency Low(KV),"
            "Normal Low(KV),Normal High(KV),Emergency High(KV),"
            "Voltage Drop Warning(%),Voltage Drop Limit(%)\n"
            "AE,230 KV,Y,STATION,207,212,218,242,242,5,8\n"
        )
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("voltagelimits.csv", content)

        with mock.patch(
            "gridstatus.pjm.utils.get_zip_folder",
            return_value=zipfile.ZipFile(buffer),
        ):
            df = self.iso.get_voltage_limits()

        self._check_voltage_limits(df)
        assert df["Publish Time"].iloc[0] == pd.Timestamp(
            "2024-01-01 12:00",
            tz=self.iso.default_timezone,
        )

    """get_pai_intervals_5_min"""

    def _check_pai_intervals_5_min(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Performance Assessment Interval",
        ]
        assert not df.empty
        assert isinstance(df["Interval Start"].dtype, pd.DatetimeTZDtype)
        assert str(df["Interval Start"].dt.tz) == str(self.iso.default_timezone)
        assert isinstance(df["Interval End"].dtype, pd.DatetimeTZDtype)
        assert str(df["Interval End"].dt.tz) == str(self.iso.default_timezone)
        assert df["Performance Assessment Interval"].dtype == object

    def test_get_pai_intervals_5_min_historical_date_range(self):
        date = self.local_today() - pd.Timedelta(days=5)
        end = date + pd.Timedelta(days=1)
        with pjm_vcr.use_cassette(
            f"test_get_pai_intervals_5_min_historical_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_pai_intervals_5_min(date, end)
            self._check_pai_intervals_5_min(df)

            assert df["Interval Start"].min().date() >= date
            assert df["Interval End"].max().date() <= end + pd.Timedelta(days=1)

    """get_marginal_emission_rates_5_min"""

    def _check_marginal_emission_rates_5_min(self, df):
        assert isinstance(df, pd.DataFrame)
        assert df.columns.tolist() == [
            "Interval Start",
            "Interval End",
            "Pnode Name",
            "Pnode ID",
            "Marginal CO2 Rate",
            "Marginal SO2 Rate",
            "Marginal NOx Rate",
        ]
        assert not df.empty
        assert isinstance(df["Interval Start"].dtype, pd.DatetimeTZDtype)
        assert str(df["Interval Start"].dt.tz) == str(self.iso.default_timezone)
        assert isinstance(df["Interval End"].dtype, pd.DatetimeTZDtype)
        assert str(df["Interval End"].dt.tz) == str(self.iso.default_timezone)
        assert df["Pnode Name"].dtype == object
        assert df["Pnode ID"].dtype in [np.int64, np.float64]
        assert df["Marginal CO2 Rate"].dtype in [np.float64, np.int64]
        assert df["Marginal SO2 Rate"].dtype in [np.float64, np.int64]
        assert df["Marginal NOx Rate"].dtype in [np.float64, np.int64]

    def test_get_marginal_emission_rates_5_min_historical_date_range(
        self,
    ):
        date = self.local_start_of_today() - pd.Timedelta(days=10)
        end = date + pd.Timedelta(minutes=10)
        with pjm_vcr.use_cassette(
            f"test_get_marginal_emission_rates_5_min_historical_{date.strftime('%Y-%m-%d')}_{end.strftime('%Y-%m-%d')}.yaml",
        ):
            df = self.iso.get_marginal_emission_rates_5_min(date, end)
            self._check_marginal_emission_rates_5_min(df)
            assert df["Interval Start"].min() >= date
            assert df["Interval End"].max() <= end

    @pytest.mark.parametrize(
        "start, end",
        [
            # Entirely inside the daylight copy of the repeated 1 AM hour
            ("2026-11-01 05:00", "2026-11-01 05:10"),
            # From the daylight copy into the standard copy of 1 AM
            ("2026-11-01 05:55", "2026-11-01 06:05"),
        ],
    )
    def test_get_marginal_emission_rates_5_min_dst_end_window(self, start, end):
        start = pd.Timestamp(start, tz="UTC")
        end = pd.Timestamp(end, tz="UTC")
        with pjm_vcr.use_cassette(
            f"test_get_marginal_emission_rates_5_min_dst_end_window_{start.strftime('%Y-%m-%dT%H%M')}_{end.strftime('%Y-%m-%dT%H%M')}.yaml",
        ):
            df = self.iso.get_marginal_emission_rates_5_min(start, end)

        self._check_marginal_emission_rates_5_min(df)
        interval_starts = df["Interval Start"].dt.tz_convert("UTC").drop_duplicates()
        expected = pd.date_range(start, end, freq="5min", inclusive="left")
        assert sorted(interval_starts) == list(expected)


def test_marginal_emission_rates_split_at_the_archive_date_and_year_end():
    pjm = PJM(api_key="test")
    archive_date = pd.Timestamp("2026-06-26", tz=pjm.default_timezone)
    year_start = pd.Timestamp("2026-01-01", tz=pjm.default_timezone)
    ranges = []

    def fake(endpoint, start, params, end, **kwargs):
        ranges.append((start, end, "fields" in params))
        return pd.DataFrame(
            {
                "Interval Start": [start],
                "Interval End": [start + pd.Timedelta(minutes=5)],
                "pnode_name": ["PSEG"],
                "pnode_id": [51301],
                "marginal_co2_rate": [1.0],
                "marginal_so2_rate": [1.0],
                "marginal_nox_rate": [1.0],
            },
        )

    with (
        mock.patch.object(pjm, "_get_pjm_json", side_effect=fake),
        mock.patch(
            "gridstatus.decorators._get_pjm_archive_date",
            return_value=archive_date,
        ),
        mock.patch("gridstatus.pjm._get_pjm_archive_date", return_value=archive_date),
    ):
        pjm.get_marginal_emission_rates_5_min(
            year_start - pd.DateOffset(days=1),
            archive_date + pd.DateOffset(days=1),
        )

    # Only standard data accepts the fields parameter
    assert [has_fields for _, _, has_fields in ranges] == [False, False, True]
    assert [start for start, _, _ in ranges] == [
        year_start - pd.DateOffset(days=1),
        year_start,
        archive_date,
    ]
    assert ranges[0][1] < year_start
    assert ranges[1][1] < archive_date
    assert ranges[2][1] == archive_date + pd.DateOffset(days=1)


class TestPJMDataMinerWindowEnd:
    """_get_pjm_json returns the rows before ``end``, even when ``end`` is within a
    minute, and a window ending about now is never answered from the query cache."""

    endpoint = "area_control_error"
    params = {"fields": "datetime_beginning_utc,ace_mw"}
    rows_through_filter_end = [
        "2026-09-20T12:00:46",
        "2026-09-20T12:01:01",
        "2026-09-20T12:02:31",
        "2026-09-20T12:03:00",
    ]

    def _call(self, start, end, rows=None, **kwargs):
        pjm = PJM(api_key="test")
        calls = []

        def fake(url, params=None, headers=None):
            calls.append(params)
            items = [
                {"datetime_beginning_utc": row, "ace_mw": 1.0}
                for row in (rows or self.rows_through_filter_end)
            ]
            return {"totalRows": len(items), "items": items}

        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            df = pjm._get_pjm_json(
                self.endpoint,
                pd.Timestamp(start, tz="UTC"),
                self.params,
                end=pd.Timestamp(end, tz="UTC") if end else None,
                **kwargs,
            )
        return df, calls

    def test_end_within_a_minute_keeps_the_rows_before_it(self):
        df, calls = self._call("2026-09-20 12:00:46", "2026-09-20 12:02:40")

        assert calls[0]["datetime_beginning_utc"] == (
            "09/20/2026 12:00to09/20/2026 12:03"
        )
        assert df["Interval Start"].max() == pd.Timestamp(
            "2026-09-20 12:02:31",
            tz="UTC",
        )
        assert (
            df["Interval Start"]
            .dt.tz_convert("UTC")
            .lt(
                pd.Timestamp("2026-09-20 12:02:40", tz="UTC"),
            )
            .all()
        )

    def test_end_on_a_minute_drops_the_row_at_that_minute(self):
        df, calls = self._call("2026-09-20 12:00:46", "2026-09-20 12:03:00")

        assert calls[0]["datetime_beginning_utc"] == (
            "09/20/2026 12:00to09/20/2026 12:03"
        )
        assert df["Interval Start"].max() == pd.Timestamp(
            "2026-09-20 12:02:31",
            tz="UTC",
        )

    def test_only_row_at_end_is_no_data(self):
        with pytest.raises(NoDataFoundException, match="No data found"):
            self._call(
                "2026-12-26 11:30:00",
                "2026-12-26 12:00:00",
                rows=["2026-12-26T12:00:00"],
            )

    def test_end_in_the_repeated_hour_is_rounded_in_utc(self):
        df, calls = self._call(
            "2026-11-01 05:30:00",
            "2026-11-01 05:30:40",
            rows=["2026-11-01T05:30:16", "2026-11-01T06:30:16"],
        )

        assert calls[0]["datetime_beginning_utc"] == (
            "11/01/2026 05:30to11/01/2026 05:31"
        )
        assert df["Interval Start"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-11-01 05:30:16", tz="UTC"),
        ]

    def test_single_date_keeps_the_last_minute_of_the_day(self):
        df, calls = self._call(
            "2026-12-20 05:00:00",
            None,
            rows=["2026-12-21T04:58:46", "2026-12-21T04:59:46"],
        )

        assert calls[0]["datetime_beginning_utc"] == (
            "12/20/2026 05:00to12/21/2026 04:59:59"
        )
        assert df["Interval Start"].max() == pd.Timestamp(
            "2026-12-21 04:59:46",
            tz="UTC",
        )

    def test_range_ending_on_december_31_filters_on_eastern_time(self):
        _, calls = self._call(
            "2018-12-31 05:00:00",
            "2019-01-01 04:59:00",
            rows=["2018-12-31T05:00:00"],
        )

        assert calls[0]["datetime_beginning_ept"] == (
            "12/31/2018 00:00to12/31/2018 23:59"
        )
        assert "datetime_beginning_utc" not in calls[0]

    def test_publish_time_filter_keeps_the_interval_that_starts_at_end(self):
        df, calls = self._call(
            "2026-09-20 12:00:00",
            "2026-09-20 13:00:00",
            rows=["2026-09-20T12:00:00", "2026-09-20T13:00:00", "2026-09-20T14:00:00"],
            filter_timestamp_name="evaluated_at",
        )

        assert calls[0]["evaluated_at_utc"] == "09/20/2026 12:00to09/20/2026 13:00"
        assert df["Interval Start"].dt.tz_convert("UTC").tolist() == [
            pd.Timestamp("2026-09-20 12:00:00", tz="UTC"),
            pd.Timestamp("2026-09-20 13:00:00", tz="UTC"),
            pd.Timestamp("2026-09-20 14:00:00", tz="UTC"),
        ]

    def test_live_window_varies_the_query_with_one_request_per_pull(self):
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        row_counts = set()
        for _ in range(20):
            _, calls = self._call(now - pd.Timedelta(minutes=2), now)
            assert len(calls) == 1
            row_counts.add(calls[0]["rowCount"])

        assert len(row_counts) > 1
        assert all(
            gridstatus.pjm.DATA_MINER_MIN_LIVE_ROW_COUNT
            <= row_count
            <= gridstatus.pjm.DATA_MINER_MAX_ROW_COUNT
            for row_count in row_counts
        )

    def test_live_window_that_fits_in_one_page_stays_in_one_page(self):
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        rows = ["2026-09-20T12:00:00"] * gridstatus.pjm.DATA_MINER_MIN_LIVE_ROW_COUNT

        _, calls = self._call(now - pd.Timedelta(minutes=2), now, rows=rows)

        assert len(calls) == 1

    def test_past_window_keeps_the_maximum_page_size(self):
        _, calls = self._call("2026-09-20 12:00:00", "2026-09-20 12:03:00")

        assert calls[0]["rowCount"] == gridstatus.pjm.DATA_MINER_MAX_ROW_COUNT


class TestPJMDataMinerPagination:
    """_get_pjm_json pages by explicit startRow and rejects mixed snapshots."""

    endpoint = "agg_definitions"
    params = {"fields": "agg_pnode_id"}

    @staticmethod
    def _pages(total_rows: int, per_page_total_rows: dict[int, int] | None = None):
        """Fake _make_api_call serving ``total_rows`` numbered rows.

        ``per_page_total_rows`` overrides the ``totalRows`` a page reports, keyed
        by its startRow, to simulate a page served from an older result set.
        """
        calls = []

        def fake(url, params=None, headers=None):
            calls.append(params)
            start_row = params["startRow"]
            row_count = params["rowCount"]
            items = [
                {"agg_pnode_id": row}
                for row in range(start_row, min(start_row + row_count, total_rows + 1))
            ]
            reported = (per_page_total_rows or {}).get(start_row, total_rows)
            return {"totalRows": reported, "items": items}

        return fake, calls

    def test_pages_are_requested_by_start_row_without_next_links(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=5)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            df = pjm._get_pjm_json(self.endpoint, None, self.params, row_count=2)

        assert [call["startRow"] for call in calls] == [1, 3, 5]
        assert all(call["rowCount"] == 2 for call in calls)
        assert df["agg_pnode_id"].tolist() == [1, 2, 3, 4, 5]

    def test_unfiltered_query_draws_a_random_page_size(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=1)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            for _ in range(20):
                pjm._get_pjm_json(self.endpoint, None, self.params)

        sizes = {call["rowCount"] for call in calls}
        assert len(sizes) > 1
        assert all(
            gridstatus.pjm.DATA_MINER_MIN_RANDOM_ROW_COUNT
            <= size
            <= gridstatus.pjm.DATA_MINER_MAX_ROW_COUNT
            for size in sizes
        )

    def test_date_filtered_query_keeps_the_maximum_page_size(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=1)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            pjm._get_pjm_json(self.endpoint, "2026-09-20", self.params)

        assert calls[0]["rowCount"] == gridstatus.pjm.DATA_MINER_MAX_ROW_COUNT
        assert calls[0]["datetime_beginning_utc"] == (
            "09/20/2026 04:00to09/21/2026 03:59:59"
        )
        assert "datetime_beginning_ept" not in calls[0]

    def test_ept_only_filter_field_keeps_the_ept_filter(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=1)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            pjm._get_pjm_json(
                self.endpoint,
                "2026-09-20",
                self.params,
                filter_timestamp_name="generated_at",
            )

        assert calls[0]["generated_at_ept"] == "09/20/2026 00:00to09/20/2026 23:59"
        assert "generated_at_utc" not in calls[0]

    def test_mixed_snapshot_is_retried_once_then_rejected(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=5, per_page_total_rows={3: 4})
        with (
            mock.patch.object(pjm, "_make_api_call", side_effect=fake),
            pytest.raises(
                gridstatus.pjm.DataMinerSnapshotMismatch,
                match="4 total rows",
            ),
        ):
            pjm._get_pjm_json(self.endpoint, None, self.params, row_count=2)

        # Two attempts, each stopped at the second page.
        assert [call["startRow"] for call in calls] == [1, 3, 1, 3]

    def test_mixed_snapshot_succeeds_when_the_retry_is_consistent(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=5)
        stale_once = [True]

        def flaky(url, params=None, headers=None):
            response = fake(url, params=params, headers=headers)
            if stale_once[0] and params["startRow"] == 3:
                stale_once[0] = False
                return response | {"totalRows": 4}
            return response

        with mock.patch.object(pjm, "_make_api_call", side_effect=flaky):
            df = pjm._get_pjm_json(self.endpoint, None, self.params, row_count=2)

        assert df["agg_pnode_id"].tolist() == [1, 2, 3, 4, 5]
        assert [call["startRow"] for call in calls] == [1, 3, 1, 3, 5]

    def test_short_pull_is_rejected(self):
        pjm = PJM(api_key="test")

        def short(url, params=None, headers=None):
            return {"totalRows": 3, "items": [{"agg_pnode_id": 1}]}

        with (
            mock.patch.object(pjm, "_make_api_call", side_effect=short),
            pytest.raises(
                gridstatus.pjm.DataMinerSnapshotMismatch,
                match="returned 1 rows",
            ),
        ):
            pjm._get_pjm_json(self.endpoint, None, self.params, row_count=5)

    @pytest.mark.parametrize("row_count, is_whole_page", [(5, True), (3, False)])
    def test_more_rows_than_total_rows(self, row_count, is_whole_page):
        pjm = PJM(api_key="test")
        fake, _ = self._pages(total_rows=3, per_page_total_rows={1: 2})
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            if is_whole_page:
                df = pjm._get_pjm_json(
                    self.endpoint,
                    None,
                    self.params,
                    row_count=row_count,
                )
                assert df["agg_pnode_id"].tolist() == [1, 2, 3]
            else:
                with pytest.raises(gridstatus.pjm.DataMinerSnapshotMismatch):
                    pjm._get_pjm_json(
                        self.endpoint,
                        None,
                        self.params,
                        row_count=row_count,
                    )

    def test_single_page_varied_pull_is_checked_against_a_second_size(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=3)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            df = pjm._get_pjm_json(self.endpoint, None, self.params)

        assert len(calls) == 2
        assert [call["startRow"] for call in calls] == [1, 1]
        assert calls[0]["rowCount"] != calls[1]["rowCount"]
        assert df["agg_pnode_id"].tolist() == [1, 2, 3]

    def test_single_page_check_rejects_a_differing_copy(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=3)

        def differing(url, params=None, headers=None):
            response = fake(url, params=params, headers=headers)
            if len(calls) % 2 == 0:
                # Every second request is the check; serve it an older copy.
                response["items"][0] = {"agg_pnode_id": 99}
            return response

        with (
            mock.patch.object(pjm, "_make_api_call", side_effect=differing),
            pytest.raises(
                gridstatus.pjm.DataMinerSnapshotMismatch,
                match="second request",
            ),
        ):
            pjm._get_pjm_json(self.endpoint, None, self.params)

        assert len(calls) == 4

    def test_explicit_row_count_skips_the_single_page_check(self):
        pjm = PJM(api_key="test")
        fake, calls = self._pages(total_rows=3)
        with mock.patch.object(pjm, "_make_api_call", side_effect=fake):
            pjm._get_pjm_json(self.endpoint, None, self.params, row_count=10)

        assert len(calls) == 1


def test_projected_peak_tie_flow_ends_at_the_next_midnight_on_a_25_hour_day() -> None:
    pjm = PJM(api_key="test")
    served = pd.DataFrame(
        {
            "projected_peak_datetime_utc": ["2026-11-01T22:00:00"],
            "generated_at_ept": ["2026-11-01T05:00:00"],
            "interface": ["PJM RTO"],
            "scheduled_tie_flow": [100.0],
        },
    )

    with mock.patch.object(pjm, "_get_pjm_json", return_value=served):
        df = pjm.get_projected_peak_tie_flow("2026-11-01")

    assert df["Interval Start"].tolist() == [
        pd.Timestamp("2026-11-01", tz=pjm.default_timezone),
    ]
    assert df["Interval End"].tolist() == [
        pd.Timestamp("2026-11-02", tz=pjm.default_timezone),
    ]
