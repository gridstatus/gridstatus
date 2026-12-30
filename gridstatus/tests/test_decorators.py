import inspect
import threading
import time

import pandas as pd
import pytest
import requests
import time_machine

import gridstatus
from gridstatus import decorators
from gridstatus.decorators import FiveMinOffset, support_date_range
from gridstatus.ercot_api.ercot_api import ErcotAPI
from gridstatus.isone_api.isone_api import ISONEAPI
from gridstatus.miso_api import MISOAPI

# todo test other offsets


def test_five_min_offset():
    before_dst = pd.Timestamp("2024-03-10 01:55:00", tz="US/Central")
    after = before_dst + FiveMinOffset()
    assert after == pd.Timestamp("2024-03-10 03:00:00", tz="US/Central")

    # also test other direction

    before_std = pd.Timestamp("2024-11-03 00:55:00", tz="US/Central") + pd.Timedelta(
        hours=1,
    )
    after = before_std + FiveMinOffset()
    assert after == pd.Timestamp("2024-11-03 00:55:00", tz="US/Central") + pd.Timedelta(
        hours=1,
        minutes=5,
    )


class HourlySource:
    default_timezone = "US/Central"

    @support_date_range("HOUR_START")
    def get_hours(self, date, end=None, verbose=False):
        return pd.DataFrame({"Interval Start": [date], "Interval End": [end]})


def test_today_spans_the_fall_back_day():
    # 8:00 CST on November 1, 2026, a 25 hour day
    with time_machine.travel("2026-11-01T14:00:00Z", tick=False):
        df = HourlySource().get_hours("today")

    assert len(df) == 25
    assert df["Interval Start"].iloc[0] == pd.Timestamp(
        "2026-11-01 00:00:00-05:00",
    ).tz_convert("US/Central")
    assert df["Interval End"].iloc[-1] == pd.Timestamp(
        "2026-11-02 00:00:00-06:00",
    ).tz_convert("US/Central")


class ThirtyOneDaySource:
    default_timezone = "US/Pacific"

    @support_date_range("31D")
    def get_chunks(self, date, end=None, verbose=False):
        return pd.DataFrame({"Interval Start": [date], "Interval End": [end]})


@pytest.mark.parametrize(
    "start, end",
    [
        # Crosses the start of daylight saving time on March 10, 2024
        ("2024-01-01", "2024-07-01"),
        # Crosses the end of daylight saving time on November 3, 2024
        ("2024-09-01", "2025-01-01"),
    ],
)
def test_whole_day_chunks_stay_at_local_midnight_across_a_clock_change(start, end):
    df = ThirtyOneDaySource().get_chunks(start=start, end=end)

    starts = df["Interval Start"]
    assert (starts == starts.dt.normalize()).all()
    assert (starts.diff().dropna().dt.round("D") == pd.Timedelta(days=31)).all()
    # The chunks cover the range with no gap and no overlap
    assert starts.iloc[0] == pd.Timestamp(start, tz="US/Pacific")
    assert df["Interval End"].iloc[-1] == pd.Timestamp(end, tz="US/Pacific")
    assert (df["Interval End"].iloc[:-1].values == starts.iloc[1:].values).all()


def test_whole_day_chunks_move_a_skipped_local_time_forward():
    # 02:30 does not exist on March 10, 2024 in US/Pacific
    dates = decorators.date_range_maker(
        pd.Timestamp("2024-03-09 02:30", tz="US/Pacific"),
        pd.Timestamp("2024-03-12 02:30", tz="US/Pacific"),
        freq="1D",
    )

    assert dates == [
        pd.Timestamp("2024-03-10 03:00", tz="US/Pacific"),
        pd.Timestamp("2024-03-11 02:30", tz="US/Pacific"),
    ]


class DailySource:
    default_timezone = "US/Central"

    def __init__(self, days_in_flight=1, failing_day=None):
        # Each call waits until this many calls are running at the same time
        self.all_in_flight = threading.Barrier(days_in_flight)
        self.failing_day = failing_day
        self.kept_connections = []

    @support_date_range("DAY_START", allow_max_workers=True)
    def get_days(self, date, end=None, verbose=False):
        self.all_in_flight.wait(timeout=10)
        self.kept_connections.append(decorators._date_range_thread.session)
        if date == self.failing_day:
            raise ValueError(f"No file for {date}")
        return pd.DataFrame({"Interval Start": [date]})

    @support_date_range("DAY_START")
    def get_days_one_at_a_time(self, date, end=None, verbose=False):
        self.kept_connections.append(decorators._date_range_thread.session)
        return pd.DataFrame({"Interval Start": [date]})


# Sources that serve one file per chunk and do not rate limit overlapping requests
METHODS_THAT_ACCEPT_MAX_WORKERS = {
    "CAISO.get_curtailed_non_operational_generator_report",
    "CAISO.get_curtailment",
    "CAISO.get_curtailment_legacy",
    "CAISO.get_fuel_mix",
    "CAISO.get_load",
    "CAISO.get_seven_day_resource_adequacy_outlook",
    "CAISO.get_storage",
    "CAISO.get_storage_awards_fmm",
    "CAISO.get_storage_awards_ifm",
    "CAISO.get_storage_awards_rtd",
    "CAISO.get_storage_energy_awards_ruc",
    "CAISO.get_storage_energy_bids_fmm",
    "CAISO.get_storage_energy_bids_ifm",
    "CAISO.get_storage_soc_fmm",
    "CAISO.get_storage_soc_hourly",
    "CAISO.get_storage_soc_rtd",
    "Ercot.get_3_day_highest_price_bids_selected_sced",
    "Ercot.get_3_day_highest_price_offered_sced",
    "Ercot.get_aggregate_gen_summary_2_day",
    "Ercot.get_aggregate_load_summary_2_day",
    "Ercot.get_aggregate_output_schedule_2_day",
    "Ercot.get_as_plan",
    "Ercot.get_as_prices",
    "Ercot.get_as_reports_dam",
    "Ercot.get_as_reports_sced",
    "Ercot.get_dam_system_lambda",
    "Ercot.get_dam_total_as_sold",
    "Ercot.get_dam_total_energy_purchased",
    "Ercot.get_dam_total_energy_sold",
    "Ercot.get_highest_price_as_offer_selected_dam",
    "Ercot.get_highest_price_as_offer_selected_sced",
    "Ercot.get_load",
    "Ercot.get_load_by_forecast_zone",
    "Ercot.get_load_by_weather_zone",
    "Ercot.get_short_term_system_adequacy",
    "IESO.get_in_service_transmission_limits",
    "IESO.get_intertie_actual_schedule_flow_hourly",
    "IESO.get_intertie_flow_5_min",
    "IESO.get_intertie_limits_day_ahead_hourly",
    "IESO.get_intertie_limits_real_time_5_min",
    "IESO.get_lmp_day_ahead_hourly",
    "IESO.get_lmp_day_ahead_hourly_intertie",
    "IESO.get_lmp_day_ahead_hourly_ontario_zonal",
    "IESO.get_lmp_day_ahead_hourly_virtual_zonal",
    "IESO.get_lmp_day_ahead_operating_reserves",
    "IESO.get_lmp_real_time_5_min",
    "IESO.get_lmp_real_time_5_min_intertie",
    "IESO.get_lmp_real_time_5_min_ontario_zonal",
    "IESO.get_lmp_real_time_5_min_virtual_zonal",
    "IESO.get_lmp_real_time_operating_reserves",
    "IESO.get_outage_transmission_limits",
    "IESO.get_real_time_totals",
    "IESO.get_shadow_prices_day_ahead_hourly",
    "ISONE.get_btm_solar",
    "ISONE.get_fuel_mix",
    "ISONE.get_load",
    "ISONE.get_load_forecast",
    "MISO.get_binding_constraints_day_ahead_hourly",
    "MISO.get_binding_constraints_real_time_5_min",
    "MISO.get_binding_constraints_supplemental",
    "MISO.get_generation_outages_estimated",
    "MISO.get_generation_outages_forecast",
    "MISO.get_load_forecast",
    "MISO.get_look_ahead_hourly",
    "MISO.get_multiday_operating_margin",
    "MISO.get_multiday_operating_margin_regional",
    "MISO.get_reserve_product_binding_constraints_day_ahead_hourly",
    "MISO.get_reserve_product_binding_constraints_real_time_5_min",
    "MISO.get_solar_forecast",
    "MISO.get_subregional_power_balance_constraints_day_ahead_hourly",
    "MISO.get_wind_forecast",
    "MISO.get_zonal_load_hourly",
    "NYISO.get_as_prices_day_ahead_hourly",
    "NYISO.get_as_prices_real_time_5_min",
    "NYISO.get_btm_installed_capacity",
    "NYISO.get_btm_solar",
    "NYISO.get_btm_solar_forecast",
    "NYISO.get_fuel_mix",
    "NYISO.get_interface_limits_and_flows_5_min",
    "NYISO.get_lake_erie_circulation_day_ahead",
    "NYISO.get_lake_erie_circulation_real_time",
    "NYISO.get_limiting_constraints_day_ahead",
    "NYISO.get_limiting_constraints_real_time",
    "NYISO.get_load",
    "NYISO.get_load_forecast",
    "NYISO.get_status",
    "NYISO.get_transmission_outages_day_ahead_scheduled",
    "NYISO.get_transmission_outages_real_time_actual",
    "NYISO.get_transmission_outages_real_time_scheduled",
    "NYISO.get_zonal_load_forecast",
    "NYISO.get_zonal_load_hourly",
    "SPP.get_binding_constraints_day_ahead_hourly",
    "SPP.get_capacity_of_generation_on_outage",
    "SPP.get_day_ahead_operating_reserve_prices",
    "SPP.get_hourly_load",
    "SPP.get_interchange_real_time",
    "SPP.get_lmp_day_ahead_hourly",
    "SPP.get_lmp_day_ahead_hourly_by_bus",
    "SPP.get_load_by_baa_hourly",
    "SPP.get_load_forecast_mid_term",
    "SPP.get_market_clearing_day_ahead",
    "SPP.get_market_clearing_real_time",
    "SPP.get_solar_and_wind_forecast_by_reserve_zone",
    "SPP.get_solar_and_wind_forecast_mid_term",
    "SPP.get_ver_curtailments",
    "SPP.get_ver_curtailments_by_baa",
    "SPP.get_west_interchange_real_time",
}


def test_only_the_listed_methods_accept_max_workers():
    classes = [*gridstatus.all_isos, gridstatus.EIA, ErcotAPI, ISONEAPI, MISOAPI]
    accepting = {
        f"{cls.__name__}.{name}"
        for cls in classes
        for name, method in inspect.getmembers(cls, predicate=inspect.isfunction)
        if getattr(method, "accepts_max_workers", False)
    }

    assert accepting == METHODS_THAT_ACCEPT_MAX_WORKERS


def test_a_method_that_does_not_allow_max_workers_rejects_it_before_any_request():
    source = DailySource()

    with pytest.raises(TypeError, match="does not accept max_workers"):
        source.get_days_one_at_a_time(
            "2026-03-01",
            end="2026-03-04",
            max_workers=2,
        )
    # The default error mode would otherwise print the error and return no rows
    assert source.kept_connections == []


@pytest.mark.parametrize(
    "method, arguments",
    [
        # Behind the date range decorator
        ("get_oasis_dataset", {"dataset": "fuel_prices"}),
        ("get_gas_prices", {}),
        # Wraps a date range method, or does its own range
        ("get_lmp_day_ahead_hourly", {}),
        ("get_price_corrections", {}),
    ],
)
def test_caiso_oasis_methods_reject_max_workers(method, arguments, monkeypatch):
    def no_request(*args, **kwargs):
        raise AssertionError("made a request")

    monkeypatch.setattr(requests, "get", no_request)
    monkeypatch.setattr(requests.Session, "get", no_request)

    with pytest.raises(TypeError, match="max_workers"):
        getattr(gridstatus.CAISO(), method)(
            date="2026-03-01",
            end="2026-03-04",
            max_workers=2,
            **arguments,
        )


def test_max_workers_requests_chunks_at_the_same_time_in_date_order():
    one_at_a_time = DailySource().get_days("2026-03-01", end="2026-03-09")

    # Eight days by four workers: every call finds three others in flight
    source = DailySource(days_in_flight=4)
    df = source.get_days("2026-03-01", end="2026-03-09", max_workers=4)

    pd.testing.assert_frame_equal(df, one_at_a_time)
    assert df["Interval Start"].is_monotonic_increasing
    assert len(df) == 8
    # One connection per worker
    assert len(set(source.kept_connections)) == 4


def test_one_worker_keeps_one_connection_open_for_the_range():
    source = DailySource()
    source.get_days("2026-03-01", end="2026-03-04")

    assert len(source.kept_connections) == 3
    assert len(set(source.kept_connections)) == 1
    assert isinstance(source.kept_connections[0], requests.Session)
    assert decorators._date_range_thread.session is None


def test_a_range_inside_a_range_uses_its_connection():
    class MonthlySource(DailySource):
        @support_date_range("MONTH_START")
        def get_months(self, date, end=None, verbose=False):
            self.kept_connections.append(decorators._date_range_thread.session)
            return self.get_days(date, end=end)

    source = MonthlySource()
    df = source.get_months("2026-03-30", end="2026-04-03")

    assert len(df) == 4
    # Two months and four days
    assert len(source.kept_connections) == 6
    assert len(set(source.kept_connections)) == 1
    assert decorators._date_range_thread.session is None


def test_max_workers_skips_or_raises_a_failing_chunk():
    failing_day = pd.Timestamp("2026-03-02", tz="US/Central")

    df = DailySource(failing_day=failing_day).get_days(
        "2026-03-01",
        end="2026-03-05",
        max_workers=2,
    )
    assert df["Interval Start"].dt.day.tolist() == [1, 3, 4]

    with pytest.raises(ValueError, match="No file for 2026-03-02"):
        DailySource(failing_day=failing_day).get_days(
            "2026-03-01",
            end="2026-03-05",
            max_workers=2,
            error="raise",
        )


class SlowFirstDaySource:
    default_timezone = "US/Central"

    def __init__(self, failing_day):
        self.failing_day = failing_day
        self.requested = []

    @support_date_range("DAY_START", allow_max_workers=True)
    def get_days(self, date, end=None, verbose=False):
        self.requested.append(date)
        if date == self.failing_day:
            raise ValueError(f"No file for {date}")
        time.sleep(1 if date.day == 1 else 0.2)
        return pd.DataFrame({"Interval Start": [date]})


def test_max_workers_stops_the_range_at_the_first_failure():
    source = SlowFirstDaySource(
        failing_day=pd.Timestamp("2026-03-02", tz="US/Central"),
    )

    with pytest.raises(ValueError, match="No file for 2026-03-02"):
        source.get_days(
            "2026-03-01",
            end="2026-03-11",
            max_workers=2,
            error="raise",
        )

    # The first two days start together and the second fails at once, while the
    # first is still running. One more day can start before the rest are dropped.
    assert len(source.requested) <= 3
