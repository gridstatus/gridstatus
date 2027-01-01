import datetime
import io
from unittest.mock import patch

import numpy as np
import openpyxl
import pandas as pd
import pytest

import gridstatus
from gridstatus.base import NoDataFoundException
from gridstatus.eia import (
    EIA,
    GRID_MONITOR_HOURLY_SHEET,
    HENRY_HUB_TIMEZONE,
    _handle_fuel_type_data,
    _handle_region_data,
    _handle_region_sub_ba_data,
    _handle_rto_interchange,
    _read_newest_grid_monitor_rows,
)
from gridstatus.eia_constants import (
    CANCELED_OR_POSTPONED_GENERATOR_COLUMNS,
    EIA_FUEL_MIX_COLUMNS,
    FACILITY_FUEL_COLUMNS,
    FACILITY_FUEL_FLOAT_COLUMNS,
    GENERATOR_FLOAT_COLUMNS,
    GENERATOR_INT_COLUMNS,
    OPERATING_GENERATOR_COLUMNS,
    PLANNED_GENERATOR_COLUMNS,
    RETIRED_GENERATOR_COLUMNS,
)
from gridstatus.tests.vcr_utils import RECORD_MODE, setup_vcr

api_vcr = setup_vcr(
    source="eia",
    record_mode=RECORD_MODE,
)


def _check_interchange(df):
    columns = [
        "Interval Start",
        "Interval End",
        "From BA",
        "From BA Name",
        "To BA",
        "To BA Name",
        "MW",
    ]
    # assert interval start and interval end are datetimes in utc
    assert df["Interval Start"].dtype == "datetime64[ns, UTC]"
    assert df["Interval End"].dtype == "datetime64[ns, UTC]"
    assert df.shape[0] > 0
    assert df.columns.tolist() == columns


def _check_region_data(df):
    columns = [
        "Interval Start",
        "Interval End",
        "Respondent",
        "Respondent Name",
        "Load",
        "Load Forecast",
        "Net Generation",
        "Total Interchange",
    ]

    assert df["Interval Start"].dtype == "datetime64[ns, UTC]"
    assert df["Interval End"].dtype == "datetime64[ns, UTC]"
    assert df.shape[0] > 0
    assert df.columns.tolist() == columns


def _check_region_subba_data(df):
    columns = [
        "Interval Start",
        "Interval End",
        "BA",
        "BA Name",
        "Subregion",
        "Subregion Name",
        "MW",
    ]

    assert df["Interval Start"].dtype == "datetime64[ns, UTC]"
    assert df["Interval End"].dtype == "datetime64[ns, UTC]"
    assert df.shape[0] > 0
    assert df.columns.tolist() == columns


def _check_fuel_type(df):
    assert df["Interval Start"].dtype == "datetime64[ns, UTC]"
    assert df["Interval End"].dtype == "datetime64[ns, UTC]"
    assert df.shape[0] > 0
    assert df.columns.tolist() == EIA_FUEL_MIX_COLUMNS


@pytest.mark.integration
def test_list_routes():
    eia = gridstatus.EIA()

    routes = eia.list_routes("electricity/rto/")

    assert "interchange-data" in [r["id"] for r in routes["routes"]]


@pytest.mark.integration
def test_list_facets():
    eia = gridstatus.EIA()

    facets = eia.list_facets("electricity/rto/region-data")

    assert "type" in facets


@pytest.mark.integration
def test_rto_interchange():
    eia = gridstatus.EIA()

    start = "2020-01-01"
    end = "2020-01-02"

    df = eia.get_dataset(
        dataset="electricity/rto/interchange-data",
        start=start,
        end=end,
        verbose=True,
    )

    assert df["Interval End"].min().date() == pd.Timestamp(start).date()
    assert df["Interval End"].max().date() == pd.Timestamp(end).date()
    assert df.isnull().sum().sum() == 0

    _check_interchange(df)


@pytest.mark.integration
def test_rto_region_data():
    eia = gridstatus.EIA()
    start = "2020-01-01"
    end = "2020-01-02"

    df = eia.get_dataset(
        dataset="electricity/rto/region-data",
        start=start,
        end=end,
        verbose=True,
    )

    assert df["Interval End"].min().date() == pd.Timestamp(start).date()
    assert df["Interval End"].max().date() == pd.Timestamp(end).date()
    # pick a respondent that we know has no nulls
    # this check that pagination is working
    assert df[df["Respondent"] == "BPAT"].isnull().sum().sum() == 0
    _check_region_data(df)


@pytest.mark.integration
def test_rto_region_subba_data():
    eia = gridstatus.EIA()
    start = "2020-01-01"
    end = "2020-01-04"

    df = eia.get_dataset(
        dataset="electricity/rto/region-sub-ba-data",
        start=start,
        end=end,
        verbose=True,
    )

    assert df["Interval End"].min().date() == pd.Timestamp(start).date()
    assert df["Interval End"].max().date() == pd.Timestamp(end).date()
    # pick a respondent that we know has no nulls
    # this check that pagination is working
    assert df[df["Subregion"] == "PGAE"].isnull().sum().sum() == 0
    _check_region_subba_data(df)


def test_fuel_type_preserves_missing_values_and_reported_zeros() -> None:
    raw = pd.DataFrame(
        {
            "period": ["2024-03-12T08"] * 5 + ["2024-03-12T09"],
            "respondent": "SRP",
            "respondent-name": "Salt River Project",
            "type-name": ["Hydro", "Solar", "Other", "other", "Unknown", "Hydro"],
            "value": [None, "0", "2", None, "3", None],
        },
    )

    df = _handle_fuel_type_data(raw)

    _check_fuel_type(df)
    assert len(df) == 2
    assert df["Hydro"].isna().all()
    assert df["Solar"].iloc[0] == 0
    assert df["Other"].iloc[0] == 5
    assert df[EIA_FUEL_MIX_COLUMNS[4:]].iloc[1].isna().all()


@pytest.mark.integration
def test_fuel_type():
    eia = gridstatus.EIA()

    start = (pd.Timestamp.utcnow() - pd.Timedelta(days=2)).normalize()
    end = start + pd.Timedelta(days=1)

    # dataset that doesnt have a handler yet
    df = eia.get_dataset(
        dataset="electricity/rto/fuel-type-data",
        start=start,
        end=end,
        verbose=True,
    )

    assert df["Interval End"].min() == start
    assert df["Interval End"].max() == end

    _check_fuel_type(df)


@pytest.mark.integration
def test_local_hourly_returns_the_same_intervals_as_hourly():
    arguments = {
        "dataset": "electricity/rto/region-data",
        "start": "2025-11-02",
        "end": "2025-11-03",
        "facets": {"respondent": ["CISO"]},
    }

    local = EIA().get_dataset(**arguments, frequency="local-hourly")

    assert len(local) == 25
    pd.testing.assert_frame_equal(local, EIA().get_dataset(**arguments))


@pytest.mark.integration
def test_get_dataset_no_data_found():
    eia = gridstatus.EIA()

    # Far enough ahead that EIA cannot have published data for the window. A
    # request past the end of published data returns zero rows, which used to
    # surface as a KeyError on the missing "period" column.
    start = (pd.Timestamp.utcnow() + pd.Timedelta(days=30)).normalize()
    end = start + pd.Timedelta(days=1)

    with pytest.raises(
        NoDataFoundException,
        match="No EIA data found for electricity/rto/interchange-data",
    ):
        eia.get_dataset(
            dataset="electricity/rto/interchange-data",
            start=start,
            end=end,
        )


@pytest.mark.integration
def test_facets():
    eia = gridstatus.EIA()

    start = "2025-01-01"
    end = "2025-01-04"

    # dataset that doesnt have a handler yet
    df = eia.get_dataset(
        dataset="electricity/rto/fuel-type-data",
        start=start,
        end=end,
        verbose=True,
        facets={"respondent": ["PACE"]},
    )

    assert (df["Respondent Name"] == "PacifiCorp East").all()

    assert df.columns.tolist() == EIA_FUEL_MIX_COLUMNS


@pytest.mark.parametrize("rowspan", ["", ' rowspan="2"'])
def test_daily_spots_preserves_missing_and_zero_percent_changes(rowspan: str) -> None:
    with patch("gridstatus.eia.requests.get") as get:
        get.return_value.__enter__.return_value.content = f"""
            <b>Wholesale Spot Petroleum Prices, 12/25/26</b>
            <table summary="Spot Petroleum Prices">
              <tr><td class="s1"{rowspan}><a>3:2:1 Crack Spread</a> ($/barrel)</td>
                  <td class="s2">Gulf Coast (LLS)</td>
                  <td class="d1">12.50</td><td class="nc">NA</td></tr>
              <tr><td class="s1">Propane</td><td class="s2">Mont Belvieu, TX</td>
                  <td class="d1">NA</td><td class="nc">NA</td></tr>
              <tr><td class="s1">Regular Gasoline</td><td class="s2">U.S. Average</td>
                  <td class="d1">3.35</td><td class="nc">0.0</td></tr>
            </table>
            <table summary="Spot Natural Gas and Electric Power Prices"></table>
        """.encode()
        petroleum = EIA(api_key="test").get_daily_spots_and_futures()["petroleum"]

    np.testing.assert_equal(petroleum["price"].to_numpy(), [12.5, np.nan, 3.35])
    np.testing.assert_equal(petroleum["percent_change"].to_numpy(), [np.nan, np.nan, 0])


def test_daily_spots_keeps_crack_spread_separate_from_diesel() -> None:
    with patch("gridstatus.eia.requests.get") as get:
        get.return_value.__enter__.return_value.content = b"""
            <b>Wholesale Spot Petroleum Prices, 12/22/26 Close</b>
            <table summary="Spot Petroleum Prices">
              <tr><td class="s1"><a>3:2:1 Crack Spread</a> ($/barrel)</td>
                  <td class="s2">Gulf Coast (LLS)</td>
                  <td class="d1">21.28</td><td class="dn">-2.4</td></tr>
              <tr><td class="s1" rowspan="3">Low-Sulfur Diesel ($/gallon)</td>
                  <td class="s2">NY Harbor</td>
                  <td class="d1">3.39</td><td class="up">+1.6</td></tr>
              <tr><td class="s2">Gulf Coast</td>
                  <td class="d1">3.21</td><td class="up">+1.1</td></tr>
              <tr><td class="s2">Los Angeles</td>
                  <td class="d1">4.01</td><td class="up">+14.9</td></tr>
            </table>
            <table summary="Spot Natural Gas and Electric Power Prices"></table>
        """
        petroleum = EIA(api_key="test").get_daily_spots_and_futures()["petroleum"]

    assert petroleum.iloc[0]["product"] == "3:2:1 Crack Spread ($/barrel)"
    assert petroleum.iloc[0]["price"] == 21.28
    diesel = petroleum[petroleum["product"] == "Low-Sulfur Diesel ($/gallon)"]
    assert diesel["area"].tolist() == ["NY Harbor", "Gulf Coast", "Los Angeles"]
    assert diesel["price"].tolist() == [3.39, 3.21, 4.01]
    assert diesel["percent_change"].tolist() == [1.6, 1.1, 14.9]


@pytest.mark.integration
def test_daily_spots_and_futures(capsys):
    eia = gridstatus.EIA(api_key="abcd")  # no need for API key to scrape.

    d = eia.get_daily_spots_and_futures(verbose=True)

    # A log call that fails prints its traceback instead of raising
    assert "Logging error" not in capsys.readouterr().err

    cols_petrol = [
        "date",
        "product",
        "area",
        "price",
        "percent_change",
    ]

    assert d["petroleum"].columns.tolist() == cols_petrol
    assert d["petroleum"].shape[0] > 0
    cols_ng = [
        "date",
        "region",
        "natural_gas_price",
        "natural_gas_percent_change",
        "electricity_price",
        "electricity_percent_change",
        "spark_spread",
    ]

    assert d["natural_gas"].columns.tolist() == cols_ng
    assert d["natural_gas"].shape[0] > 0


@pytest.mark.integration
def test_get_coal_spots():
    eia = gridstatus.EIA(api_key="abcd")  # no need for API key to scrape.

    d = eia.get_coal_spots()

    cols_spot_price = [
        "week_ending_date",
        "central_appalachia_price_short_ton",
        "northern_appalachia_price_short_ton",
        "illinois_basin_price_short_ton",
        "powder_river_basin_price_short_ton",
        "uinta_basin_price_short_ton",
        "central_appalachia_price_mmbtu",
        "northern_appalachia_price_mmbtu",
        "illinois_basin_price_mmbtu",
        "powder_river_basin_price_mmbtu",
        "uinta_basin_price_mmbtu",
    ]

    cols_coal = [
        "delivery_month",
        "coal_min",
        "coal_max",
        "coal_exports",
    ]

    cols_coke = [
        "delivery_month",
        "coke_min",
        "coke_max",
        "coke_exports",
    ]

    assert d["weekly_spots"].columns.tolist() == cols_spot_price
    assert d["weekly_spots"].shape[0] > 0

    assert d["coal_exports"].columns.tolist() == cols_coal
    assert d["coal_exports"].shape[0] > 0

    assert d["coke_exports"].columns.tolist() == cols_coke
    assert d["coke_exports"].shape[0] > 0


@pytest.mark.integration
def test_eia_grid_monitor_from_start_matches_full_read():
    eia = gridstatus.EIA()
    cols = [
        "Interval Start",
        "Interval End",
        "Area Id",
        "Area Name",
        "Area Type",
        "Demand",
        "Demand Forecast",
        "Net Generation",
        "Total Interchange",
        "NG: COL",
        "NG: NG",
        "NG: NUC",
        "NG: OIL",
        "NG: WAT",
        "NG: SUN",
        "NG: WND",
        "NG: UNK",
        "NG: OTH",
        "Positive Generation",
        "Consumed Electricity",
        "CO2 Factor: COL",
        "CO2 Factor: NG",
        "CO2 Factor: OIL",
        "CO2 Emissions: COL",
        "CO2 Emissions: NG",
        "CO2 Emissions: OIL",
        "CO2 Emissions: Other",
        "CO2 Emissions Generated",
        "CO2 Emissions Imported",
        "CO2 Emissions Exported",
        "CO2 Emissions Consumed",
        "CO2 Emissions Intensity for Generated Electricity",
        "CO2 Emissions Intensity for Consumed Electricity",
    ]
    start = pd.Timestamp.utcnow().floor("h") - pd.Timedelta(days=7)

    newest = eia.get_grid_monitor(area_id="SIKE", start=start)
    full = eia.get_grid_monitor(area_id="SIKE")

    assert full.columns.tolist() == cols
    assert newest["Interval Start"].min() == start
    pd.testing.assert_frame_equal(
        newest,
        full[full["Interval Start"] >= start].reset_index(drop=True),
        check_dtype=False,
    )


def _grid_monitor_workbook(hours: int) -> bytes:
    """A small workbook laid out like a grid monitor file, the hourly sheet second."""
    workbook = openpyxl.Workbook()
    workbook.active.title = "Notes"
    workbook.active.append(["Not the hourly sheet"])
    sheet = workbook.create_sheet(GRID_MONITOR_HOURLY_SHEET, 0)
    sheet.append(["BA", "UTC time", "Local date", "Hour", "Demand", "CO2 Factor: NG"])
    # Excel dates have no timezone
    first_hour = pd.Timestamp("2015-07-01 05:00")
    for hour in range(hours):
        utc_time = first_hour + pd.Timedelta(hours=hour)
        sheet.append(
            [
                "CISO",
                utc_time,
                utc_time.replace(hour=0),
                hour % 24 + 1,
                20_000 + hour,
                # Newer rows have no emissions yet, as in EIA's files
                None if hour > hours - 20 else 0.4 + hour / 1000,
            ],
        )
    content = io.BytesIO()
    workbook.save(content)
    return content.getvalue()


@pytest.mark.parametrize("tail_bytes", [5_000, 10_000_000])
def test_read_newest_grid_monitor_rows_matches_full_read(tail_bytes):
    content = _grid_monitor_workbook(hours=500)

    newest = _read_newest_grid_monitor_rows(content, tail_bytes)
    full = pd.read_excel(io.BytesIO(content), sheet_name=GRID_MONITOR_HOURLY_SHEET)

    assert newest.columns.tolist() == full.columns.tolist()
    assert 0 < len(newest) <= len(full)
    assert len(newest) < len(full) if tail_bytes == 5_000 else len(newest) == len(full)
    pd.testing.assert_frame_equal(
        newest,
        full.tail(len(newest)).reset_index(drop=True),
        check_dtype=False,
    )


def _check_henry_hub_natural_gas_spot_prices(df):
    assert df.columns.tolist() == [
        "Interval Start",
        "Interval End",
        "period",
        "duoarea",
        "area_name",
        "product",
        "fuel_type",
        "process",
        "price_type",
        "series",
        "series_description",
        "price",
        "units",
    ]

    assert (df["Interval End"] - df["Interval Start"]).unique() == pd.Timedelta(days=1)

    # Only RNGWHHD is present after 2024-04-05
    assert set(df["series"].unique()) == {
        "RNGWHHD",
        "RNGC1",
        "RNGC2",
        "RNGC3",
        "RNGC4",
    }

    assert df["area_name"].isna().any()
    assert not df["price"].isna().any()
    assert not df["series"].isna().any()

    assert np.issubdtype(df["price"], np.float64)


@pytest.mark.integration
def test_get_henry_hub_natural_gas_spot_prices_across_pages():
    # Five series a day fill more than one page of 5,000 rows
    df = EIA().get_henry_hub_natural_gas_spot_prices("2018-01-01", "2022-12-31")

    assert len(df) > 5_000
    assert not df.duplicated(["period", "series"]).any()


@pytest.mark.integration
def test_get_henry_hub_natural_gas_spot_prices_historical_date():
    df = EIA().get_henry_hub_natural_gas_spot_prices(
        "2024-01-02",
        "2024-01-02",
    )

    _check_henry_hub_natural_gas_spot_prices(df)

    assert df["Interval Start"].min() == pd.Timestamp(
        "2024-01-02",
        tz=HENRY_HUB_TIMEZONE,
    )
    assert df["Interval End"].max() == pd.Timestamp("2024-01-03", tz=HENRY_HUB_TIMEZONE)


@pytest.mark.integration
def test_get_henry_hub_natural_gas_spot_prices_historical_date_range():
    df = EIA().get_henry_hub_natural_gas_spot_prices(
        "2023-12-04",
        "2024-01-02",
    )

    _check_henry_hub_natural_gas_spot_prices(df)

    assert df["Interval Start"].min() == pd.Timestamp(
        "2023-12-04",
        tz=HENRY_HUB_TIMEZONE,
    )
    assert df["Interval End"].max() == pd.Timestamp("2024-01-03", tz=HENRY_HUB_TIMEZONE)


def _check_generators_data(
    df: pd.DataFrame,
    generator_status: str,
    columns: list[str] | None = None,
    expected_rows: int | None = None,
    expected_period: datetime.date | None = None,
    expected_updated_at: pd.Timestamp = None,
    expected_all_na_columns: list[str] | None = None,
):
    assert df.columns.tolist() == columns
    if expected_rows is not None:
        assert df.shape[0] == expected_rows

    assert df["Period"].unique() == expected_period
    assert df["Entity ID"].notna().all()
    assert df["Plant ID"].notna().all()
    assert df["Generator ID"].notna().all()

    if expected_updated_at is not None:
        assert df["Updated At"].unique() == expected_updated_at

    # These columns should not be all empty
    if generator_status in ["operating", "retired"]:
        for col in [
            "Balancing Authority Code",
            "DC Net Capacity",
            "Nameplate Capacity",
            "Nameplate Energy Capacity",
            "Net Winter Capacity",
            "Unit Code",
        ]:
            # Earlier datasets may not have all columns so we add them as pd.NA values
            if expected_all_na_columns is not None and col in expected_all_na_columns:
                assert df[col].isna().all()
            else:
                assert df[col].notna().any()

    # Different generator_status datasets have different columns
    elif generator_status in ["planned", "canceled_or_postponed"]:
        for col in [
            "Balancing Authority Code",
            "Nameplate Capacity",
            "Net Winter Capacity",
            "Unit Code",
        ]:
            if expected_all_na_columns is not None and col in expected_all_na_columns:
                assert df[col].isna().all()
            else:
                assert df[col].notna().any()

    for col in GENERATOR_FLOAT_COLUMNS:
        if col in df.columns:
            assert pd.api.types.is_float_dtype(df[col])

    for col in GENERATOR_INT_COLUMNS:
        if col in df.columns:
            assert pd.api.types.is_integer_dtype(df[col])


def _check_facility_fuel_data(
    df: pd.DataFrame,
    expected_periods: list[datetime.date],
):
    assert df.columns.tolist() == FACILITY_FUEL_COLUMNS

    assert df.shape[0] > 0
    assert sorted(df["Period"].unique()) == expected_periods

    assert isinstance(df["Updated At"].dtype, pd.DatetimeTZDtype)
    assert df["Updated At"].notna().all()

    period_years = pd.to_datetime(df["Period"]).dt.year
    for year, group in df.groupby(period_years):
        assert group["Updated At"].nunique() == 1
        assert (group["Updated At"].dt.year >= year).all()

    assert pd.api.types.is_integer_dtype(df["Plant Code"])
    assert df["Plant Code"].notna().all()

    for col in FACILITY_FUEL_FLOAT_COLUMNS:
        assert pd.api.types.is_float_dtype(df[col])

    assert (
        df.duplicated(
            subset=["Period", "Plant Code", "Fuel Code", "Fuel Type", "Prime Mover"],
        ).sum()
        == 0
    )


def test_get_facility_fuel_single_month():
    date = "2001-01-01"

    with api_vcr.use_cassette("test_get_facility_fuel_single_month_2001-01"):
        df = EIA().get_facility_fuel(date)

    _check_facility_fuel_data(
        df,
        expected_periods=[datetime.date(2001, 1, 1)],
    )


def test_get_facility_fuel_date_range():
    # Spans the change from form 906/920 to form 923 file names
    start = "2007-12-01"
    end = "2008-01-01"

    with api_vcr.use_cassette("test_get_facility_fuel_date_range_2007-12_2008-01"):
        df = EIA().get_facility_fuel(start, end=end)

    _check_facility_fuel_data(
        df,
        expected_periods=[
            datetime.date(2007, 12, 1),
            datetime.date(2008, 1, 1),
        ],
    )


def test_get_generators_relative_date():
    # The files for the most recent month are generally available 24-26 days
    # after the end of the month.
    date = pd.Timestamp.utcnow() - pd.DateOffset(days=60)

    with api_vcr.use_cassette(f"test_get_generators_relative_date_{date.date()}"):
        data = EIA().get_generators(date)

    for generator_status, columns in [
        ("operating", OPERATING_GENERATOR_COLUMNS),
        ("planned", PLANNED_GENERATOR_COLUMNS),
        ("retired", RETIRED_GENERATOR_COLUMNS),
        ("canceled_or_postponed", CANCELED_OR_POSTPONED_GENERATOR_COLUMNS),
    ]:
        dataset = data[generator_status]
        _check_generators_data(
            df=dataset,
            generator_status=generator_status,
            columns=columns,
            expected_period=date.replace(day=1).date(),
        )


def test_get_generators_absolute_date_with_missing_columns():
    # Older month where we have to fill in some columns with np.nan
    date = pd.Timestamp("2015-12-22")

    with api_vcr.use_cassette(
        f"test_get_generators_absolute_date_with_missing_columns_{date.date()}",
    ):
        data = EIA().get_generators(date)

    for generator_status, columns, expected_rows in [
        # The row values come from inspecting the spreadsheet
        ("operating", OPERATING_GENERATOR_COLUMNS, 20_070),
        ("planned", PLANNED_GENERATOR_COLUMNS, 1_029),
        ("retired", RETIRED_GENERATOR_COLUMNS, 3_053),
        ("canceled_or_postponed", CANCELED_OR_POSTPONED_GENERATOR_COLUMNS, 717),
    ]:
        dataset = data[generator_status]
        _check_generators_data(
            df=dataset,
            generator_status=generator_status,
            columns=columns,
            expected_rows=expected_rows,
            expected_period=pd.Timestamp("2015-12-01").date(),
            expected_updated_at=pd.Timestamp(
                "02/25/2016, 17:09:16",
                tz="UTC",
            ),
            expected_all_na_columns=[
                "Balancing Authority Code",
                "DC Net Capacity",
                "Nameplate Capacity",
                "Nameplate Energy Capacity",
                "Net Winter Capacity",
                "Unit Code",
            ],
        )


def test_get_generators_keeps_generators_whose_id_is_na(monkeypatch):
    # Two operating rows of the October 2025 file. The battery's Generator ID is "NA".
    header = {
        "Entity ID": [63560, 62844],
        "Entity Name": ["Some Owner", "Cranberry Point Energy Storage LLC"],
        "Plant ID": [57995, 62844],
        "Plant Name": ["Some Plant", "Cranberry Point Energy Storage"],
        "Balancing Authority Code": ["NA", "ISNE"],
        "Generator ID": ["GEN1", "NA"],
        "Nameplate Capacity (MW)": [1.5, 150],
    }
    notes = pd.DataFrame({"Entity ID": [None, "NOTES:"]})
    rows = pd.concat([pd.DataFrame(header), notes])
    content = io.BytesIO()
    with pd.ExcelWriter(content, engine="openpyxl") as writer:
        for sheet in ["Operating", "Planned", "Retired", "Canceled or Postponed"]:
            rows.reindex(
                columns=[
                    *header,
                    *(
                        {
                            *OPERATING_GENERATOR_COLUMNS,
                            *PLANNED_GENERATOR_COLUMNS,
                            *RETIRED_GENERATOR_COLUMNS,
                        }
                        - {*header, "Period", "Updated At", "Nameplate Capacity"}
                    ),
                ],
            ).to_excel(writer, sheet_name=sheet, startrow=2, index=False)
    workbook = pd.ExcelFile(content, engine="openpyxl")
    monkeypatch.setattr(pd, "ExcelFile", lambda url, engine: workbook)

    generators = EIA(api_key="test").get_generators("2025-10-01")

    for generators_with_status in generators.values():
        assert generators_with_status["Generator ID"].tolist() == ["GEN1", "NA"]
        assert generators_with_status["Nameplate Capacity"].tolist() == [1.5, 150]
        balancing_authorities = generators_with_status["Balancing Authority Code"]
        assert balancing_authorities.isna().tolist() == [True, False]


def test_handle_generator_data_fills_columns_missing_from_first_files():
    # The files for July to November 2015 don't have these four columns
    missing_columns = ["County", "Sector", "Latitude", "Longitude"]
    raw = pd.DataFrame(
        {
            "Plant ID": [2],
            "Plant Name": ["Bankhead Dam"],
            "Generator ID": ["1"],
        },
    )
    columns = ["Period", "Updated At", *raw.columns, *missing_columns]

    df = EIA(api_key="test")._handle_generator_data(
        raw,
        period=datetime.date(2015, 7, 1),
        updated_at=pd.Timestamp("2015-10-13 13:07:34", tz="UTC"),
        columns=columns,
        generator_status="operating",
    )

    assert df.columns.tolist() == columns
    assert df["Plant ID"].tolist() == [2]
    assert df[missing_columns].isna().all(axis=None)


def test_handle_generator_data_drops_rows_with_blank_plant_id():
    # The August 2026 EIA-860M retired sheet has a Punta Higuera row whose Plant ID
    # is blank but not NaN, so it survives the footer dropna and only becomes null
    # after the integer conversion.
    raw = pd.DataFrame(
        {
            "Plant ID": ["3", " ", "nan", "7.0"],
            "Plant Name": ["Barry", "Punta Higuera", "Unknown", "Gadsden"],
            "Generator ID": ["1", "1", "2", "3"],
        },
    )

    df = EIA(api_key="test")._handle_generator_data(
        raw,
        period=datetime.date(2026, 8, 1),
        updated_at=pd.Timestamp("2026-09-23 22:24:21", tz="UTC"),
        columns=["Period", "Updated At", "Plant ID", "Plant Name", "Generator ID"],
        generator_status="retired",
    )

    assert df["Plant ID"].tolist() == [3, 7]
    assert df["Plant Name"].tolist() == ["Barry", "Gadsden"]
    assert df["Plant ID"].notna().all()


def test_handle_rto_interchange_casts_mw_to_float():
    raw = pd.DataFrame(
        {
            "period": ["2024-01-01T01", "2024-01-01T01"],
            "fromba": ["AVA", "AVA"],
            "fromba-name": ["Avista Corporation", "Avista Corporation"],
            "toba": ["BPAT", "CHPD"],
            "toba-name": [
                "Bonneville Power Administration",
                "Public Utility District No. 1 of Chelan County",
            ],
            "value": ["-433", "-96"],
            "value-units": ["megawatthours", "megawatthours"],
        },
    )

    df = _handle_rto_interchange(raw)

    assert pd.api.types.is_float_dtype(df["MW"])
    assert df["MW"].sum() == -529.0


def test_handle_region_sub_ba_data_casts_mw_to_float():
    raw = pd.DataFrame(
        {
            "period": ["2024-01-01T01", "2024-01-01T01"],
            "subba": ["PGAE", "SCE"],
            "subba-name": ["Pacific Gas and Electric", "Southern California Edison"],
            "parent": ["CISO", "CISO"],
            "parent-name": [
                "California Independent System Operator",
                "California Independent System Operator",
            ],
            "value": ["10292", "10714"],
            "value-units": ["megawatthours", "megawatthours"],
        },
    )

    df = _handle_region_sub_ba_data(raw)

    assert pd.api.types.is_float_dtype(df["MW"])
    assert df["MW"].sum() == 21006.0


def test_handle_region_data_pivots_types_to_float_columns():
    raw = pd.DataFrame(
        {
            "period": ["2024-01-01T01"] * 4 + ["2024-01-01T02"] * 4,
            "respondent": ["CISO"] * 8,
            "respondent-name": ["California Independent System Operator"] * 8,
            "type": ["D", "DF", "NG", "TI"] * 2,
            "type-name": [
                "Demand",
                "Day-ahead demand forecast",
                "Net generation",
                "Total interchange",
            ]
            * 2,
            "value": ["24510", "24800", "20311", "-4199"]
            + ["23987", None, "19842", "-4145"],
            "value-units": ["megawatthours"] * 8,
        },
    )

    df = _handle_region_data(raw)

    _check_region_data(df)
    for col in ["Load", "Load Forecast", "Net Generation", "Total Interchange"]:
        assert pd.api.types.is_float_dtype(df[col])
    assert df["Load"].tolist() == [24510.0, 23987.0]
    assert df["Total Interchange"].tolist() == [-4199.0, -4145.0]
    assert df["Load Forecast"].isna().tolist() == [False, True]


def test_handle_fuel_type_data_sums_case_duplicates():
    raw = pd.DataFrame(
        {
            "period": ["2024-01-01T01"] * 4 + ["2024-01-01T02"] * 2,
            "respondent": ["CISO"] * 6,
            "respondent-name": ["California Independent System Operator"] * 6,
            "fueltype": ["SUN", "WND", "PS", "PS", "SUN", "PS"],
            "type-name": [
                "Solar",
                "Wind",
                "Pumped Storage",
                "Pumped storage",
                "Solar",
                "Pumped Storage",
            ],
            "value": ["5120", "812", "-150", "-50", "4987", "-120"],
            "value-units": ["megawatthours"] * 6,
        },
    )

    df = _handle_fuel_type_data(raw)

    _check_fuel_type(df)
    for col in EIA_FUEL_MIX_COLUMNS[4:]:
        assert pd.api.types.is_float_dtype(df[col])
    assert df["Solar"].tolist() == [5120.0, 4987.0]
    assert df["Pumped Storage"].tolist() == [-200.0, -120.0]
    assert df["Wind"].isna().tolist() == [False, True]
    assert df["Coal"].isna().all()
