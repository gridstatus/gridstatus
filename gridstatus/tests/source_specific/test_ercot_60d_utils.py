"""The vectorized curve builders in ercot_60d_utils return what the row-by-row
implementations they replaced returned. The reference implementations below are
those originals, kept as the oracle."""

import io
import zipfile
import zlib

import numpy as np
import pandas as pd
import pytest
import requests

from gridstatus import ercot_60d_utils
from gridstatus.ercot import (
    SIXTY_DAY_DAM_DISCLOSURE_REPORTS_RTID,
    SIXTY_DAY_SCED_DISCLOSURE_REPORTS_RTID,
    Ercot,
)
from gridstatus.ercot_60d_utils import (
    CurveOutputFormat,
    _categorize_strings,
    extract_curve,
    extract_curve_as_pg_string,
    process_as_offer_curves,
    process_dam_or_gen_load_as_offers,
    process_sced_esr,
)
from gridstatus.gs_logging import setup_gs_logger

logger = setup_gs_logger()


# The row-by-row implementations the vectorized ones replaced.
def reference_extract_curve_as_pg_string(df, mw_cols, price_cols):
    """Like extract_curve() but returns PG array strings directly.

    Returns pd.Series of strings like '{{100.0,25.5},{200.0,60.0}}'
    instead of Python list-of-lists. ~3x less peak memory.
    """
    mw_arr = df[mw_cols].round(2).values  # (N, blocks) float64
    price_arr = df[price_cols].round(2).values
    valid = ~(np.isnan(mw_arr) | np.isnan(price_arr))

    result = np.empty(len(df), dtype=object)
    for i in range(len(df)):
        pairs = []
        for j in range(len(mw_cols)):
            if valid[i, j]:
                pairs.append(f"{{{mw_arr[i, j]},{price_arr[i, j]}}}")
        result[i] = "{" + ",".join(pairs) + "}" if pairs else None
    return pd.Series(result, index=df.index)


def reference_join_pairs_by_row(mw_arr, price_arr, index, **kwargs):
    """The row-by-row loop extract_curve() used for lists."""
    curves = []
    for i in range(len(index)):
        curve = [
            [float(mw_arr[i, j]), float(price_arr[i, j])]
            for j in range(mw_arr.shape[1])
            if not (np.isnan(mw_arr[i, j]) or np.isnan(price_arr[i, j]))
        ]
        curves.append(curve if curve else None)
    return pd.Series(curves, index=index, dtype=object)


def reference_extract_curve(df, mw_cols, price_cols):
    return reference_join_pairs_by_row(
        df[mw_cols].round(2).values,
        df[price_cols].round(2).values,
        index=df.index,
    )


def reference_process_as_offer_curves(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    block_columns = [col for col in df.columns if col.startswith("BLOCK INDICATOR")]
    block_count = len(block_columns)

    # Older files will not have all of these ancillary services
    all_ancillary_services = [
        "RRS",
        "RRSPFR",
        "RRSFFR",
        "RRSUFR",
        "ECRS",
        "OFFEC",
        "ONLINE NONSPIN",
        "REGUP",
        "REGDOWN",
        "OFFLINE NONSPIN",
    ]

    # Correct ordering of ancillary services columns
    as_offer_curve_column_names = [
        f"{service} Offer Curve" for service in all_ancillary_services
    ]

    # Check for which ancillary services are present in the file. We must use replace
    # to not miss ONLINE and OFFLINE NONSPIN
    ancillary_services_in_file = [
        col.replace("PRICE1 ", "") for col in df.columns if col.startswith("PRICE1")
    ]

    present_ancillary_services = [
        s for s in all_ancillary_services if s in ancillary_services_in_file
    ]

    missing_ancillary_services = list(
        set(all_ancillary_services) - set(present_ancillary_services),
    )

    ancillary_services_column_lists = []

    # Construct a list of lists like [["PRICE1 RRSPFR", "QUANTITY MW1", "PRICE2
    # RRSPFR", "QUANTITY MW2"], ...] to iterate over them and extract offer curve data
    for service in present_ancillary_services:
        service_columns = []
        for i in range(1, block_count + 1):
            service_columns.extend([f"PRICE{i} {service}", f"QUANTITY MW{i}"])

        ancillary_services_column_lists.append(service_columns)

    constructed_data = []

    # Group by each interval and resource name because each resource can have multiple
    # rows at one interval. These rows represent different AS products.
    for (interval_start, interval_end, resource_name, qse, dme), group in df.groupby(
        # We must use dropna=False because QSE and DME may be all null
        ["Interval Start", "Interval End", "Resource Name", "QSE", "DME"],
        dropna=False,
    ):
        # Find the block list with the most non-null elements which represents the
        # number of blocks where the resource made an offer
        block_lists = (
            group[block_columns].dropna(axis="columns", how="all").values.tolist()
        )

        max_block_list = max(
            block_lists,
            key=lambda x: len([elem for elem in x if not pd.isnull(elem)]),
        )

        group_data = {
            "Interval Start": interval_start,
            "Interval End": interval_end,
            "QSE": qse,
            "DME": dme,
            "Resource Name": resource_name,
            "Multi-Hour Block Flag": group["Multi-Hour Block Flag"].iloc[0],
            "Block Indicators": max_block_list,
        }

        # Iterate through each ancillary service and extract the offer curve data
        for index, column_list in enumerate(ancillary_services_column_lists):
            # Drop rows where all prices are NaN. This should leave us with only 1 row
            price_columns = [c for c in column_list if c.startswith("PRICE")]

            subset = group[column_list + block_columns].dropna(
                axis="rows",
                how="all",
                subset=price_columns,
            )

            if len(subset) > 1:
                # We've identified an issue where
                # there are sometimes multiple offers for the same service at the same
                # interval. In theory this should never happen. The QUANTITY MW are
                # only different by 0.1, so we just take the row with the lowest
                # quantity. This is a temporary fix until we can figure out why this
                # is happening.
                logger.info(
                    f"Found {len(subset)} rows for {resource_name}across columns "
                    f"{column_list}. Taking the row with the lowest quantity",
                )
                subset = subset.sort_values("QUANTITY MW1").head(1)

            # Only keep the number of block indicators that are non-null
            keep_block_count = subset[block_columns].notna().sum().sum()
            subset = subset.drop(columns=block_columns).loc[
                :,
                column_list[: keep_block_count * 2],
            ]

            # Every block keeps its position, with null where the value is blank
            pairs = []
            if not subset.empty:
                subset_values = subset.values[0].tolist()
                for i in range(0, len(subset_values), 2):
                    pairs.append(
                        [
                            None if pd.isnull(value) else value
                            for value in subset_values[i : i + 2]
                        ],
                    )

            if all(pair[0] is None for pair in pairs):
                curve = None
            elif output_format == CurveOutputFormat.PG_ARRAY_AS_STRING:
                curve = (
                    "{"
                    + ",".join(
                        "{"
                        + ",".join(
                            "NULL" if value is None else str(value) for value in pair
                        )
                        + "}"
                        for pair in pairs
                    )
                    + "}"
                )
            else:
                curve = pairs

            curve_name = f"{present_ancillary_services[index]} Offer Curve"
            group_data[curve_name] = curve

            for service in missing_ancillary_services:
                group_data[f"{service} Offer Curve"] = None

        constructed_data.append(group_data)

    df = pd.DataFrame(constructed_data).replace({None: pd.NA})[
        [
            "Interval Start",
            "Interval End",
            "QSE",
            "DME",
            "Resource Name",
            "Multi-Hour Block Flag",
            "Block Indicators",
        ]
        + as_offer_curve_column_names
    ]

    df = _categorize_strings(df)
    return df


def assert_same_curves(frame, mw_cols, price_cols):
    pd.testing.assert_series_equal(
        extract_curve_as_pg_string(frame, mw_cols, price_cols),
        reference_extract_curve_as_pg_string(frame, mw_cols, price_cols),
    )
    actual = extract_curve(frame, mw_cols=mw_cols, price_cols=price_cols)
    expected = reference_extract_curve(frame, mw_cols, price_cols)
    pd.testing.assert_series_equal(actual, expected)
    # Tell 1 from 1.0 and -0.0 from 0.0
    assert actual.map(repr).equals(expected.map(repr))


def test_curves_skip_missing_blocks_and_round():
    frame = pd.DataFrame(
        {
            "MW1": [1.234, np.nan, 0.0, -0.0001, 5.0],
            "Price1": [10.0, 3.0, -0.0, 2.5, np.nan],
            "MW2": [np.nan, np.nan, 7.0, 1e-5, 6.0],
            "Price2": [4.0, np.nan, 1234567.891, 99.999, np.nan],
            "MW3": [3.0, np.nan, np.nan, 2.0, np.nan],
            "Price3": [5.555, np.nan, np.nan, 1e16, np.nan],
        },
        index=[10, 11, 12, 13, 14],
    )

    assert_same_curves(
        frame,
        ["MW1", "MW2", "MW3"],
        ["Price1", "Price2", "Price3"],
    )


def test_curves_of_integer_columns():
    frame = pd.DataFrame({"MW1": [1, 2], "Price1": [3, 4], "MW2": [5.5, np.nan]})
    frame["Price2"] = [6, 7]

    assert_same_curves(frame, ["MW1"], ["Price1"])
    assert_same_curves(frame, ["MW1", "MW2"], ["Price1", "Price2"])


def test_curves_of_an_empty_frame():
    frame = pd.DataFrame({"MW1": pd.Series([], dtype=float), "Price1": []})

    assert_same_curves(frame, ["MW1"], ["Price1"])


def as_offers_frame() -> pd.DataFrame:
    """DAM AS offers as parse_doc returns them: resources with several rows for one
    hour, ties on QUANTITY MW1, missing QSE and DME, block indicators only some rows
    fill, and a service no row offers."""
    interval_start = pd.Timestamp("2026-10-08 00:00", tz="US/Central")
    rows = [
        # resource, QSE, DME, flag, block indicators, prices by service, quantities
        ("B", "Q1", "D1", "N", ["V", None], {"REGUP": [5.0, 6.0]}, [12.0, 13.5]),
        ("A", "Q1", "D1", "Y", ["V", "V"], {"ECRS": [1.0, None]}, [3.0, 4.0]),
        ("A", "Q1", "D1", "N", ["V", None], {"ECRS": [2.0, 2.5]}, [1.0, -0.0]),
        ("A", "Q1", "D1", "N", ["V", "V"], {"REGDOWN": [7.0, 8.0]}, [1.0, 2.0]),
        ("C", None, None, "N", [None, None], {"REGUP": [9.0, None]}, [None, None]),
        ("D", "Q2", None, "N", ["V", "V"], {"ECRS": [None, 3.0]}, [None, 0.1]),
        ("D", "Q2", None, "N", ["V", None], {"ECRS": [4.0, None]}, [None, 0.2]),
    ]
    services = ["ECRS", "REGUP", "REGDOWN", "OFFLINE NONSPIN"]
    records = []
    for hour in range(2):
        for resource, qse, dme, flag, blocks, prices, quantities in rows:
            record = {
                "Time": interval_start + pd.Timedelta(hours=hour),
                "Interval Start": interval_start + pd.Timedelta(hours=hour),
                "Interval End": interval_start + pd.Timedelta(hours=hour + 1),
                "QSE": qse,
                "DME": dme,
                "Resource Name": resource,
                "Multi-Hour Block Flag": flag,
            }
            for block in range(2):
                record[f"BLOCK INDICATOR{block + 1}"] = blocks[block]
                for service in services:
                    service_prices = prices.get(service, [None, None])
                    record[f"PRICE{block + 1} {service}"] = service_prices[block]
                record[f"QUANTITY MW{block + 1}"] = quantities[block]
            records.append(record)
    frame = pd.DataFrame(records)
    price_columns = [column for column in frame.columns if column.startswith("PRICE")]
    frame[price_columns] = frame[price_columns].astype(float)
    return frame


def assert_same_frames(actual: pd.DataFrame, expected: pd.DataFrame):
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    for column in actual.columns:
        if column.endswith("Curve") or column == "Block Indicators":
            assert actual[column].map(repr).equals(expected[column].map(repr)), column


@pytest.mark.parametrize(
    "output_format",
    [CurveOutputFormat.LIST, CurveOutputFormat.PG_ARRAY_AS_STRING],
)
def test_as_offer_curves_match_the_row_by_row_version(output_format):
    frame = as_offers_frame()

    assert_same_frames(
        process_as_offer_curves(frame.copy(), output_format=output_format),
        reference_process_as_offer_curves(frame.copy(), output_format=output_format),
    )


@pytest.mark.parametrize(
    "output_format",
    [CurveOutputFormat.LIST, CurveOutputFormat.PG_ARRAY_AS_STRING],
)
def test_as_offer_curves_of_integer_quantities(output_format):
    frame = as_offers_frame()
    frame["QUANTITY MW1"] = frame["QUANTITY MW1"].fillna(0).astype(int)
    frame["QUANTITY MW2"] = frame["QUANTITY MW2"].fillna(0).astype(int)

    assert_same_frames(
        process_as_offer_curves(frame.copy(), output_format=output_format),
        reference_process_as_offer_curves(frame.copy(), output_format=output_format),
    )


def test_resource_as_offers_without_qse_and_dme(monkeypatch):
    frame = (
        as_offers_frame()
        .drop(columns=["QSE", "DME"])
        .rename(columns={"Resource Name": "Generation Resource Name"})
    )
    actual = process_dam_or_gen_load_as_offers(
        frame.copy(),
        output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
    )
    monkeypatch.setattr(
        ercot_60d_utils,
        "process_as_offer_curves",
        reference_process_as_offer_curves,
    )

    assert_same_frames(
        actual,
        process_dam_or_gen_load_as_offers(
            frame.copy(),
            output_format=CurveOutputFormat.PG_ARRAY_AS_STRING,
        ),
    )


@pytest.mark.parametrize(
    ("spinning_column", "fast_frequency_column"),
    [
        ("AS Capability RRSPF", "AS Capability RRSFF"),
        # The names in files starting with Operating Day March 29, 2026
        ("AS Capability RRSPFR", "AS Capability RRSFFR"),
    ],
)
def test_sced_esr_responsive_reserve_capabilities(
    spinning_column,
    fast_frequency_column,
):
    frame = pd.DataFrame(
        {
            "SCED Timestamp": [pd.Timestamp("2026-10-28 00:00:31", tz="US/Central")],
            "Resource Name": ["ADL_ESR1"],
            spinning_column: [60.0],
            fast_frequency_column: [12.5],
        },
    )

    processed = process_sced_esr(frame)

    assert processed["AS Capability RRSPF"].tolist() == [60.0]
    assert processed["AS Capability RRSFF"].tolist() == [12.5]


def disclosure_zip(report_type_id: int, operating_day: str) -> zipfile.ZipFile:
    iso = Ercot()
    document = iso._get_document(
        report_type_id=report_type_id,
        date=pd.Timestamp(operating_day, tz=iso.default_timezone)
        + pd.DateOffset(days=60),
        constructed_name_contains="60_Day_DAM_Disclosure.zip"
        if report_type_id == SIXTY_DAY_DAM_DISCLOSURE_REPORTS_RTID
        else "60_Day_SCED_Disclosure",
    )
    source = zipfile.ZipFile(
        io.BytesIO(requests.get(document.url, timeout=120).content),
    )
    # The row-by-row version takes minutes for a whole day, so keep about one in twenty
    # of the resources and settlement points in the large files, with all of their rows.
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as shortened:
        for member in source.infolist():
            with source.open(member) as file:
                frame = pd.read_csv(file, dtype=str, keep_default_na=False)
            if member.file_size > 1_000_000:
                name_column = next(
                    column
                    for label in ("Resource", "Settlement Point", "QSE")
                    for column in frame.columns
                    if column.startswith(label) or column.endswith(f"{label} Name")
                )
                is_kept = frame[name_column].map(
                    lambda name: zlib.crc32(name.encode()) % 20 == 0,
                )
                frame = frame[is_kept]
            shortened.writestr(member.filename, frame.to_csv(index=False))
    return zipfile.ZipFile(buffer)


# Recent days, a spring-forward day and a fall-back day.
OPERATING_DAYS = ["2026-10-08", "2026-03-08", "2025-11-02"]


@pytest.mark.integration
@pytest.mark.parametrize("output_format", list(CurveOutputFormat))
@pytest.mark.parametrize("operating_day", OPERATING_DAYS)
@pytest.mark.parametrize(
    "report_type_id",
    [SIXTY_DAY_DAM_DISCLOSURE_REPORTS_RTID, SIXTY_DAY_SCED_DISCLOSURE_REPORTS_RTID],
)
def test_disclosures_match_the_row_by_row_version(
    monkeypatch,
    report_type_id,
    operating_day,
    output_format,
):
    archive = disclosure_zip(report_type_id, operating_day)
    handle = (
        Ercot()._handle_60_day_dam_disclosure
        if report_type_id == SIXTY_DAY_DAM_DISCLOSURE_REPORTS_RTID
        else Ercot()._handle_60_day_sced_disclosure
    )
    actual = handle(archive, process=True, output_format=output_format)
    monkeypatch.setattr(
        ercot_60d_utils,
        "_join_pairs_by_row",
        reference_join_pairs_by_row,
    )
    monkeypatch.setattr(
        ercot_60d_utils,
        "extract_curve_as_pg_string",
        reference_extract_curve_as_pg_string,
    )
    monkeypatch.setattr(
        ercot_60d_utils,
        "process_as_offer_curves",
        reference_process_as_offer_curves,
    )
    expected = handle(archive, process=True, output_format=output_format)

    assert set(actual) == set(expected)
    for key in expected:
        assert_same_frames(actual[key], expected[key])
