from enum import StrEnum

import numpy as np
import pandas as pd

from gridstatus.gs_logging import setup_gs_logger


class CurveOutputFormat(StrEnum):
    """Output format for extracted offer curves.

    - ``LIST``: Returns Python list-of-lists per cell (default).
    - ``PG_ARRAY_AS_STRING``: Returns PostgreSQL array strings like
      '{{mw,price},{mw,price}}' directly, using ~3x less peak memory.
    """

    LIST = "list"
    PG_ARRAY_AS_STRING = "pg_array_as_string"


logger = setup_gs_logger()

DAM_GEN_RESOURCE_KEY = "dam_gen_resource"
DAM_LOAD_RESOURCE_KEY = "dam_load_resource"
DAM_GEN_RESOURCE_AS_OFFERS_KEY = "dam_gen_resource_as_offers"
DAM_LOAD_RESOURCE_AS_OFFERS_KEY = "dam_load_resource_as_offers"
DAM_ENERGY_ONLY_OFFER_AWARDS_KEY = "dam_energy_only_offer_awards"
DAM_ENERGY_ONLY_OFFERS_KEY = "dam_energy_only_offers"
DAM_PTP_OBLIGATION_BID_AWARDS_KEY = "dam_ptp_obligation_bid_awards"
DAM_PTP_OBLIGATION_BIDS_KEY = "dam_ptp_obligation_bids"
DAM_ENERGY_BID_AWARDS_KEY = "dam_energy_bid_awards"
DAM_ENERGY_BIDS_KEY = "dam_energy_bids"
DAM_PTP_OBLIGATION_OPTION_KEY = "dam_ptp_obligation_option"
DAM_PTP_OBLIGATION_OPTION_AWARDS_KEY = "dam_ptp_obligation_option_awards"
DAM_ESR_KEY = "dam_esr"
DAM_ESR_AS_OFFERS_KEY = "dam_esr_as_offers"
DAM_AS_ONLY_AWARDS_KEY = "dam_as_only_awards"
DAM_AS_ONLY_OFFERS_KEY = "dam_as_only_offers"

SCED_LOAD_RESOURCE_KEY = "sced_load_resource"
SCED_GEN_RESOURCE_KEY = "sced_gen_resource"
SCED_ESR_KEY = "sced_esr"
SCED_SMNE_KEY = "sced_smne"
SCED_AS_OFFER_UPDATES_IN_OP_HOUR_KEY = "sced_as_offer_updates_in_op_hour"
SCED_RESOURCE_AS_OFFERS_KEY = "sced_resource_as_offers"


# Same for both generation and load
DAM_RESOURCE_AS_OFFERS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "DME",
    "Resource Name",
    "Multi-Hour Block Flag",
    "Block Indicators",
    "RRS Offer Curve",
    "RRSPFR Offer Curve",
    "RRSFFR Offer Curve",
    "RRSUFR Offer Curve",
    "ECRS Offer Curve",
    "OFFEC Offer Curve",
    "ONLINE NONSPIN Offer Curve",
    "REGUP Offer Curve",
    "REGDOWN Offer Curve",
    "OFFLINE NONSPIN Offer Curve",
]

DAM_GEN_RESOURCE_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "DME",
    "Resource Name",
    "Resource Type",
    "Settlement Point Name",
    "Resource Status",
    "HSL",
    "LSL",
    "Start Up Hot",
    "Start Up Inter",
    "Start Up Cold",
    "Min Gen Cost",
    "Awarded Quantity",
    "Energy Settlement Point Price",
    "RegUp Awarded",
    "RegUp MCPC",
    "RegDown Awarded",
    "RegDown MCPC",
    "RRS Awarded",
    "RRSPFR Awarded",
    "RRSFFR Awarded",
    "RRSUFR Awarded",
    "RRS MCPC",
    "ECRSSD Awarded",
    "ECRS MCPC",
    "NonSpin Awarded",
    "NonSpin MCPC",
    "QSE submitted Curve",
]

DAM_LOAD_RESOURCE_COLUMNS = [
    "Time",
    "Interval Start",
    "Interval End",
    "Resource Name",
    "Max Power Consumption for Load Resource",
    "Low Power Consumption for Load Resource",
    "RegUp Awarded",
    "RegUp MCPC",
    "RegDown Awarded",
    "RegDown MCPC",
    "RRS Awarded",
    "RRSPFR Awarded",
    "RRSFFR Awarded",
    "RRSUFR Awarded",
    "RRS MCPC",
    "ECRSSD Awarded",
    "ECRSMD Awarded",
    "ECRS MCPC",
    "NonSpin Awarded",
    "NonSpin MCPC",
]


DAM_ENERGY_ONLY_OFFER_AWARDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Settlement Point Name",
    "QSE",
    "Offer ID",
    "Energy Only Offer Award in MW",
    "Settlement Point Price",
]

DAM_ENERGY_ONLY_OFFERS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Settlement Point Name",
    "QSE",
    "Energy Only Offer ID",
    "Energy Only Offer Curve",
    "Multi-Hour Block Indicator",
    "Block or Curve indicator",
]

DAM_PTP_OBLIGATION_BID_AWARDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "Settlement Point Source",
    "Settlement Point Sink",
    "Bid ID",
    "PtP Bid Award - MW",
    "PtP Bid - Price",
]

DAM_PTP_OBLIGATION_BIDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "Settlement Point Source",
    "Settlement Point Sink",
    "Bid ID",
    "PtP Bid - MW",
    "PtP Bid - Price",
    "Multi-Hour Block Indicator",
]

DAM_ENERGY_BID_AWARDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Settlement Point Name",
    "QSE",
    "Bid ID",
    "Energy Only Bid Award in MW",
    "Settlement Point Price",
]

DAM_ENERGY_BIDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Settlement Point Name",
    "QSE",
    "Energy Only Bid ID",
    "Energy Only Bid Curve",
    "Multi-Hour Block Indicator",
    "Block or Curve indicator",
]

DAM_PTP_OBLIGATION_OPTION_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "Settlement Point Source",
    "Settlement Point Sink",
    "Offer ID",
    "CRR ID",
    "MW",
    "Price",
    "Multi-Hour Block Indicator",
]

# All except Multi-Hour Block Indicator
DAM_PTP_OBLIGATION_OPTION_AWARDS_COLUMNS = DAM_PTP_OBLIGATION_OPTION_COLUMNS[:-1]

DAM_ESR_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "DME",
    "Resource Name",
    "Resource Type",
    "Settlement Point Name",
    "Resource Status",
    "HSL",
    "LSL",
    "Start Up Hot",
    "Start Up Inter",
    "Start Up Cold",
    "Min Gen Cost",
    "Awarded Quantity",
    "Energy Settlement Point Price",
    "RegUp Awarded",
    "RegUp MCPC",
    "RegDown Awarded",
    "RegDown MCPC",
    "RRSPFR Awarded",
    "RRSFFR Awarded",
    "RRSUFR Awarded",
    "RRS MCPC",
    "ECRSSD Awarded",
    "ECRS MCPC",
    "NonSpin Awarded",
    "NonSpin MCPC",
    "QSE submitted Curve",
]

# Same columns as gen/load resource AS offers
DAM_ESR_AS_OFFERS_COLUMNS = DAM_RESOURCE_AS_OFFERS_COLUMNS[:]

DAM_AS_ONLY_AWARDS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "AS Type",
    "Offer ID",
    "Quantity1 Award",
    "Quantity2 Award",
    "Quantity3 Award",
    "Quantity4 Award",
    "Quantity5 Award",
    "Total Award",
    "MCPC",
]

DAM_AS_ONLY_OFFERS_COLUMNS = [
    "Interval Start",
    "Interval End",
    "QSE",
    "AS Type",
    "Offer ID",
    "Offer Curve",
]

SCED_GEN_RESOURCE_COLUMNS = [
    "SCED Timestamp",
    "QSE",
    "DME",
    "Resource Name",
    "Resource Type",
    "Telemetered Resource Status",
    "Output Schedule",
    "HSL",
    "HASL",
    "HDL",
    "LSL",
    "LASL",
    "LDL",
    "Base Point",
    "Telemetered Net Output",
    "AS Responsibility for RegUp",
    "AS Responsibility for RegDown",
    "AS Responsibility for RRS",
    "AS Responsibility for RRSFFR",
    "AS Responsibility for NonSpin",
    "AS Responsibility for ECRS",
    "SCED1 Offer Curve",
    "SCED2 Offer Curve",
    "Start Up Cold Offer",
    "Start Up Hot Offer",
    "Start Up Inter Offer",
    "Min Gen Cost",
    "SCED TPO Offer Curve",
    "Ramp Rate Up",
    "Ramp Rate Down",
    "AS Capability RegUp",
    "AS Capability RegDown",
    "AS Capability ECRS",
    "AS Capability NonSpin",
    "AS Capability RRSPF",
    "AS Capability RRSFF",
    "AS Awards NonSpin",
    "AS Awards RRSFFR",
    "AS Awards RRSPFR",
    "AS Awards RRSUFR",
    "AS Awards ECRS",
    "AS Awards RegUp",
    "AS Awards RegDown",
]

SCED_LOAD_RESOURCE_COLUMNS = [
    "SCED Timestamp",
    "QSE",
    "DME",
    "Resource Name",
    "Telemetered Resource Status",
    "Max Power Consumption",
    "Low Power Consumption",
    "Real Power Consumption",
    "HASL",
    "HDL",
    "LASL",
    "LDL",
    "Base Point",
    "AS Responsibility for RRS",
    "AS Responsibility for RRSFFR",
    "AS Responsibility for NonSpin",
    "AS Responsibility for RegUp",
    "AS Responsibility for RegDown",
    "AS Responsibility for ECRS",
    "SCED Bid to Buy Curve",
    "Ramp Rate Up",
    "Ramp Rate Down",
    "AS Capability RegUp",
    "AS Capability RegDown",
    "AS Capability ECRS",
    "AS Capability NonSpin",
    "AS Capability RRSPF",
    "AS Capability RRSFF",
    "AS Capability RRSUF",
    "AS Awards NonSpin",
    "AS Awards RRSFFR",
    "AS Awards RRSPFR",
    "AS Awards RRSUFR",
    "AS Awards ECRS",
    "AS Awards RegUp",
    "AS Awards RegDown",
    "Self Provided RRSFFR",
    "Self Provided RRSUFR",
    "Self Provided ECRS",
]

SCED_SMNE_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Interval Time",
    "Interval Number",
    "Resource Name",
    "Interval Value",
]

SCED_ESR_COLUMNS = [
    "SCED Timestamp",
    "QSE",
    "DME",
    "Resource Name",
    "Resource Type",
    "SCED1 Offer Curve",
    "SCED2 Offer Curve",
    "Output Schedule",
    "HSL",
    "HDL",
    "LSL",
    "LDL",
    "Telemetered Resource Status",
    "Base Point",
    "Telemetered Net Output",
    "Ramp Rate Up",
    "Ramp Rate Down",
    "AS Capability RegUp",
    "AS Capability RegDown",
    "AS Capability ECRS",
    "AS Capability NonSpin",
    "AS Capability RRSPF",
    "AS Capability RRSFF",
    "SOC",
    "Min SOC",
    "Max SOC",
    "AS Awards NonSpin",
    "AS Awards RRSFFR",
    "AS Awards RRSPFR",
    "AS Awards RRSUFR",
    "AS Awards ECRS",
    "AS Awards RegUp",
    "AS Awards RegDown",
    "Bid Type",
    "Start Up Cold Offer",
    "Start Up Hot Offer",
    "Start Up Inter Offer",
    "Min Gen Cost",
    "SCED TPO Offer Curve",
    "Proxy Extension",
]

SCED_AS_OFFER_UPDATES_IN_OP_HOUR_COLUMNS = [
    "Interval Start",
    "Interval End",
    "Resource Name",
    "AS Type",
    "Count of Updates During Operating Period",
]

SCED_RESOURCE_AS_OFFERS_COLUMNS = [
    "SCED Timestamp",
    "Resource Name",
    "Curve Type",
    "URS Offer Curve",
    "DRS Offer Curve",
    "RRSPFR Offer Curve",
    "RRSUFR Offer Curve",
    "RRSFFR Offer Curve",
    "NonSpin Offer Curve",
    "ECRS Offer Curve",
]


def _categorize_strings(df):
    """Convert object columns to category dtype, skipping curve columns.

    Curve columns (ending in 'Curve') and 'Block Indicators' contain structured
    data (lists or serialized arrays) that should not be categorized.
    """
    df = df.copy()
    for col in df.select_dtypes(include=["object"]).columns:
        if col.endswith("Curve") or col == "Block Indicators":
            continue
        df[col] = df[col].astype("category")
    return df


def match_gen_load_names(list1, list2):
    """Match generator and load names"""
    list1.sort()
    list2.sort()
    prefix_dict = {}
    for item in list2:
        prefix = item.split("_")[0]
        if prefix not in prefix_dict:
            prefix_dict[prefix] = []
        prefix_dict[prefix].append(item)

    result = {}
    for item in list1:
        prefix = item.split("_")[0]
        if prefix_dict.get(prefix):
            result[item] = prefix_dict[prefix].pop(0)
        else:
            print(f"No match found for {item}")

    return result


def make_storage_resources(data):
    sced_gen = data["sced_gen_resource"][
        ["Resource Name", "QSE", "DME", "Resource Type"]
    ].drop_duplicates()
    sced_gen_storage_names = sced_gen[sced_gen["Resource Type"] == "PWRSTR"][
        "Resource Name"
    ].unique()
    sced_load_all = data["sced_load_resource"]["Resource Name"].unique()
    matched_load_gen_names = match_gen_load_names(sced_gen_storage_names, sced_load_all)

    storage_resources = (
        pd.DataFrame(
            {
                "gridstatus_id": list(matched_load_gen_names.keys()),
                "ercot_gen_resource_name": list(matched_load_gen_names.keys()),
                "ercot_load_resource_name": list(matched_load_gen_names.values()),
            },
        )
        .merge(
            data["settlement_point_mapping"],
            how="left",
            left_on="ercot_gen_resource_name",
            right_on="Resource Name",
        )
        .drop(columns=["Resource Name"])
        .merge(
            sced_gen,
            how="left",
            left_on="ercot_gen_resource_name",
            right_on="Resource Name",
        )
        .drop(columns=["Resource Name"])
        .rename(columns={"Settlement Point Name": "settlement_point_name"})
    )

    # Fill missing settlement point names with manual matches
    manual_matches = {
        "ESTONIAN_BES1": "ESTONIAN_ALL",
        "FENCESLR_BESS1": "FENCESLR_ALL",
        "MV_VALV4_BESS": "MV_VALV4_RN",
        "RVRVLYS_ESS1": "RVRVLYS_ALL",
        "RVRVLYS_ESS2": "RVRVLYS_ALL",
        "WFTANK_ESS1": "WFTANK_ESS1",
        "LONESTAR_BESS": "LONESTAR_RN",
    }
    storage_resources["settlement_point_name"] = storage_resources[
        "settlement_point_name"
    ].fillna(storage_resources["ercot_gen_resource_name"].map(manual_matches))

    # Get SARA data and merge with storage_resources
    cols = [
        "gridstatus_id",
        "unit_name",
        "ercot_gen_resource_name",
        "ercot_load_resource_name",
        "settlement_point_name",
        "qse",
        "dme",
        "resource_type",
        "county",
        "zone",
        "in_service_year",
        "installed_capacity_rating",
        "summer_capacity_mw",
        "generation_interconnection_project_code",
    ]
    storage_resources = (
        storage_resources.merge(
            data["sara"],
            how="left",
            left_on="ercot_gen_resource_name",
            right_on="Unit Code",
        )
        .drop(columns=["Unit Code", "Fuel", "New Planned Project Additions to Report"])
        .rename(
            columns={
                "Unit Name": "unit_name",
                "County": "county",
                "Zone": "zone",
                "Generation Interconnection Project Code": "generation_interconnection_project_code",
                "In Service Year": "in_service_year",
                "Installed Capacity Rating": "installed_capacity_rating",
                "Summer Capacity (MW)": "summer_capacity_mw",
                "QSE": "qse",
                "DME": "dme",
                "Resource Type": "resource_type",
            },
        )[cols]
    )

    return storage_resources


def _value_texts(values: np.ndarray) -> np.ndarray:
    """Each value as ``f"{value}"`` formats it, formatting each distinct value once."""
    if values.dtype.kind == "f":
        # Bit patterns keep -0.0 apart from 0.0, which np.unique would merge.
        unique_patterns, inverse = np.unique(
            values.astype(np.float64).view(np.int64),
            return_inverse=True,
        )
        unique_values = unique_patterns.view(np.float64).astype(values.dtype)
    else:
        unique_values, inverse = np.unique(values, return_inverse=True)
    return np.array([f"{value}" for value in unique_values], dtype=object)[inverse]


def _join_pairs_by_row(mw_arr, price_arr, make_pairs, join_pairs, index):
    """One curve per row from the row's MW and price blocks, None for a row without
    a complete pair. Works on all pairs at once instead of row by row."""
    valid = ~(np.isnan(mw_arr) | np.isnan(price_arr))

    # Valid pairs in row-major order: each row's pairs in block order.
    rows, blocks = np.nonzero(valid)
    pairs = make_pairs(mw_arr[rows, blocks], price_arr[rows, blocks])

    result = np.full(len(index), None, dtype=object)
    if pairs:
        boundaries = np.flatnonzero(np.diff(rows)) + 1
        starts = np.concatenate(([0], boundaries)).tolist()
        ends = np.concatenate((boundaries, [len(pairs)])).tolist()
        for row, start, end in zip(rows[starts].tolist(), starts, ends):
            result[row] = join_pairs(pairs[start:end])
    return pd.Series(result, index=index)


def extract_curve_as_pg_string(df, mw_cols, price_cols):
    """Like extract_curve() but returns PG array strings directly.

    Returns pd.Series of strings like '{{100.0,25.5},{200.0,60.0}}'
    instead of Python list-of-lists. ~3x less peak memory. Each distinct value is
    formatted once and the pairs are joined per row from whole-array operations.
    """
    return _join_pairs_by_row(
        df[mw_cols].round(2).values,  # (N, blocks) float64
        df[price_cols].round(2).values,
        make_pairs=lambda mw, price: [
            f"{{{mw_text},{price_text}}}"
            for mw_text, price_text in zip(
                _value_texts(mw).tolist(),
                _value_texts(price).tolist(),
            )
        ],
        join_pairs=lambda pairs: "{" + ",".join(pairs) + "}",
        index=df.index,
    )


def extract_curve(
    df,
    curve_name=None,
    mw_suffix="-MW",
    price_suffix="-Price",
    mw_cols=None,
    price_cols=None,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    """Extract offer curve from dataframe columns.

    Supports two modes:

    1. Auto-detect columns by curve_name prefix (default):
       Looks for columns like "{curve_name}-MW1", "{curve_name}-Price1"

    2. Explicit column lists:
       Pass mw_cols and price_cols directly for custom column patterns, such as
       ``mw_cols=["QUANTITY_MW1", "QUANTITY_MW2"]`` and
       ``price_cols=["PRICE1_URS", "PRICE2_URS"]``

    Args:
        df: DataFrame with curve data columns.
        curve_name: Prefix for auto-detecting MW/Price columns.
        mw_suffix: Suffix for MW columns in auto-detect mode.
        price_suffix: Suffix for price columns in auto-detect mode.
        mw_cols: Explicit list of MW column names.
        price_cols: Explicit list of price column names.
        output_format: CurveOutputFormat.LIST (default) returns Python list-of-lists
            per cell. CurveOutputFormat.PG_ARRAY_AS_STRING returns PG array strings like
            '{{mw,price},{mw,price}}' directly, using ~3x less peak memory.
    """
    if mw_cols is None or price_cols is None:
        # Auto-detect by prefix
        mw_cols = [x for x in df.columns if x.startswith(curve_name + mw_suffix)]
        price_cols = [x for x in df.columns if x.startswith(curve_name + price_suffix)]

    if len(mw_cols) == 0 or len(price_cols) == 0:
        return np.nan

    if output_format == CurveOutputFormat.PG_ARRAY_AS_STRING:
        return extract_curve_as_pg_string(df, mw_cols, price_cols)

    mw_arr = df[mw_cols].round(2).values.astype(float)
    price_arr = df[price_cols].round(2).values.astype(float)

    return _join_pairs_by_row(
        mw_arr,
        price_arr,
        make_pairs=lambda mw, price: [
            [mw_value, price_value]
            for mw_value, price_value in zip(mw.tolist(), price.tolist())
        ],
        join_pairs=lambda pairs: pairs,
        index=df.index,
    )


def process_dam_gen(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    time_cols = [
        "Interval Start",
        "Interval End",
    ]

    resource_cols = [
        "QSE",
        "DME",
        "Resource Name",
        "Resource Type",
        "Settlement Point Name",
    ]

    telemetry_cols = [
        "Resource Status",
        "HSL",
        "LSL",
        "Start Up Hot",
        "Start Up Inter",
        "Start Up Cold",
        "Min Gen Cost",
    ]

    energy_award_cols = [
        "Awarded Quantity",
        "Energy Settlement Point Price",
    ]

    as_cols = [
        "RegUp Awarded",
        "RegUp MCPC",
        "RegDown Awarded",
        "RegDown MCPC",
        "RRS Awarded",
        "RRSPFR Awarded",
        "RRSFFR Awarded",
        "RRSUFR Awarded",
        "RRS MCPC",
        "ECRSSD Awarded",
        "ECRS MCPC",
        "NonSpin Awarded",
        "NonSpin MCPC",
    ]

    curve = "QSE submitted Curve"

    df[curve] = extract_curve(df, "QSE submitted Curve", output_format=output_format)

    all_cols = resource_cols + telemetry_cols + energy_award_cols + as_cols + [curve]

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    df = _categorize_strings(df)
    return df


def process_dam_load(df):
    time_cols = [
        "Time",
        "Interval Start",
        "Interval End",
    ]

    resource_cols = ["Load Resource Name"]

    telemetry_cols = [
        "Max Power Consumption for Load Resource",
        "Low Power Consumption for Load Resource",
    ]

    as_cols = [
        "RegUp Awarded",
        "RegUp MCPC",
        "RegDown Awarded",
        "RegDown MCPC",
        "RRS Awarded",
        "RRSPFR Awarded",
        "RRSFFR Awarded",
        "RRSUFR Awarded",
        "RRS MCPC",
        "ECRSSD Awarded",
        "ECRSMD Awarded",
        "ECRS MCPC",
        "NonSpin Awarded",
        "NonSpin MCPC",
    ]

    all_cols = resource_cols + telemetry_cols + as_cols

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    # rename for consistency
    # with gen columns
    df = df.rename(
        columns={
            "Load Resource Name": "Resource Name",
        },
    )

    df = _categorize_strings(df)
    return df


def process_dam_esr(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    time_cols = [
        "Interval Start",
        "Interval End",
    ]

    resource_cols = [
        "QSE",
        "DME",
        "Resource Name",
        "Resource Type",
        "Settlement Point Name",
    ]

    telemetry_cols = [
        "Resource Status",
        "HSL",
        "LSL",
        "Start Up Hot",
        "Start Up Inter",
        "Start Up Cold",
        "Min Gen Cost",
    ]

    energy_award_cols = [
        "Awarded Quantity",
        "Energy Settlement Point Price",
    ]

    as_cols = [
        "RegUp Awarded",
        "RegUp MCPC",
        "RegDown Awarded",
        "RegDown MCPC",
        "RRSPFR Awarded",
        "RRSFFR Awarded",
        "RRSUFR Awarded",
        "RRS MCPC",
        "ECRSSD Awarded",
        "ECRS MCPC",
        "NonSpin Awarded",
        "NonSpin MCPC",
    ]

    curve = "QSE submitted Curve"

    df[curve] = extract_curve(df, "QSE submitted Curve", output_format=output_format)

    all_cols = resource_cols + telemetry_cols + energy_award_cols + as_cols + [curve]

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    df = _categorize_strings(df)
    return df


def process_dam_esr_as_offers(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    return process_as_offer_curves(df, output_format=output_format)


def process_dam_or_gen_load_as_offers(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    if "QSE" not in df.columns:
        # after Interval End
        index = df.columns.tolist().index("Interval End") + 1
        df.insert(index, "QSE", np.nan)

    if "DME" not in df.columns:
        # after QSE
        index = df.columns.tolist().index("QSE") + 1
        df.insert(index, "DME", np.nan)

    df = df.rename(
        columns={
            "Load Resource Name": "Resource Name",
            "Generation Resource Name": "Resource Name",
        },
    )

    return process_as_offer_curves(df, output_format=output_format)


def _curve_with_null_prices(
    pairs: np.ndarray,
    dtype: np.dtype,
    use_pg: bool,
) -> str | list:
    """A curve of [price, MW] pairs with null in place of each blank value."""
    if np.issubdtype(dtype, np.integer):
        # Integer columns have no blanks
        rows = pairs.astype(dtype).tolist()
    else:
        rows = [
            [None if np.isnan(value) else value for value in pair]
            for pair in pairs.tolist()
        ]
    if not use_pg:
        return rows
    return (
        "{"
        + ",".join(
            "{"
            + ",".join("NULL" if value is None else str(value) for value in pair)
            + "}"
            for pair in rows
        )
        + "}"
    )


def process_as_offer_curves(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    """Build one row per interval, resource, QSE and DME with an offer curve per
    ancillary service.

    Block Indicators are the block indicators of the group's row with the most of
    them, among the block columns any row of the group fills. A service's curve
    comes from the group's row with a price for it (the lowest QUANTITY MW1 when
    several rows have one), as one [price, MW] pair per block for as many blocks as
    that row has block indicators. A block's MW quantity is shared by every service
    offered in the row, and a blank price means the service was not offered at that
    block, so the block keeps its position with a null price: the pair at position i
    is block i in every service's curve from that row. A service with no price at any
    block has no curve. The groups are found with whole-frame operations rather than a
    pandas call per group.
    """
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

    use_pg = output_format == CurveOutputFormat.PG_ARRAY_AS_STRING

    group_columns = ["Interval Start", "Interval End", "Resource Name", "QSE", "DME"]
    # We must use dropna=False because QSE and DME may be all null. Groups are
    # numbered in sorted key order, the order groupby iterates them.
    group_numbers = (
        df.groupby(group_columns, dropna=False, sort=True).ngroup().to_numpy()
    )
    # Rows by group, keeping each group's rows in frame order.
    rows_by_group = np.argsort(group_numbers, kind="stable")
    sorted_group_numbers = group_numbers[rows_by_group]
    group_starts = np.flatnonzero(
        np.concatenate(([True], sorted_group_numbers[1:] != sorted_group_numbers[:-1])),
    )
    group_ends = np.concatenate((group_starts[1:], [len(rows_by_group)]))

    key_values = df[group_columns].to_numpy(dtype=object)
    flags = df["Multi-Hour Block Flag"].to_numpy(dtype=object)
    block_values = df[block_columns].to_numpy(dtype=object)
    blocks_present = df[block_columns].notna().to_numpy()
    block_present_counts = blocks_present.sum(axis=1)

    service_offers = {}
    for service in present_ancillary_services:
        price_columns = [f"PRICE{i} {service}" for i in range(1, block_count + 1)]
        # Columns like ["PRICE1 RRSPFR", "QUANTITY MW1", "PRICE2 RRSPFR", ...]
        column_list = []
        for i in range(1, block_count + 1):
            column_list.extend([f"PRICE{i} {service}", f"QUANTITY MW{i}"])
        # A curve's values take the common dtype of the columns it uses: those of
        # the first k blocks.
        prefix_dtypes = [None] + [
            np.result_type(*df[column_list[: 2 * blocks]].dtypes)
            for blocks in range(1, block_count + 1)
        ]
        service_offers[service] = (
            df[column_list].to_numpy(dtype=np.float64),
            df[price_columns].notna().any(axis=1).to_numpy(),
            df["QUANTITY MW1"].to_numpy(dtype=np.float64),
            prefix_dtypes,
        )

    constructed_data = []

    for start, end in zip(group_starts.tolist(), group_ends.tolist()):
        rows = rows_by_group[start:end]
        first_row = rows[0]
        interval_start, interval_end, resource_name, qse, dme = key_values[first_row]

        # The block indicators of the row with the most of them, among the columns
        # with a value in any row of the group.
        if len(rows) == 1:
            columns_with_values = blocks_present[first_row]
            block_row = first_row
        else:
            columns_with_values = blocks_present[rows].any(axis=0)
            block_row = rows[int(np.argmax(block_present_counts[rows]))]

        group_data = {
            "Interval Start": interval_start,
            "Interval End": interval_end,
            "QSE": qse,
            "DME": dme,
            "Resource Name": resource_name,
            "Multi-Hour Block Flag": flags[first_row],
            "Block Indicators": block_values[block_row][columns_with_values].tolist(),
        }

        for service, (
            values,
            has_price,
            quantity_mw1,
            prefix_dtypes,
        ) in service_offers.items():
            # Rows with a price for this service. This should be only 1 row
            offer_rows = rows[has_price[rows]]
            curve = None
            if len(offer_rows) > 0:
                if len(offer_rows) > 1:
                    # We've identified an issue where
                    # there are sometimes multiple offers for the same service at
                    # the same interval. In theory this should never happen. The
                    # QUANTITY MW are only different by 0.1, so we just take the row
                    # with the lowest quantity. This is a temporary fix until we can
                    # figure out why this is happening.
                    logger.info(
                        f"Found {len(offer_rows)} rows for {resource_name}across "
                        f"columns for {service}. Taking the row with the lowest "
                        "quantity",
                    )
                    offer_rows = offer_rows[
                        np.argsort(quantity_mw1[offer_rows], kind="stable")
                    ]
                offer_row = offer_rows[0]
                # Only keep the number of block indicators that are non-null
                kept_blocks = int(block_present_counts[offer_row])
                row_pairs = values[offer_row, : 2 * kept_blocks].reshape(-1, 2)
                if (~np.isnan(row_pairs[:, 0])).any():
                    curve = _curve_with_null_prices(
                        row_pairs,
                        prefix_dtypes[kept_blocks],
                        use_pg,
                    )

            curve_name = f"{service} Offer Curve"
            group_data[curve_name] = curve

            for missing_service in missing_ancillary_services:
                group_data[f"{missing_service} Offer Curve"] = None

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


def process_dam_energy_only_offer_awards(df):
    df = df.rename(
        columns={"Settlement Point": "Settlement Point Name", "QSE Name": "QSE"},
    )

    df = df[DAM_ENERGY_ONLY_OFFER_AWARDS_COLUMNS].sort_values(
        ["Interval Start", "Settlement Point Name"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_energy_only_offers(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    df = df.rename(
        columns={
            "Settlement Point": "Settlement Point Name",
            "QSE Name": "QSE",
            "Block/Curve indicator": "Block or Curve indicator",
        },
    )

    curve_name = "Energy Only Offer"

    df[curve_name + " Curve"] = extract_curve(
        df,
        curve_name,
        mw_suffix=" MW",
        price_suffix=" Price",
        output_format=output_format,
    )

    df = df[DAM_ENERGY_ONLY_OFFERS_COLUMNS].sort_values(
        ["Interval Start", "Settlement Point Name"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_ptp_obligation_bid_awards(df):
    df = df.rename(columns={"QSE Name": "QSE"})

    df = df[DAM_PTP_OBLIGATION_BID_AWARDS_COLUMNS].sort_values(
        ["Interval Start", "QSE"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_ptp_obligation_bids(df):
    df = df.rename(columns={"QSE Name": "QSE"})

    df = df[DAM_PTP_OBLIGATION_BIDS_COLUMNS].sort_values(["Interval Start", "QSE"])
    df = _categorize_strings(df)
    return df


def process_dam_energy_bid_awards(df):
    df = df.rename(
        columns={"Settlement Point": "Settlement Point Name", "QSE Name": "QSE"},
    )

    df = df[DAM_ENERGY_BID_AWARDS_COLUMNS].sort_values(
        ["Interval Start", "Settlement Point Name"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_energy_bids(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    df = df.rename(
        columns={
            "Settlement Point": "Settlement Point Name",
            "QSE Name": "QSE",
            "Block/Curve indicator": "Block or Curve indicator",
        },
    )

    curve_name = "Energy Only Bid"

    df[curve_name + " Curve"] = extract_curve(
        df,
        curve_name,
        mw_suffix=" MW",
        price_suffix=" Price",
        output_format=output_format,
    )

    df = df[DAM_ENERGY_BIDS_COLUMNS].sort_values(
        ["Interval Start", "Settlement Point Name"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_ptp_obligation_option(df):
    df = df.rename(columns={"QSE Name": "QSE"})

    df = df[DAM_PTP_OBLIGATION_OPTION_COLUMNS].sort_values(["Interval Start", "QSE"])
    df = _categorize_strings(df)
    return df


def process_dam_ptp_obligation_option_awards(df):
    df = df.rename(columns={"QSE Name": "QSE"})

    df = df[DAM_PTP_OBLIGATION_OPTION_AWARDS_COLUMNS].sort_values(
        ["Interval Start", "QSE"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_as_only_awards(df):
    df = df.rename(
        columns={
            "QSE Name": "QSE",
            "Quantity1_Award": "Quantity1 Award",
            "Quantity2_Award": "Quantity2 Award",
            "Quantity3_Award": "Quantity3 Award",
            "Quantity4_Award": "Quantity4 Award",
            "Quantity5_Award": "Quantity5 Award",
            "Total_Award": "Total Award",
        },
    )

    for col in DAM_AS_ONLY_AWARDS_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan

    df = df[DAM_AS_ONLY_AWARDS_COLUMNS].sort_values(
        ["Interval Start", "QSE", "AS Type", "Offer ID"],
    )
    df = _categorize_strings(df)
    return df


def process_dam_as_only_offers(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    df = df.rename(columns={"QSE Name": "QSE"})

    df["Offer Curve"] = extract_curve(
        df,
        "AS Only Offer",
        mw_suffix=" MW",
        price_suffix=" Price",
        output_format=output_format,
    )

    for col in DAM_AS_ONLY_OFFERS_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan

    df = df[DAM_AS_ONLY_OFFERS_COLUMNS].sort_values(
        ["Interval Start", "QSE", "AS Type", "Offer ID"],
    )
    df = _categorize_strings(df)
    return df


# ERCOT renamed the RRS AS Capability columns in the 60-Day SCED Gen, Load and ESR
# Resource files starting with Operating Day March 29, 2026 (RRSPF->RRSPFR,
# RRSFF->RRSFFR, RRSUF->RRSUFR). Map them back to the original names so the
# output columns stay the same for both old and new files.
SCED_AS_CAPABILITY_NEW_TO_OLD = {
    "AS Capability RRSPFR": "AS Capability RRSPF",
    "AS Capability RRSFFR": "AS Capability RRSFF",
    "AS Capability RRSUFR": "AS Capability RRSUF",
}


def process_sced_gen(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    # Strip whitespace from column names
    df.columns = df.columns.str.strip()
    time_cols = [
        "SCED Timestamp",
    ]

    resource_cols = ["QSE", "DME", "Resource Name", "Resource Type"]

    telemetry_cols = [
        "Telemetered Resource Status",
        "Output Schedule",
        "HSL",
        "HASL",
        "HDL",
        "LSL",
        "LASL",
        "LDL",
        "Base Point",
        "Telemetered Net Output",
        "Ramp Rate Up",
        "Ramp Rate Down",
    ]

    as_cols = [
        "Ancillary Service REGUP",
        "Ancillary Service REGDN",
        "Ancillary Service RRS",
        "Ancillary Service RRSFFR",
        "Ancillary Service NSRS",
        "Ancillary Service ECRS",
        "AS Capability REGUP",
        "AS Capability REGDN",
        "AS Capability ECRS",
        "AS Capability NSPIN",
        "AS Capability RRSPF",
        "AS Capability RRSFF",
        "AS Awards NSPIN",
        "AS Awards RRSFFR",
        "AS Awards RRSPFR",
        "AS Awards RRSUFR",
        "AS Awards ECRS",
        "AS Awards REGUP",
        "AS Awards REGDN",
    ]

    tpo_cols = [
        "Start Up Cold Offer",
        "Start Up Hot Offer",
        "Start Up Inter Offer",
        "Min Gen Cost",
        "SCED TPO Offer Curve",
    ]

    sced1_offer_col = "SCED1 Offer Curve"
    sced2_offer_col = "SCED2 Offer Curve"

    df[sced1_offer_col] = extract_curve(df, "SCED1 Curve", output_format=output_format)
    df[sced2_offer_col] = extract_curve(df, "SCED2 Curve", output_format=output_format)
    df[tpo_cols[-1]] = extract_curve(df, "Submitted TPO", output_format=output_format)

    all_cols = (
        resource_cols
        + telemetry_cols
        + as_cols
        + [sced1_offer_col, sced2_offer_col]
        + tpo_cols
    )

    df = df.rename(columns=SCED_AS_CAPABILITY_NEW_TO_OLD)

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    # standardized to same naming as load
    # clean up column names
    df = df.rename(
        columns={
            "Ancillary Service RRS": "AS Responsibility for RRS",
            "Ancillary Service RRSFFR": "AS Responsibility for RRSFFR",
            "Ancillary Service NSRS": "AS Responsibility for NonSpin",
            "Ancillary Service REGUP": "AS Responsibility for RegUp",
            "Ancillary Service REGDN": "AS Responsibility for RegDown",
            "Ancillary Service ECRS": "AS Responsibility for ECRS",
            # Rename REGUP -> RegUp, REGDN -> RegDown, NSPIN -> NonSpin
            "AS Capability REGUP": "AS Capability RegUp",
            "AS Capability REGDN": "AS Capability RegDown",
            "AS Capability NSPIN": "AS Capability NonSpin",
            "AS Awards REGUP": "AS Awards RegUp",
            "AS Awards REGDN": "AS Awards RegDown",
            "AS Awards NSPIN": "AS Awards NonSpin",
        },
    )

    df = _categorize_strings(df[SCED_GEN_RESOURCE_COLUMNS])
    return df


def process_sced_load(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    time_cols = [
        "SCED Timestamp",
    ]

    resource_cols = ["QSE", "DME", "Resource Name"]

    telemetry_cols = [
        "Telemetered Resource Status",
        "Max Power Consumption",
        "Low Power Consumption",
        "Real Power Consumption",
        "HASL",
        "HDL",
        "LASL",
        "LDL",
        "Base Point",
        "Self Provided RRSFFR",
        "Self Provided RRSUFR",
        "Self Provided ECRS",
        "Ramp Rate Up",
        "Ramp Rate Down",
    ]

    as_cols = [
        "AS Responsibility for RRS",
        "AS Responsibility for RRSFFR",
        "AS Responsibility for NonSpin",
        "AS Responsibility for RegUp",
        "AS Responsibility for RegDown",
        "AS Responsibility for ECRS",
        "AS Awards NSPIN",
        "AS Awards RRSFFR",
        "AS Awards RRSPFR",
        "AS Awards RRSUFR",
        "AS Awards ECRS",
        "AS Awards REGUP",
        "AS Awards REGDN",
        "AS Capability NSPIN",
        "AS Capability ECRS",
        "AS Capability REGUP",
        "AS Capability REGDN",
        "AS Capability RRSPF",
        "AS Capability RRSFF",
        "AS Capability RRSUF",
    ]

    bid_curve_col = "SCED Bid to Buy Curve"

    df[bid_curve_col] = extract_curve(
        df,
        "SCED Bid to Buy Curve",
        output_format=output_format,
    )

    all_cols = resource_cols + telemetry_cols + as_cols + [bid_curve_col]
    df = df.rename(columns=SCED_AS_CAPABILITY_NEW_TO_OLD)

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    df = df.rename(
        columns={
            # Rename REGUP -> RegUp, REGDN -> RegDown, NSPIN -> NonSpin
            "AS Capability REGUP": "AS Capability RegUp",
            "AS Capability REGDN": "AS Capability RegDown",
            "AS Capability NSPIN": "AS Capability NonSpin",
            "AS Awards REGUP": "AS Awards RegUp",
            "AS Awards REGDN": "AS Awards RegDown",
            "AS Awards NSPIN": "AS Awards NonSpin",
        },
    )

    df = _categorize_strings(df[SCED_LOAD_RESOURCE_COLUMNS])
    return df


def process_sced_esr(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    time_cols = [
        "SCED Timestamp",
    ]

    resource_cols = ["QSE", "DME", "Resource Name", "Resource Type"]

    telemetry_cols = [
        "Output Schedule",
        "HSL",
        "HDL",
        "LSL",
        "LDL",
        "Telemetered Resource Status",
        "Base Point",
        "Telemetered Net Output",
        "Ramp Rate Up",
        "Ramp Rate Down",
    ]

    as_cols = [
        "AS Capability REGUP",
        "AS Capability REGDN",
        "AS Capability ECRS",
        "AS Capability NSPIN",
        "AS Capability RRSPF",
        "AS Capability RRSFF",
        "AS Awards NSPIN",
        "AS Awards RRSFFR",
        "AS Awards RRSPFR",
        "AS Awards RRSUFR",
        "AS Awards ECRS",
        "AS Awards REGUP",
        "AS Awards REGDN",
    ]

    # SOC columns added in Feb 2026 ESR data
    soc_cols = [
        "State of Charge",
        "Minimum SOC",
        "Maximum SOC",
    ]

    tpo_cols = [
        "Start Up Cold Offer",
        "Start Up Hot Offer",
        "Start Up Inter Offer",
        "Min Gen Cost",
        "SCED TPO Offer Curve",
    ]

    other_cols = [
        "Bid_Type",
        "Proxy Extension",
    ]

    sced1_offer_col = "SCED1 Offer Curve"
    sced2_offer_col = "SCED2 Offer Curve"

    df[sced1_offer_col] = extract_curve(df, "SCED1 Curve", output_format=output_format)
    df[sced2_offer_col] = extract_curve(df, "SCED2 Curve", output_format=output_format)
    df[tpo_cols[-1]] = extract_curve(df, "Submitted TPO", output_format=output_format)

    all_cols = (
        resource_cols
        + [sced1_offer_col, sced2_offer_col]
        + telemetry_cols
        + as_cols
        + soc_cols
        + other_cols
        + tpo_cols
    )

    df = df.rename(columns=SCED_AS_CAPABILITY_NEW_TO_OLD)

    for col in all_cols:
        if col not in df.columns:
            df[col] = np.nan

    df = df[time_cols + all_cols]

    df = df.rename(
        columns={
            # Rename REGUP -> RegUp, REGDN -> RegDown, NSPIN -> NonSpin
            "AS Capability REGUP": "AS Capability RegUp",
            "AS Capability REGDN": "AS Capability RegDown",
            "AS Capability NSPIN": "AS Capability NonSpin",
            "AS Awards REGUP": "AS Awards RegUp",
            "AS Awards REGDN": "AS Awards RegDown",
            "AS Awards NSPIN": "AS Awards NonSpin",
            # Rename Bid_Type -> Bid Type
            "Bid_Type": "Bid Type",
            # Rename SOC columns
            "State of Charge": "SOC",
            "Minimum SOC": "Min SOC",
            "Maximum SOC": "Max SOC",
        },
    )

    df = _categorize_strings(df[SCED_ESR_COLUMNS])
    return df


def process_sced_as_offer_updates_in_op_hour(df):
    """Process SCED AS Offer Updates in Operating Hour data.

    This data tracks the count of Ancillary Service offer updates
    made by resources during operating hours.

    Expects df to already have Interval Start/End from parse_doc().
    """
    df = _categorize_strings(df[SCED_AS_OFFER_UPDATES_IN_OP_HOUR_COLUMNS])
    return df


def process_sced_resource_as_offers(
    df,
    output_format: CurveOutputFormat | str = CurveOutputFormat.LIST,
):
    """Process SCED Resource AS Offers data.

    This data contains ancillary service offer curves at the SCED timestamp level.
    Each row has price/quantity pairs for each AS type across 6 blocks.

    Source columns: PRICEn_URS, PRICEn_DRS, PRICEn_RRSPF, PRICEn_RRSUF,
    PRICEn_RRSFF, PRICEn_NS, PRICEn_ECRS, QUANTITY_MWn (n=1-6)

    Creates offer curves for each AS type. Format depends on output_format:
    list-of-lists like [[mw, price], ...] or PG array strings.

    Args:
        df: DataFrame with raw SCED resource AS offers data.
        output_format: "list" (default) returns Python list-of-lists per cell.
            "pg_array_as_string" returns PG array strings like '{{mw,price},{mw,price}}'
            directly, using ~3x less peak memory.
    """
    # ERCOT renamed the AS-price column suffixes in late March 2026
    # (_URS->_REGUP, _DRS->_REGDN, _NS->_NSPIN, _RRSPF->_RRSPFR,
    # _RRSUF->_RRSUFR, _RRSFF->_RRSFFR). Rename them back to the original names
    # so the curve-type and curve-extraction logic below works unchanged for
    # both old and new files.
    new_to_old_suffix = {
        "_REGUP": "_URS",
        "_REGDN": "_DRS",
        "_RRSPFR": "_RRSPF",
        "_RRSUFR": "_RRSUF",
        "_RRSFFR": "_RRSFF",
        "_NSPIN": "_NS",
    }

    def _rename_suffix(col):
        for new_suffix, old_suffix in new_to_old_suffix.items():
            if col.endswith(new_suffix):
                return col[: -len(new_suffix)] + old_suffix
        return col

    df = df.rename(columns=_rename_suffix)

    price_cols = [c for c in df.columns if c.startswith("PRICE")]
    quantity_cols = [c for c in df.columns if c.startswith("QUANTITY_MW")]

    if "Offer Type" in df.columns:
        # Files starting with Operating Day June 25, 2026 carry an explicit
        # Offer Type column, so the curve type no longer needs to be inferred
        # from which price columns hold values. The explicit column is also
        # required: these files contain ECRS-only rows under both ONRES and
        # OFFNS, which no price-column pattern can tell apart.
        offer_type_to_curve_type = {
            "ONRES": "Online",
            "OFFNS": "Offline",
            "REGDN": "Regulation Down",
        }
        unknown_offer_types = set(df["Offer Type"].dropna().unique()) - set(
            offer_type_to_curve_type,
        )
        if unknown_offer_types:
            raise ValueError(
                f"Unknown offer type(s) found: {sorted(unknown_offer_types)}",
            )
        df["Curve Type"] = df["Offer Type"].map(offer_type_to_curve_type)

        # These files also pad every resource out to all three offer types with
        # rows holding no price or quantity values. Earlier files had no such
        # rows, so drop them to keep the output consistent.
        has_any_value = (df[price_cols + quantity_cols].fillna(0) != 0).any(axis=1)
        df = df[has_any_value].copy()
    else:
        # First create a curve_type column with the logic:
        # regulation down : values only in _DRS columns and not in other columns
        # offline: values in _NS and optionally _ECRS columns and not in other
        # columns
        # online : values in any column except for _DRS
        drs_cols = [c for c in price_cols if c.endswith("_DRS")]
        ns_cols = [c for c in price_cols if c.endswith("_NS")]
        non_drs_cols = [c for c in price_cols if not c.endswith("_DRS")]

        # Use fillna(0) so that NaN values are treated as "no value" (same as
        # zero). ERCOT corrected files (April 4, 2026+) use NaN instead of zero
        # for empty AS Sub-Type Offer Prices (see ERCOT notice M-B040326-01).
        has_drs = (df[drs_cols].fillna(0) != 0).any(axis=1)
        has_non_drs = (df[non_drs_cols].fillna(0) != 0).any(axis=1)
        has_ns = (df[ns_cols].fillna(0) != 0).any(axis=1)

        non_drs_ns_ecrs_cols = [
            c for c in non_drs_cols if not c.endswith(("_NS", "_ECRS"))
        ]
        has_non_drs_ns_ecrs = (df[non_drs_ns_ecrs_cols].fillna(0) != 0).any(axis=1)

        df["Curve Type"] = "unknown"
        df.loc[has_drs & ~has_non_drs, "Curve Type"] = "Regulation Down"
        df.loc[has_non_drs & has_non_drs_ns_ecrs, "Curve Type"] = "Online"
        df.loc[has_ns & ~has_drs & ~has_non_drs_ns_ecrs, "Curve Type"] = "Offline"

        if any(df["Curve Type"] == "unknown"):
            raise ValueError("Unknown curve type found")

    # Map source column suffixes to output curve names
    as_type_mapping = {
        "URS": "URS Offer Curve",
        "DRS": "DRS Offer Curve",
        "RRSPF": "RRSPFR Offer Curve",
        "RRSUF": "RRSUFR Offer Curve",
        "RRSFF": "RRSFFR Offer Curve",
        "NS": "NonSpin Offer Curve",
        "ECRS": "ECRS Offer Curve",
    }

    # Find the number of blocks by counting QUANTITY_MW columns
    qty_cols = sorted([col for col in df.columns if col.startswith("QUANTITY_MW")])
    block_count = len(qty_cols)

    if block_count == 0:
        return df

    # Extract MW column names (shared across all AS types)
    mw_cols = [f"QUANTITY_MW{i}" for i in range(1, block_count + 1)]

    use_pg = output_format == CurveOutputFormat.PG_ARRAY_AS_STRING
    extract_fn = extract_curve_as_pg_string if use_pg else extract_curve

    # Extract curves for each AS type
    for as_suffix, curve_col in as_type_mapping.items():
        as_price_cols = [f"PRICE{i}_{as_suffix}" for i in range(1, block_count + 1)]
        as_price_cols = [c for c in as_price_cols if c in df.columns]

        if not as_price_cols:
            df[curve_col] = None
            continue

        df[curve_col] = extract_fn(
            df,
            mw_cols=mw_cols[: len(as_price_cols)],
            price_cols=as_price_cols,
        )

        # Free source price columns immediately to reduce peak memory
        if use_pg:
            df.drop(columns=as_price_cols, inplace=True, errors="ignore")

    # Drop shared MW columns after all extractions
    if use_pg:
        df.drop(columns=mw_cols, inplace=True, errors="ignore")

    df = _categorize_strings(df[SCED_RESOURCE_AS_OFFERS_COLUMNS])
    return df


# # backup for more node names
# pd.read_html("https://www.ercot.com/content/cdr/html/current_np6788.html", skiprows=3)[0][0]
# # todo add in QSE
# # todo prefix and county match
