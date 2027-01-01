"""Select load forecast versions without conflating issue, file and posting times."""

from collections.abc import Sequence

import pandas as pd
from pandas.api.types import is_bool_dtype

# Sources are specific to get_load_forecast and PJM.get_load_forecast_historical.
# A column named "Publish Time" does not guarantee observed publication.
_TIME_SOURCES = {
    "aeso": "Scheduled publication",
    "caiso": "Scheduled publication",
    "ercot": "Document publication",
    "isone": "Creation",
    "miso": "Assumed midnight",
    "nyiso": "File update",
    "pjm": "Evaluation",
    "spp": "File hour",
}


def _aware_cutoff(value: str | pd.Timestamp) -> pd.Timestamp:
    cutoff = pd.Timestamp(value)
    if pd.isna(cutoff) or cutoff.tzinfo is None:
        raise ValueError("Use a timezone-aware cutoff with an explicit UTC offset")
    return cutoff


def _validate_selector(
    iso_id: str,
    publish_time: str | pd.Timestamp | None,
    as_of: str | pd.Timestamp | None,
    allow_proxy_times: bool,
) -> tuple[str, pd.Timestamp | None]:
    if not isinstance(allow_proxy_times, bool):
        raise ValueError("allow_proxy_times must be a boolean")
    if publish_time is not None and as_of is not None:
        raise ValueError("Specify only one of publish_time and as_of")
    source = _TIME_SOURCES.get(iso_id.lower(), "Unknown")
    instant = publish_time if publish_time is not None else as_of
    if instant is None:
        return source, None
    if source == "Unknown":
        raise ValueError(f"No load forecast time source defined for {iso_id}")
    if source != "Document publication" and not allow_proxy_times:
        raise ValueError(
            f"{iso_id} uses {source} time. Pass allow_proxy_times=True "
            "only to select by that proxy.",
        )
    return source, _aware_cutoff(instant)


def get_load_forecast_vintages(
    iso,
    date,
    end=None,
    *,
    publish_time: str | pd.Timestamp | None = None,
    as_of: str | pd.Timestamp | None = None,
    allow_proxy_times: bool = False,
    **kwargs,
) -> pd.DataFrame:
    """Fetch and annotate one operator's load forecasts across returned versions.

    Pass an ISO client, e.g. get_load_forecast_vintages(NYISO(), "2025-01-03").
    date, end and provider options select the input, using the provider's
    native date semantics. PJM uses the historical feed to get all versions.
    Other providers may retain only one snapshot. Selectors can only narrow
    the returned archive. For ERCOT use a date range to retrieve all reports.

    Use publish_time for exact matches, as_of for the latest pre-delivery
    version by the cutoff, or neither to audit all records. Selectors on
    estimated, creation, evaluation and file times require allow_proxy_times.
    See select_load_forecast_vintages for details.
    """
    iso_id = getattr(iso, "iso_id", type(iso).__name__).lower()
    # Check cutoff and provenance before making a potentially expensive request.
    _validate_selector(iso_id, publish_time, as_of, allow_proxy_times)
    fetch = (
        iso.get_load_forecast_historical if iso_id == "pjm" else iso.get_load_forecast
    )
    if end is not None:
        kwargs["end"] = end
    return select_load_forecast_vintages(
        fetch(date=date, **kwargs),
        iso_id=iso_id,
        publish_time=publish_time,
        as_of=as_of,
        allow_proxy_times=allow_proxy_times,
    )


def select_load_forecast_vintages(
    df: pd.DataFrame,
    *,
    iso_id: str,
    publish_time: str | pd.Timestamp | None = None,
    as_of: str | pd.Timestamp | None = None,
    allow_proxy_times: bool = False,
    series_by: Sequence[str] = (),
) -> pd.DataFrame:
    """Audit or select versions from one ISO's load forecast product.

    Accepts the native wide result of get_load_forecast or PJM's historical
    equivalent. Use series_by for long data, e.g. ("BAA",). All times must be
    timezone-aware. The returned Vintage Time is the provider's source time,
    whose meaning is described by Time Source. It need not be original issue.

    With no selector, retain every row. publish_time selects an exact instant,
    including late records for inspection. as_of selects the latest version per
    interval and series at or before the cutoff and strictly before delivery.
    Known backfilled actuals are ineligible for as_of. Equal-time ties are
    retained, so conflicting data cannot be silently resolved by row order.

    By default, selectors require a document publication timestamp. Explicitly
    opt in to selecting by proxies such as an evaluation or file update time
    with allow_proxy_times=True. Such results cannot establish what was public
    at the cutoff. Missing times remain in the audit but never match a selector.
    A late timestamp alone cannot identify a backfilled actual.

    Example::

        select_load_forecast_vintages(
            frame, iso_id="ercot", as_of="2025-06-01T10:00:00-05:00",
        )
    """
    source, cutoff = _validate_selector(
        iso_id,
        publish_time,
        as_of,
        allow_proxy_times,
    )
    if not df.columns.is_unique:
        raise ValueError("Duplicate column names")
    if isinstance(series_by, str):
        raise ValueError("Pass series_by as a sequence of column names")
    intervals = ["Interval Start", "Interval End"]
    keys = [*intervals, *series_by]
    if len(set(keys)) != len(keys) or not set(keys).issubset(df.columns):
        raise ValueError(f"Expected distinct interval and series columns: {keys}")
    if {"Time", "Forecast Time", "Publish Time"}.intersection(series_by):
        raise ValueError("Time columns cannot identify a series")
    times = df.columns.intersection(["Forecast Time", "Publish Time"])
    if len(times) != 1:
        raise ValueError("Expected exactly one of Forecast Time and Publish Time")
    expected = (
        "Forecast Time" if iso_id.lower() in {"nyiso", "isone"} else "Publish Time"
    )
    if source != "Unknown" and times[0] != expected:
        raise ValueError(f"{iso_id} requires its native {expected} column")
    if {"Time Source", "Vintage Time", "Vintage Timing"}.intersection(df.columns):
        raise ValueError("Expected a raw load forecast without vintage annotations")

    out = df.reset_index(drop=True).copy()
    for col in [*intervals, times[0]]:
        if not isinstance(out[col].dtype, pd.DatetimeTZDtype):
            raise ValueError(f"{col} must contain timezone-aware timestamps")
    start = out["Interval Start"]
    end = out["Interval End"]
    if start.isna().any() or end.isna().any() or (end <= start).any():
        raise ValueError("Each interval needs a valid start and a later end")
    if "Time" in out and out["Time"].notna().all() and out["Time"].eq(start).all():
        out = out.drop(columns="Time")

    out = out.rename(columns={times[0]: "Vintage Time"})
    vintage = out["Vintage Time"]
    out["Time Source"] = source
    out["Vintage Timing"] = "Unknown"
    out.loc[vintage < start, "Vintage Timing"] = "Before interval"
    out.loc[(vintage >= start) & (vintage < end), "Vintage Timing"] = "During interval"
    out.loc[vintage >= end, "Vintage Timing"] = "After interval"
    if "Backfilled Actual" not in out:
        out["Backfilled Actual"] = pd.Series(pd.NA, index=out.index, dtype="boolean")
    elif not is_bool_dtype(out["Backfilled Actual"]):
        raise ValueError("Backfilled Actual must be a boolean or nullable boolean")

    if cutoff is None:
        return out
    if publish_time is not None:
        return out.loc[vintage == cutoff].reset_index(drop=True)

    eligible = out.loc[
        (vintage <= cutoff)
        & (vintage < start)
        & ~out["Backfilled Actual"].fillna(False)
    ]
    grouped = eligible.groupby(keys, dropna=False, observed=True)
    latest = grouped["Vintage Time"].transform("max")
    return eligible.loc[eligible["Vintage Time"] == latest].reset_index(drop=True)
