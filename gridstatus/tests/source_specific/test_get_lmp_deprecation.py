import warnings

import pandas as pd
import pytest

import gridstatus
from gridstatus.base import Markets
from gridstatus.ercot import (
    ELECTRICAL_BUS_LOCATION_TYPE,
    SETTLEMENT_POINT_LOCATION_TYPE,
)
from gridstatus.nyiso import NYISOLocationType

STUB_LMP_DF = pd.DataFrame(
    {
        "Time": pd.to_datetime(["2024-01-02 00:00:00"]).tz_localize("US/Eastern"),
        "Interval Start": pd.to_datetime(["2024-01-02 00:00:00"]).tz_localize(
            "US/Eastern",
        ),
        "Interval End": pd.to_datetime(["2024-01-02 01:00:00"]).tz_localize(
            "US/Eastern",
        ),
        "Market": ["DAY_AHEAD_HOURLY"],
        "Location": ["A"],
        "Location Type": ["Zone"],
        "LMP": [1.0],
        "Energy": [1.0],
        "Congestion": [0.0],
        "Loss": [0.0],
    },
)


def _stub_get_lmp(*args, **kwargs):
    return STUB_LMP_DF.copy()


DEPRECATED_GET_LMP_CALLS = [
    (gridstatus.ISONE, {"date": "2024-01-02", "market": Markets.DAY_AHEAD_HOURLY}),
    (gridstatus.Ercot, {"date": "2024-01-02"}),
    (gridstatus.CAISO, {"date": "2024-01-02", "market": Markets.DAY_AHEAD_HOURLY}),
    (gridstatus.PJM, {"date": "2024-01-02", "market": Markets.DAY_AHEAD_HOURLY}),
    (gridstatus.MISO, {"date": "2024-01-02", "market": Markets.DAY_AHEAD_HOURLY}),
    (gridstatus.NYISO, {"date": "2024-01-02", "market": Markets.DAY_AHEAD_HOURLY}),
]

NEW_LMP_METHOD_CALLS = [
    (
        gridstatus.ISONE,
        "get_lmp_day_ahead_hourly",
        [{"market": Markets.DAY_AHEAD_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.ISONE,
        "get_lmp_real_time_hourly",
        [{"market": Markets.REAL_TIME_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.ISONE,
        "get_lmp_real_time_5_min",
        [{"market": Markets.REAL_TIME_5_MIN, "locations": "ALL"}],
    ),
    (
        gridstatus.Ercot,
        "get_lmp_by_settlement_point",
        [{"location_type": SETTLEMENT_POINT_LOCATION_TYPE}],
    ),
    (
        gridstatus.Ercot,
        "get_lmp_by_bus",
        [{"location_type": ELECTRICAL_BUS_LOCATION_TYPE}],
    ),
    (
        gridstatus.CAISO,
        "get_lmp_real_time_5_min",
        [{"market": Markets.REAL_TIME_5_MIN, "locations": "ALL"}],
    ),
    (
        gridstatus.CAISO,
        "get_lmp_real_time_15_min",
        [{"market": Markets.REAL_TIME_15_MIN, "locations": "ALL"}],
    ),
    (
        gridstatus.CAISO,
        "get_lmp_day_ahead_hourly",
        [{"market": Markets.DAY_AHEAD_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.PJM,
        "get_lmp_real_time_5_min",
        [{"market": Markets.REAL_TIME_5_MIN, "locations": "ALL"}],
    ),
    (
        gridstatus.PJM,
        "get_lmp_real_time_hourly",
        [{"market": Markets.REAL_TIME_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.PJM,
        "get_lmp_day_ahead_hourly",
        [{"market": Markets.DAY_AHEAD_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.MISO,
        "get_lmp_real_time_5_min",
        [{"market": Markets.REAL_TIME_5_MIN, "locations": "ALL"}],
    ),
    (
        gridstatus.MISO,
        "get_lmp_day_ahead_hourly",
        [{"market": Markets.DAY_AHEAD_HOURLY, "locations": "ALL"}],
    ),
    (
        gridstatus.MISO,
        "get_lmp_real_time_hourly_prelim",
        [{"market": Markets.REAL_TIME_HOURLY_PRELIM, "locations": "ALL"}],
    ),
    (
        gridstatus.MISO,
        "get_lmp_real_time_hourly_final",
        [{"market": Markets.REAL_TIME_HOURLY_FINAL, "locations": "ALL"}],
    ),
    (
        gridstatus.NYISO,
        "get_lmp_real_time_5_min",
        [
            {
                "market": Markets.REAL_TIME_5_MIN,
                "locations": "ALL",
                "location_type": NYISOLocationType.ZONE,
            },
            {
                "market": Markets.REAL_TIME_5_MIN,
                "locations": "ALL",
                "location_type": NYISOLocationType.GENERATOR,
            },
        ],
    ),
    (
        gridstatus.NYISO,
        "get_lmp_real_time_15_min",
        [
            {
                "market": Markets.REAL_TIME_15_MIN,
                "locations": "ALL",
                "location_type": NYISOLocationType.ZONE,
            },
            {
                "market": Markets.REAL_TIME_15_MIN,
                "locations": "ALL",
                "location_type": NYISOLocationType.GENERATOR,
            },
        ],
    ),
    (
        gridstatus.NYISO,
        "get_lmp_real_time_hourly",
        [
            {
                "market": Markets.REAL_TIME_HOURLY,
                "locations": "ALL",
                "location_type": NYISOLocationType.ZONE,
            },
            {
                "market": Markets.REAL_TIME_HOURLY,
                "locations": "ALL",
                "location_type": NYISOLocationType.GENERATOR,
            },
        ],
    ),
    (
        gridstatus.NYISO,
        "get_lmp_day_ahead_hourly",
        [
            {
                "market": Markets.DAY_AHEAD_HOURLY,
                "locations": "ALL",
                "location_type": NYISOLocationType.ZONE,
            },
            {
                "market": Markets.DAY_AHEAD_HOURLY,
                "locations": "ALL",
                "location_type": NYISOLocationType.GENERATOR,
            },
        ],
    ),
]


@pytest.mark.parametrize("iso_class,call_kwargs", DEPRECATED_GET_LMP_CALLS)
def test_get_lmp_emits_deprecation_warning(iso_class, call_kwargs, monkeypatch):
    iso = iso_class()
    monkeypatch.setattr(iso, "_get_lmp", _stub_get_lmp)

    with pytest.warns(DeprecationWarning):
        iso.get_lmp(**call_kwargs)


@pytest.mark.parametrize("iso_class,method_name,expected_calls", NEW_LMP_METHOD_CALLS)
def test_new_lmp_methods_forward_their_dataset(
    iso_class,
    method_name,
    expected_calls,
    monkeypatch,
):
    """Each per-dataset method asks _get_lmp for its own data without warning."""
    iso = iso_class()
    calls = []

    def record(date, **kwargs):
        calls.append(kwargs)
        return _stub_get_lmp()

    monkeypatch.setattr(iso, "_get_lmp", record)

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        getattr(iso, method_name)(date="2024-01-02")

    forwarded = [
        {key: call[key] for key in expected}
        for call, expected in zip(calls, expected_calls, strict=True)
    ]
    assert forwarded == expected_calls
