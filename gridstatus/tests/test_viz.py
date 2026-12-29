import pandas as pd
import plotly
import pytest

import gridstatus


@pytest.mark.parametrize("explicit_hour", [False, True])
def test_dam_heat_map(explicit_hour):
    times = pd.date_range("2026-01-15", periods=2, freq="h", tz="US/Pacific")
    locations = ["TH_NP15_GEN-APND", "TH_SP15_GEN-APND", "TH_ZP26_GEN-APND"]
    df = pd.DataFrame(
        {
            "Time": list(times) * 3,
            "Location": [location for location in locations for _ in times],
            "LMP": [10.25, 20.75, -5.25, 0.75, 30.25, 40.75],
        },
    )
    if explicit_hour:
        # Deliberately differ from Time to verify that Hour takes precedence.
        df["Hour"] = [11, 12] * 3

    columns = df.columns.tolist()
    fig = gridstatus.viz.dam_heat_map(df)
    assert df.columns.tolist() == columns
    assert isinstance(fig, plotly.graph_objs._figure.Figure)
    assert list(fig.data[0].x) == ([11, 12] if explicit_hour else [1, 2])
    assert list(fig.data[0].y) == locations
    assert fig.data[0].z.tolist() == [[10, 21], [-5, 1], [30, 41]]
    assert "01/15/2026" in fig.layout.title.text


def test_dam_heat_map_of_filtered_rows():
    df = pd.DataFrame(
        {
            "Time": pd.Timestamp("2026-01-15", tz="US/Pacific"),
            "Location": ["TH_NP15_GEN-APND", "TH_SP15_GEN-APND"],
            "LMP": [10.25, 20.75],
        },
    )

    fig = gridstatus.viz.dam_heat_map(df[df["Location"] == "TH_SP15_GEN-APND"])

    assert fig.data[0].z.tolist() == [[21]]
    assert "01/15/2026" in fig.layout.title.text


def test_load_over_time():
    iso = gridstatus.CAISO()
    today = pd.Timestamp.now(tz=iso.default_timezone).normalize()
    df = iso.get_load(today - pd.DateOffset(days=1))

    fig = gridstatus.viz.load_over_time(df)
    assert isinstance(fig, plotly.graph_objs._figure.Figure)
    assert [trace.name for trace in fig.data] == ["Load"]
    assert list(fig.data[0].y) == df["Load"].tolist()
    assert fig.layout.title.text == "Load Over Time"

    fig = gridstatus.viz.load_over_time(df, iso="CAISO")
    assert fig.layout.title.text == "Load Over Time - CAISO"


def test_load_over_time_draws_a_line_for_each_area():
    time = pd.date_range("2026-01-15", periods=2, freq="h", tz="US/Pacific")
    df = pd.DataFrame(
        {
            "Time": time,
            "Interval Start": time,
            "Interval End": time + pd.Timedelta(hours=1),
            "Load": [30, 40],
            "West": [10, 15],
        },
    )

    fig = gridstatus.viz.load_over_time(df)
    assert {trace.name: list(trace.y) for trace in fig.data} == {
        "Load": [30, 40],
        "West": [10, 15],
    }
