"""Offline forecast selection tests. Inputs are synthetic, in MW."""

import unittest

import pandas as pd

from gridstatus.load_forecast import select_load_forecast_vintages


def _frame() -> pd.DataFrame:
    # First and second 01:00 local time on the fall clock change.
    start = pd.Timestamp("2025-11-02T05:00:00Z").tz_convert("America/New_York")
    hour = pd.Timedelta(hours=1)
    times = [
        start - hour,
        start - 2 * hour,
        start,
        start + hour,
        pd.NaT,
        start - hour,
    ]
    df = pd.DataFrame(
        {
            "Interval Start": [start] * 5 + [start + hour],
            "Publish Time": times,
            "Load Forecast": [120, 110, 125, 125, 999, 130],
        },
    )
    df["Interval End"] = df["Interval Start"] + hour
    df["Time"] = df["Interval Start"]
    return df


class TestLoadForecastVintages(unittest.TestCase):
    def setUp(self):
        self.frame = _frame()

    def select(self, iso="ercot", **kwargs):
        return select_load_forecast_vintages(self.frame, iso_id=iso, **kwargs)

    def test_audit_does_not_change_input_or_infer_backfill(self):
        original = self.frame.copy()
        result = self.select()
        pd.testing.assert_frame_equal(original, self.frame)
        self.assertNotIn("Time", result)
        self.assertTrue(result["Backfilled Actual"].isna().all())
        self.assertEqual(
            result["Vintage Timing"].tolist(),
            [
                "Before interval",
                "Before interval",
                "During interval",
                "After interval",
                "Unknown",
                "Before interval",
            ],
        )

    def test_keep_nonredundant_time(self):
        self.frame["Time"] = self.frame["Interval End"]
        self.assertIn("Time", self.select())

    def test_exact_across_timezones(self):
        result = self.select(publish_time="2025-11-02T00:00:00-04:00")
        self.assertEqual(result["Load Forecast"].tolist(), [120, 130])
        self.assertEqual(str(result["Vintage Time"].dt.tz), "America/New_York")

    def test_exact_late_version_for_audit(self):
        result = self.select(publish_time="2025-11-02T06:00:00Z")
        self.assertEqual(result["Vintage Timing"].tolist(), ["After interval"])

    def test_inclusive_as_of_before_start_with_dst_fold(self):
        for cutoff in ["2025-11-02T04:00:00Z", "2025-11-02T10:00:00Z"]:
            result = self.select(as_of=cutoff)
            self.assertEqual(result["Load Forecast"].tolist(), [120, 130])
            self.assertEqual(result["Interval Start"].nunique(), 2)

    def test_cutoff_between_releases(self):
        data = self.select(as_of="2025-11-02T03:59:59Z")
        self.assertEqual(data["Load Forecast"].tolist(), [110])

    def test_absent_match_returns_empty_with_schema(self):
        for key in ["publish_time", "as_of"]:
            result = self.select(**{key: "2025-11-02T02:59:00Z"})
            self.assertTrue(result.empty)
            self.assertEqual(list(result), list(self.select()))

    def test_no_timing_information_does_not_select(self):
        self.frame["Publish Time"] = self.frame["Publish Time"].where(
            self.frame["Load Forecast"] < 0,
        )
        self.assertTrue(self.select(as_of="2025-11-02T15:00:00Z").empty)
        self.assertTrue(self.select()["Vintage Timing"].eq("Unknown").all())

    def test_known_actual_excluded_from_as_of_only(self):
        self.frame["Backfilled Actual"] = pd.array(
            [True, False, None, None, None, None],
            dtype="boolean",
        )
        result = self.select(as_of="2025-11-02T04:00:00Z")
        self.assertEqual(result["Load Forecast"].tolist(), [110, 130])
        self.assertTrue(self.select()["Backfilled Actual"].iloc[0])

    def test_no_truthy_string_flags(self):
        self.frame["Backfilled Actual"] = "False"
        with self.assertRaisesRegex(ValueError, "boolean"):
            self.select()
        with self.assertRaisesRegex(ValueError, "boolean"):
            self.select(allow_proxy_times="false")

    def test_provider_sources_and_explicit_opt_in(self):
        cases = {
            "pjm": "Evaluation",
            "nyiso": "File update",
            "isone": "Creation",
            "caiso": "Scheduled publication",
            "spp": "File hour",
            "miso": "Assumed midnight",
        }
        for iso, role in cases.items():
            with self.subTest(iso=iso):
                self.frame = _frame()
                if iso in {"nyiso", "isone"}:
                    self.frame = self.frame.rename(
                        columns={"Publish Time": "Forecast Time"},
                    )
                self.assertTrue(self.select(iso)["Time Source"].eq(role).all())
                with self.assertRaisesRegex(ValueError, "allow_proxy_times"):
                    self.select(iso, as_of="2025-11-02T04:00:00Z")
                data = self.select(
                    iso,
                    publish_time="2025-11-02T04:00:00Z",
                    allow_proxy_times=True,
                )
                self.assertEqual(data["Load Forecast"].tolist(), [120, 130])
                self.assertTrue(data["Time Source"].eq(role).all())

    def test_unknown_provider_is_audit_only(self):
        self.assertTrue(self.select("new")["Time Source"].eq("Unknown").all())
        with self.assertRaisesRegex(ValueError, "No load forecast time source"):
            self.select("new", as_of="2025-11-02T04:00:00Z", allow_proxy_times=True)

    def test_long_form_avoids_cross_zone_leakage_and_preserves_ties(self):
        self.frame = self.frame.iloc[[0, 1, 0]].copy()
        self.frame["BAA"] = ["A", "B", "A"]
        self.frame["Load Forecast"] = [101, 200, 102]
        data = self.select(as_of="2025-11-02T04:00:00Z", series_by=["BAA"])
        self.assertEqual(data["Load Forecast"].tolist(), [101, 200, 102])

    def test_invalid_cutoffs(self):
        for value in ["2025-11-02", pd.NaT, "2025-11-02 01:00"]:
            with self.assertRaisesRegex(ValueError, "timezone-aware"):
                self.select(as_of=value)
        cutoff = "2025-11-02T04:00:00Z"
        with self.assertRaisesRegex(ValueError, "only one"):
            self.select(as_of=cutoff, publish_time=cutoff)

    def test_unqualified_datetime_fields(self):
        for name in ["Publish Time", "Interval Start", "Interval End"]:
            self.frame = _frame()
            self.frame[name] = self.frame[name].dt.tz_localize(None)
            with self.assertRaisesRegex(ValueError, "timezone-aware"):
                self.select()

    def test_reject_bad_intervals(self):
        self.frame.loc[0, "Interval End"] = self.frame["Interval Start"].iloc[0]
        with self.assertRaisesRegex(ValueError, "later end"):
            self.select()

    def test_reject_ambiguous_time_columns(self):
        self.frame["Forecast Time"] = self.frame["Publish Time"]
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.select()

    def test_reject_misconfigured_series(self):
        for keys in [("Missing",), "BAA", ("Time",), ("Interval End",)]:
            with self.assertRaises(ValueError):
                self.select(series_by=keys)

    def test_require_the_native_source_column(self):
        with self.assertRaisesRegex(ValueError, "native Forecast Time"):
            self.select("nyiso")
        self.frame = self.frame.rename(columns={"Publish Time": "Forecast Time"})
        with self.assertRaisesRegex(ValueError, "native Publish Time"):
            self.select("ercot")

    def test_same_release_at_one_start_and_before_the_next(self):
        # A single release can be too late for one delivery and valid for the
        # next. Neither the order of the rows nor the cutoff changes that.
        first = pd.Timestamp("2025-08-22T01:00:00Z")
        second = first + pd.Timedelta(hours=1)
        earlier = first - pd.Timedelta(hours=1)
        self.frame = pd.DataFrame(
            {
                "Interval Start": [second, first, second, first],
                "Interval End": [second, first, second, first],
                "Publish Time": [earlier, first, first, earlier],
                "Load Forecast": [41000, 45000, 42869, 44095],
            },
        )
        self.frame["Interval End"] += pd.Timedelta(hours=1)
        for frame in (self.frame, self.frame.iloc[::-1]):
            result = select_load_forecast_vintages(
                frame,
                iso_id="ercot",
                as_of=first,
            ).sort_values("Interval Start")
            self.assertEqual(result["Vintage Time"].tolist(), [earlier, first])
            self.assertEqual(result["Load Forecast"].tolist(), [44095, 42869])
