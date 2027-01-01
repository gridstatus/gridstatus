"""Offline checks for the opt-in provider wrapper."""

import unittest
from unittest.mock import Mock

import pandas as pd

from gridstatus.load_forecast import get_load_forecast_vintages


class TestProviderVintages(unittest.TestCase):
    def setUp(self):
        self.raw = pd.DataFrame(
            {
                "Interval Start": [pd.Timestamp("2025-01-02T03:00:00Z")],
                "Interval End": [pd.Timestamp("2025-01-02T04:00:00Z")],
                "Publish Time": [pd.Timestamp("2025-01-01T22:00:00Z")],
                "Load Forecast": [7545],
            },
        )

    def test_selects_from_history_and_keeps_source_label(self):
        provider = Mock()
        provider.iso_id = "pjm"
        provider.get_load_forecast = Mock()
        provider.get_load_forecast_historical = Mock(return_value=self.raw)
        result = get_load_forecast_vintages(
            provider,
            "2025-01-02",
            as_of="2025-01-01T22:30:00Z",
            allow_proxy_times=True,
            verbose=True,
        )
        self.assertEqual(result["Time Source"].tolist(), ["Evaluation"])
        provider.get_load_forecast.assert_not_called()
        provider.get_load_forecast_historical.assert_called_once_with(
            date="2025-01-02",
            verbose=True,
        )

    def test_passes_range_and_provider_options_without_selectors(self):
        provider = Mock()
        provider.iso_id = "ercot"
        provider.get_load_forecast = Mock(return_value=self.raw)
        result = get_load_forecast_vintages(
            provider,
            "2025-01-01",
            end="2025-01-02",
            forecast_type="test",
            publish_time="2025-01-01T22:00:00Z",
        )
        self.assertEqual(result["Load Forecast"].tolist(), [7545])
        provider.get_load_forecast.assert_called_once_with(
            date="2025-01-01",
            end="2025-01-02",
            forecast_type="test",
        )

    def test_strict_filter_rejects_proxies_before_fetch(self):
        provider = Mock(iso_id="caiso")
        with self.assertRaisesRegex(ValueError, "Scheduled publication"):
            get_load_forecast_vintages(
                provider,
                "2025-01-02",
                as_of="2025-01-01T22:00:00Z",
            )
        provider.get_load_forecast.assert_not_called()

    def test_operator_without_iso_id(self):
        class AESO:
            get_load_forecast = Mock(return_value=self.raw)

        data = get_load_forecast_vintages(AESO(), "2025-01-02")
        self.assertEqual(data["Time Source"].tolist(), ["Scheduled publication"])
