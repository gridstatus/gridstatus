import os
from pathlib import Path

import pandas as pd
import pytest

# GitHub gives no secrets to pull requests from forks or Dependabot, so CI sets
# SECRETS_UNAVAILABLE there and these files are left out. Anywhere else, a missing
# credential still fails.
CREDENTIALS_BY_TEST_FILE = {
    "test_aeso.py": "AESO_API_KEY",
    "test_eia.py": "EIA_API_KEY",
    "test_epa.py": "EPA_API_KEY",
    "test_ercot_api.py": "ERCOT_API_PASSWORD",
    "test_get_lmp_deprecation.py": "PJM_API_KEY",
    "test_gridstatus.py": "PJM_API_KEY",
    "test_isone_api.py": "ISONE_API_PASSWORD",
    "test_miso_api.py": "MISO_API_PRICING_SUBSCRIPTION_KEY",
    "test_pjm.py": "PJM_API_KEY",
}

secrets_unavailable = os.getenv("SECRETS_UNAVAILABLE") == "true"


class ModuleWithoutCredentials(pytest.Module):
    def collect(self):
        pytest.skip(f"{self.path.name} needs credentials", allow_module_level=True)


def pytest_pycollect_makemodule(
    module_path: Path,
    parent: pytest.Collector,
) -> pytest.Module | None:
    credential = CREDENTIALS_BY_TEST_FILE.get(module_path.name)
    if secrets_unavailable and credential and not os.getenv(credential):
        return ModuleWithoutCredentials.from_parent(parent, path=module_path)
    return None


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Pass a job whose only test file was left out for lack of credentials."""
    if secrets_unavailable and exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED:
        session.exitstatus = pytest.ExitCode.OK


# Sources have little data for a day that has just begun, and some daily reports come
# out in the morning. In past runs PJM and MISO still lacked some at 3 AM Eastern and
# had them all by 9:30 AM.
FIRST_HOUR_WITH_DATA_FOR_TODAY = 9
CURRENT_DATA_TEST_NAMES = ("today", "latest", "historical_with_date_range")


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Allow tests of current data to fail overnight in the ISO's time zone."""
    timezone = getattr(getattr(item.cls, "iso", None), "default_timezone", None)
    if timezone is None:
        return
    is_current_data_test = item.get_closest_marker("current_data") or any(
        name in item.originalname for name in CURRENT_DATA_TEST_NAMES
    )
    if (
        is_current_data_test
        and pd.Timestamp.now(tz=timezone).hour < FIRST_HOUR_WITH_DATA_FOR_TODAY
    ):
        item.add_marker(
            pytest.mark.xfail(reason="The source may have no data for today yet"),
        )
