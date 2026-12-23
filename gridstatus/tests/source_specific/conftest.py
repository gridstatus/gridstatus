import os
from pathlib import Path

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
