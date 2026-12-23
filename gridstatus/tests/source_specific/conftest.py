import os
import time
from pathlib import Path

import pytest

CAISO_OASIS_RECORD_COOLDOWN_SECONDS = 30

# GitHub gives no secrets to pull requests from forks or Dependabot, so CI sets
# SECRETS_UNAVAILABLE there and these files are left out. Anywhere else, a missing
# credential still fails.
CREDENTIALS_BY_TEST_FILE = {
    "test_aeso.py": "AESO_API_KEY",
    "test_eia.py": "EIA_API_KEY",
    "test_epa.py": "EPA_API_KEY",
    "test_ercot_api.py": "ERCOT_API_PASSWORD",
    "test_get_lmp_split_equivalence.py": "PJM_API_KEY",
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


_last_caiso_oasis_record_time: float | None = None


@pytest.fixture(autouse=True)
def caiso_oasis_record_cooldown(request: pytest.FixtureRequest):
    """Pause between CAISO OASIS tests when re-recording VCR cassettes.

    CAISO rate-limits OASIS to roughly one request every few seconds. When
    ``VCR_RECORD_MODE=all``, back-to-back tests that hit the same endpoint can
    get HTTP 429 unless we pause between them.

    Pair with ``@pytest.mark.real_sleep`` on the test so ``time.sleep`` is not
    mocked during recording.
    """
    global _last_caiso_oasis_record_time

    recording = os.getenv("VCR_RECORD_MODE", "new_episodes") == "all"
    marked = request.node.get_closest_marker("caiso_oasis") is not None

    if recording and marked and _last_caiso_oasis_record_time is not None:
        elapsed = time.time() - _last_caiso_oasis_record_time
        wait = CAISO_OASIS_RECORD_COOLDOWN_SECONDS - elapsed
        if wait > 0:
            time.sleep(wait)

    yield

    if recording and marked:
        _last_caiso_oasis_record_time = time.time()
