import os

import certifi

from gridstatus import ieso, miso_api
from gridstatus.certificates import ca_bundle_with_pinned_chain


def test_bundle_adds_pinned_chain_to_public_roots():
    for pinned in (ieso.CERTIFICATES_CHAIN_FILE, miso_api.CERTIFICATES_CHAIN_FILE):
        assert os.path.isfile(pinned)
        with open(ca_bundle_with_pinned_chain(pinned), "rb") as f:
            bundle = f.read()
        with open(certifi.where(), "rb") as f:
            assert f.read() in bundle
        with open(pinned, "rb") as f:
            assert f.read() in bundle


def test_bundle_is_built_once_per_chain():
    first = ca_bundle_with_pinned_chain(ieso.CERTIFICATES_CHAIN_FILE)
    assert ca_bundle_with_pinned_chain(ieso.CERTIFICATES_CHAIN_FILE) == first
