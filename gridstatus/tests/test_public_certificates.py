import os

import certifi
import pytest
from cryptography import x509

from gridstatus.public_certificates import _DIR, ca_bundle

NAMES = ["ieso", "miso_api"]


def _read(path: str) -> str:
    with open(path) as f:
        return f.read()


def _certifi_root(subject: x509.Name) -> x509.Certificate | None:
    # One certificate at a time: cryptography warns on (and will later reject)
    # some certifi roots, which must not fail this test.
    for pem in _read(certifi.where()).split("-----END CERTIFICATE-----")[:-1]:
        pem = pem[pem.index("-----BEGIN") :] + "-----END CERTIFICATE-----\n"
        try:
            cert = x509.load_pem_x509_certificate(pem.encode())
        except ValueError:
            continue
        if cert.subject == subject:
            return cert
    return None


@pytest.mark.parametrize("name", NAMES)
def test_intermediates_are_issued_by_a_certifi_root(name: str) -> None:
    pem = _read(os.path.join(_DIR, name, "intermediates.pem")).encode()
    for intermediate in x509.load_pem_x509_certificates(pem):
        root = _certifi_root(intermediate.issuer)
        assert root is not None, f"{intermediate.subject} has no issuer in certifi"
        intermediate.verify_directly_issued_by(root)


@pytest.mark.parametrize("name", NAMES)
def test_bundle_is_certifi_plus_intermediates(name: str) -> None:
    intermediates = _read(os.path.join(_DIR, name, "intermediates.pem"))
    assert _read(ca_bundle(name)) == _read(certifi.where()) + "\n" + intermediates


def test_bundle_is_rebuilt_after_deletion() -> None:
    path = ca_bundle("ieso")
    os.remove(path)
    rebuilt = ca_bundle("ieso")
    assert os.path.exists(rebuilt)
    assert ca_bundle("ieso") == rebuilt
