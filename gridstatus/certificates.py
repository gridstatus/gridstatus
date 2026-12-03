import functools
import os
import tempfile

import certifi

PUBLIC_CERTIFICATES_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "public_certificates",
)


@functools.cache
def ca_bundle_with_pinned_chain(pinned_chain_file: str) -> str:
    """Return a CA bundle of certifi's public roots plus a source's pinned chain.

    Some sources have omitted their intermediate certificate, which requests
    cannot fetch on its own, so we ship it. Verifying against the pinned file
    alone breaks the day a source renews with a different intermediate or root
    (MISO API on 2026-10-22). Adding certifi keeps the shipped intermediates as
    a fallback while any chain to a public root still verifies.
    """
    with open(certifi.where(), "rb") as public_roots:
        bundle = public_roots.read()
    with open(pinned_chain_file, "rb") as pinned_chain:
        bundle += b"\n" + pinned_chain.read()

    name = os.path.basename(os.path.dirname(pinned_chain_file))
    with tempfile.NamedTemporaryFile(
        prefix=f"gridstatus-{name}-",
        suffix=".pem",
        delete=False,
    ) as combined:
        combined.write(bundle)
    return combined.name
