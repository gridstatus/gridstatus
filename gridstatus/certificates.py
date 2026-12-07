import atexit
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
    # Pinning alone broke MISO API when it renewed under a new CA (2026-10-22).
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
    atexit.register(os.remove, combined.name)
    return combined.name
