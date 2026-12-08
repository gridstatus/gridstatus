import os
import tempfile

import certifi

_DIR = os.path.dirname(os.path.abspath(__file__))
_bundle_paths: dict[str, str] = {}


def ca_bundle(name: str) -> str:
    """Path to certifi's CA bundle plus the intermediates in ``<name>/intermediates.pem``.

    Python does not fetch an intermediate certificate that a server leaves out of
    its chain, so we ship the ones a host has been seen to leave out. Roots still
    come from certifi, so a host that moves to another root certifi trusts keeps
    working; a bundle that replaces certifi with one pinned root does not.
    """
    path = _bundle_paths.get(name)
    # Rebuilt if missing, e.g. a temp-directory cleaner deleted it in a long run.
    if path is None or not os.path.exists(path):
        with open(certifi.where()) as f:
            roots = f.read()
        with open(os.path.join(_DIR, name, "intermediates.pem")) as f:
            intermediates = f.read()
        # mkstemp, not a fixed name: a predictable path in a shared temp
        # directory would let another user plant their own CA.
        fd, path = tempfile.mkstemp(prefix=f"gridstatus-{name}-", suffix=".pem")
        with os.fdopen(fd, "w") as f:
            f.write(roots + "\n" + intermediates)
        _bundle_paths[name] = path
    return path
