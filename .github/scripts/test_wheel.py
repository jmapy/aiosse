# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""
Test the aiosse wheel in wheelhouse/ that pip picks for this Python and platform.

The wheel is installed as a user would get it, on its own and with the
checkout's source nowhere on the path, and the whole suite runs against it.
.github/workflows/test.yml runs this from the checkout: in a container for
Linux, directly for macOS and Windows.
"""

import os
import subprocess
import sys

PIP = (sys.executable, "-m", "pip")

# Imported in a fresh interpreter, from the checkout like the tests: the copy
# found must be the installed wheel's, not the source's under src/.
WHICH_AIOSSE = """
import aiosse.machine
print("Testing", aiosse.machine.__file__)
assert "site-packages" in aiosse.machine.__file__, "not the installed wheel"
"""


def run(*args: str) -> None:
    print("+", " ".join(args), flush=True)
    _ = subprocess.run(args, check=True)


def main() -> None:
    os.environ |= {
        "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        # Containers run as root, which pip would warn about
        "PIP_ROOT_USER_ACTION": "ignore",
        # Nothing written into the mounted checkout
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    # --group needs pip 25.1
    run(*PIP, "install", "--quiet", "--upgrade", "pip")
    # The wheel alone, from wheelhouse/ only: pip picks the one built for this
    # interpreter and platform, and fails if there isn't one.
    run(
        *PIP,
        "install",
        "--no-index",
        "--find-links",
        "wheelhouse",
        "--no-deps",
        "aiosse",
    )
    # Then its dependencies, and what the tests need: the test group in
    # pyproject.toml.
    run(*PIP, "install", "aiosse", "--group", "test")
    run(sys.executable, "-c", WHICH_AIOSSE)
    run(sys.executable, "-m", "pytest", "-p", "no:cacheprovider")


if __name__ == "__main__":
    main()
