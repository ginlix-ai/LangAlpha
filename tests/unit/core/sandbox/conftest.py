"""What the sandbox tests keep off the machine they run on."""

import os
import sys

import pytest


@pytest.fixture(scope="session", autouse=True)
def _no_time_machine(tmp_path_factory):
    """A ``tmutil`` that does nothing, on a Mac.

    The SSH install scripts exclude a runtime from Time Machine, and the tests
    run those scripts for real: each call took about 11 s there, and told the
    developer's own Time Machine about a test's temporary folder. A test about
    the exclusion puts its own ``tmutil`` ahead of this one.
    """
    if sys.platform != "darwin":
        yield
        return
    tools = tmp_path_factory.mktemp("no-time-machine")
    tmutil = tools / "tmutil"
    tmutil.write_text("#!/bin/sh\nexit 0\n")
    tmutil.chmod(0o755)
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tools}:{os.environ['PATH']}")
        yield
