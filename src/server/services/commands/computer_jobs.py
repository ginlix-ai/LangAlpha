"""The job layer as the server reaches it.

``jobs`` is the harness's runner, which launches, reads and ends a
computer's detached jobs, and ``progress`` its reader of their live progress
files. This module is the one place the server imports them: the watcher,
the stop, the settle, the reconcile and the progress follower all read them
through here, so the job layer the server depends on is named once.
"""

from harness.core.sandbox.jobs import progress, runner as jobs

__all__ = ["jobs", "progress"]
