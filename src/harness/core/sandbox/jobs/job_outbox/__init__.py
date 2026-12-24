"""Publishing records from a job's code to the server.

Code on the computer has no way to the server of its own, so it appends each
record to its job's outbox, one JSON object a line, which the server reads
when the job ends and hands to the part that takes the record's kind. The
records come back with the call's result, or with the command's report for
one that ran past its call. Shipped to every computer as ``job_outbox`` and
importable from every ExecuteCode and Bash job; standard library only, since
it runs on whatever Python the computer has.

Shell code appends a line itself: ``{"kind": "<kind>", ...}`` to
``$LANGALPHA_OUTBOX_FILE``, the kind first.
"""

from __future__ import annotations

import json
import os
from typing import Any, Mapping, Optional

#: The job's outbox file, in the environment of every ExecuteCode and Bash job.
OUTBOX_FILE_ENV = "LANGALPHA_OUTBOX_FILE"
#: The key a record names its kind under, written first so the server reads
#: the kind without parsing the whole line.
KIND_KEY = "kind"


def outbox_line(kind: str, record: Mapping[str, Any]) -> str:
    """``record`` as the outbox line of kind ``kind``, without its newline."""
    if not isinstance(kind, str) or not kind:
        raise ValueError(f"publish(kind=...): a kind is a non-empty string, not {kind!r}")
    if not isinstance(record, Mapping):
        raise TypeError(f"publish(record=...): a record is a dict, not {type(record).__name__}")
    if record.get(KIND_KEY, kind) != kind:
        raise ValueError(
            f"publish(record=...): the record's own {KIND_KEY!r} is "
            f"{record[KIND_KEY]!r}, not {kind!r}"
        )
    body = {KIND_KEY: kind, **{k: v for k, v in record.items() if k != KIND_KEY}}
    # Strict JSON: NaN and infinities are refused here rather than by the
    # part that reads the record.
    return json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def publish(kind: str, record: Optional[Mapping[str, Any]] = None) -> None:
    """Append ``record`` to this job's outbox as a record of kind ``kind``.

    Raises outside an ExecuteCode or Bash job, which has no outbox, and for a
    record that is not JSON. A kind no part on the server takes comes back in
    the result as not published.
    """
    line = outbox_line(kind, record if record is not None else {})
    path = os.environ.get(OUTBOX_FILE_ENV)
    if not path:
        raise RuntimeError(
            "publish(): records publish only from ExecuteCode and Bash runs on the "
            f"computer (this run has no {OUTBOX_FILE_ENV})"
        )
    data = (line + "\n").encode("utf-8")
    # One append of the whole line, so records two processes publish at once
    # do not interleave.
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view) :]
    finally:
        os.close(fd)
