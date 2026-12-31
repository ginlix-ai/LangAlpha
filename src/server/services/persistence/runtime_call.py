"""Run one subcommand of the sandbox-side file transfer runtime.

The runtime (``wsfiles_transfer_runtime.py``, shipped to
``_internal/src/wsfiles_transfer.py``) takes a JSON spec and answers with a
JSON document. This module is the call: it ships the runtime where it is
missing or stale, hands it the spec, and reads the answer back, inline on
stdout or, for one too large for an exec's output, from a file it names.

The exchange travels through ``_internal/`` with the raw runtime calls
rather than the agent-facing upload helpers: ``_internal`` is on the agent's
denylist by design, and this exchange is the server's, not the agent's.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import re
import shlex
import time
import uuid
import zlib
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from harness.core.paths import SandboxLayout
from harness.core.sandbox._shared import (
    _TRANSFER_RUNTIME_SOURCE,
    TRANSFER_RUNTIME_SANDBOX_NAME,
)
from harness.core.sandbox import RetryPolicy
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox.runtime import SandboxTransientError
from harness.core.sandbox.wsfiles_transfer_runtime import (
    RESULT_FILE_MARKER,
    RESULT_FILE_SUFFIX,
    RESULT_MARKER,
)

logger = logging.getLogger(__name__)


class TransferRuntimeError(Exception):
    """The runtime itself could not run or answer; not a per-item failure."""


class TransferResultTooLarge(TransferRuntimeError):
    """The op ran, but its result could not be carried back: cut by the
    exec's output cap, or a result file past what the server will read."""


@lru_cache(maxsize=1)
def runtime_digest() -> str:
    """The transfer runtime's source digest, which keys a cached scan answer."""
    return hashlib.sha256(_TRANSFER_RUNTIME_SOURCE.read_bytes()).hexdigest()


def _script_path(sandbox: Any) -> str:
    layout = SandboxLayout(sandbox.working_dir)
    return f"{layout.internal_src}/{TRANSFER_RUNTIME_SANDBOX_NAME}"


async def _upload_runtime(sandbox: Any) -> None:
    """Ship the runtime to a sandbox that lacks it or runs a stale copy.

    The asset sync delivers it on every fresh sandbox and on the first sync
    after a deploy; a warm sandbox between those two moments still needs it.
    """
    script = _script_path(sandbox)
    source = _TRANSFER_RUNTIME_SOURCE.read_bytes()
    await sandbox._upload_call(source, script, retry_policy=RetryPolicy.SAFE)
    logger.info(f"Uploaded the file transfer runtime to {script}")


# A single argv string tops out at 128 KiB on Linux; below this the spec rides
# on the command line and the op is one round trip to the sandbox.
INLINE_SPEC_LIMIT = 96 * 1024


@dataclass(frozen=True, slots=True)
class _ResultFile:
    """What the runtime announced of the result file it wrote."""

    sha256: str
    size: int


def _parse_result(stdout: str, *, cut: bool = False) -> dict[str, Any] | _ResultFile | None:
    """The runtime's result line, or None when no result was printed.

    ``cut`` says the exec kept only the head of stdout, so a result line that
    does not parse, or none at all, is one the cap cut off.

    Raises:
        TransferResultTooLarge: the line was cut by the output cap.
        TransferRuntimeError: the line is unreadable for any other reason.
    """
    for line in reversed((stdout or "").splitlines()):
        if line.startswith(RESULT_FILE_MARKER):
            fields = line[len(RESULT_FILE_MARKER):].split(" ")
            # ASCII digits only, and few: ``isdigit`` takes superscripts, and
            # ``int`` refuses past 4300 digits, neither as this error.
            if (
                len(fields) != 2
                or not (fields[1].isascii() and fields[1].isdigit())
                or len(fields[1]) > 20
            ):
                raise TransferRuntimeError(f"unreadable result file line: {line[:300]}")
            return _ResultFile(fields[0], int(fields[1]))
        if line.startswith(RESULT_MARKER):
            try:
                return json.loads(line[len(RESULT_MARKER):])
            except ValueError as e:
                if cut:
                    raise TransferResultTooLarge(
                        f"the result exceeded the exec output cap "
                        f"({len(line)} characters reached the server)"
                    ) from e
                raise TransferRuntimeError(f"unreadable result: {e}") from e
    if cut:
        raise TransferResultTooLarge("the exec output cap cut the output before the result")
    return None


# The most a result file may expand to. The digest proves only that the file
# is the one the runtime announced, and the runtime sits where the machine's
# own user can rewrite it, so a few KiB of gzip could otherwise inflate to
# all of the server's memory. A scan of a few hundred thousand entries is
# well under this.
RESULT_DECODED_MAX = 256 * 1024 * 1024
# The most a result file may weigh as sent. A result's JSON compresses
# several times over, so a file past this would inflate past the cap above
# anyway; refused before the download, the server never holds both at once.
RESULT_FILE_MAX = 64 * 1024 * 1024
# The most values a result file's JSON may hold, counted by its separators
# before it is parsed. Parsed, a value costs tens of bytes however few its
# text took (``["ab","ab",...]`` grows twelvefold), so the size alone does not
# bound the server's memory and the count does: a scan entry is eight values,
# so this is over a million files.
RESULT_VALUES_MAX = 10_000_000
# Result files a process holds at once, from before the download until the
# decode ends, so passes queued behind a decode do not each hold a file.
_HOLDING = asyncio.Semaphore(2)
# One result file decoded at a time in a process, so a few large passes at
# once, or a machine that sends a large one on purpose, hold one's memory.
_DECODING = asyncio.Semaphore(1)
# Decodes under way, kept until their thread ends whether or not their caller
# still waits.
_DECODES: set[asyncio.Task[Any]] = set()
# The ops that change nothing on the machine, so one whose output was cut can
# run again to get its answer. A cut ``pull``, ``sweep`` or ``unlink`` already
# did its work: run again it finds that work done and answers differently.
# A ``pack`` rerun writes over the chunks its first attempt left.
_REPLAYABLE = frozenset({"scan", "hash", "push", "pack"})
# A JSON string, whose commas and colons are text, not values, read once its
# escapes are gone: with no backslash to skip past, a quote with no closing
# one scans to the end once, and the count stays linear in the document.
_JSON_STRING = re.compile(rb'"[^"]*"')
# How much of a document the second count blanks at once, which bounds the
# pieces a substitution holds however many strings the document has.
_COUNT_WINDOW = 1 << 20


def _gunzip_bounded(data: bytes, limit: int) -> bytes:
    """``data`` gunzipped, refusing anything that inflates past ``limit``."""
    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        out = inflater.decompress(data, limit)
    except zlib.error as e:
        raise TransferRuntimeError(f"unreadable gzip result: {e}") from e
    if inflater.eof:
        if inflater.unused_data:
            raise TransferRuntimeError("the gzip result has bytes after its end")
        return out
    # Stopped short of the stream's end: either at the limit, with input or
    # inflated output still pending, or because the input ran out.
    if inflater.unconsumed_tail or len(out) >= limit:
        raise TransferResultTooLarge(f"the result file inflates past {limit} bytes")
    raise TransferRuntimeError("the gzip result ends early")


def _decode_result_file(data: bytes, expected: _ResultFile) -> Any:
    """The result document in ``data``, once its bytes are the ones the
    runtime announced on stdout. The announcement came from the process the
    server ran; the file sits where the machine's own user can write."""
    if len(data) != expected.size or hashlib.sha256(data).hexdigest() != expected.sha256:
        raise TransferRuntimeError(
            f"the result file does not match its announcement "
            f"({len(data)} bytes, expected {expected.size})"
        )
    data = _gunzip_bounded(data, RESULT_DECODED_MAX)
    # The runtime writes UTF-8, and the count reads its bytes as such; the
    # parser would also take UTF-16 or UTF-32, where a quote byte can sit
    # inside another character and hide every value from the count.
    if json.detect_encoding(data) != "utf-8":
        raise TransferRuntimeError("the result file is not UTF-8 JSON")
    if _value_count(data) > RESULT_VALUES_MAX:
        raise TransferResultTooLarge(
            f"the result file holds more than {RESULT_VALUES_MAX} values"
        )
    try:
        return json.loads(data)
    except (ValueError, RecursionError) as e:
        # Nesting deeper than the parser recurses is no answer the runtime writes.
        raise TransferRuntimeError(f"unreadable result file: {e}") from e


def _value_count(data: bytes) -> int:
    """At least how many values the JSON in ``data`` holds, from its
    structure: a comma or colon adds one, and so does an array or object
    opened, which nesting adds with no separator (``[[[0]]]``).

    Every such byte counts first, which is quick and never too few; only a
    document past the cap that way is counted again without its strings,
    whose punctuation (in a file's name) is no value.
    """
    values = _structure(data) + 1
    if values <= RESULT_VALUES_MAX:
        return values
    return _structure_outside_strings(data) + 1


def _structure(data: bytes) -> int:
    return data.count(b",") + data.count(b":") + data.count(b"[") + data.count(b"{")


def _structure_outside_strings(data: bytes) -> int:
    """The commas, colons and opening brackets of ``data`` outside its JSON
    strings, in time
    linear in it and memory bounded by ``_COUNT_WINDOW``: the machine's user
    writes the document, and a substitution over all of it at once holds a
    piece for every string.

    Escape pairs go first (``bytes.replace``, one buffer), so every quote
    left opens or closes a string. Each window ends outside a string, cut
    back to its last opening quote; a string longer than a window is skipped
    whole, and an unclosed one ends the count.
    """
    text = data.replace(b"\\\\", b"").replace(b'\\"', b"")
    count, pos, end = 0, 0, len(text)
    while pos < end:
        stop = min(pos + _COUNT_WINDOW, end)
        window = text[pos:stop]
        if window.count(b'"') % 2:
            cut = window.rfind(b'"')
            if cut == 0:
                close = text.find(b'"', pos + 1)
                if close < 0:
                    break
                pos = close + 1
                continue
            stop = pos + cut
            window = window[:cut]
        count += _structure(_JSON_STRING.sub(b'""', window))
        pos = stop
    return count


async def _fetch_result_file(sandbox: Any, path: str, expected: _ResultFile) -> Any:
    """Read, check and remove the result file the runtime wrote at ``path``."""
    decode: _Decode | None = None
    try:
        if expected.size > min(RESULT_FILE_MAX, RESULT_DECODED_MAX):
            raise TransferResultTooLarge(f"the result file is {expected.size} bytes")
        decode = await _start_decode(sandbox, path, expected)
        await _remove_result_file(sandbox, path)
        return await asyncio.shield(decode.task)
    except BaseException:
        if decode is None:
            await _remove_result_file(sandbox, path)
        elif not decode.started:
            # A decode that has not reached its thread has no one to answer.
            # One that has cannot be stopped, and keeps its permits until done.
            decode.task.cancel()
        raise


async def _remove_result_file(sandbox: Any, path: str) -> None:
    try:
        await sandbox._exec_call(
            f"rm -f {shlex.quote(path)}", 30, retry_policy=RetryPolicy.SAFE, retries=1
        )
    except Exception as e:
        # A result left behind is swept by the next large one after a few hours.
        logger.debug(f"Could not remove result file {path}: {e}")


class _Decode:
    """A result file's decode, run beside its caller: the JSON parse holds
    the GIL and stalls the loop for as long as it takes, and once its thread
    starts nothing can stop it, so it keeps its permits until it ends."""

    def __init__(self, data: bytes, expected: _ResultFile) -> None:
        self.started = False
        self.task: asyncio.Task[Any] = asyncio.ensure_future(self._run(data, expected))

    async def _run(self, data: bytes, expected: _ResultFile) -> Any:
        async with _DECODING:
            self.started = True
            return await asyncio.to_thread(_decode_result_file, data, expected)


async def _start_decode(sandbox: Any, path: str, expected: _ResultFile) -> _Decode:
    """Download the result file under a holding permit and hand it to its
    decode, which lets the permit go when it ends.

    Streamed under the size the runtime announced: the file sits where code
    on the machine can rewrite it, and only some providers cap a download.
    """
    await _HOLDING.acquire()
    try:
        try:
            data = await sandbox.adownload_file_bytes_capped(path, lambda _: expected.size)
        except FileOverCap:
            raise TransferRuntimeError(
                f"the result file grew past the {expected.size} bytes announced"
            ) from None
        if data is None:
            raise TransferRuntimeError("the result file announced is not there")
        decode = _Decode(data, expected)
    except BaseException:
        _HOLDING.release()
        raise
    _DECODES.add(decode.task)
    decode.task.add_done_callback(_decode_done)
    return decode


def _decode_done(task: asyncio.Task[Any]) -> None:
    _HOLDING.release()
    _DECODES.discard(task)
    if not task.cancelled():
        task.exception()  # read, so a failure no caller waited for is not logged as unread


def _slowest(out: dict[str, Any]) -> str:
    """Suffix with the per-item latency spread, for the transfer timing line."""
    results = out.get("results")
    if not isinstance(results, dict) or not results:
        return ""
    timed = sorted(
        ((r or {}).get("ms") or 0, key) for key, r in results.items() if (r or {}).get("ms")
    )
    if not timed:
        return ""
    q = lambda f: timed[min(len(timed) - 1, int(f * len(timed)))][0]  # noqa: E731
    ms, key = timed[-1]
    return f", per item p50={q(0.5)} p90={q(0.9)} p99={q(0.99)} max={ms} ms ({key})"


async def run_transfer_op(
    sandbox: Any,
    op: str,
    spec: dict[str, Any],
    *,
    timeout_s: int,
    reports: tuple[str, ...] = (),
    drop_first: str | None = None,
    **call: Any,
) -> dict[str, Any]:
    """Run one runtime subcommand and return its output document.

    One exec when the spec fits an argument, two when it has to be uploaded.
    A sandbox without the runtime, or with one that predates this exchange,
    exits 2 without a result line; the runtime is uploaded and the op rerun.
    ``reports`` names keys only a runtime that honours the whole spec
    returns: one that predates them ignores the keys it does not know and
    answers anyway, so a result without them is treated the same way.
    ``drop_first`` starts the paths to remove in the same round trip, ahead
    of the op; ``call`` goes to the exec that runs it (``retries``).

    A result past the runtime's inline limit comes back in the file the spec
    names, announced on stdout and read here in one more call: an SSH or local exec keeps only
    the first 32 MiB of stdout. A result cut by that cap reads as a runtime
    from before the file, so the runtime is uploaded afresh; an op that
    changes nothing on the machine is rerun once, raising
    ``TransferResultTooLarge`` if it is cut again, and any other raises it.
    """
    script = _script_path(sandbox)
    runtime = sandbox.runtime
    if runtime is None:
        # A lazy start names its sandbox before the runtime that reaches it is
        # attached. Typed, so a caller that did not wait for readiness meets a
        # sandbox condition rather than an AttributeError the funnel calls a bug.
        raise SandboxTransientError("Sandbox runtime is not attached yet")
    # One path for every attempt: the runtime removes the spec file once it
    # has read it, and a rerun after a runtime upload reuses the name so a
    # copy a stale runtime never read is taken by the one that replaces it.
    layout = SandboxLayout(sandbox.working_dir)
    call_id = uuid.uuid4().hex
    in_path = f"{layout.wsfiles}/{op}-{call_id}.json"
    # A result too large for stdout comes back through this file. A runtime
    # that predates the key ignores it and answers inline.
    result_path = f"{layout.wsfiles}/{op}-{call_id}{RESULT_FILE_SUFFIX}"
    spec = {**spec, "result_file": result_path}
    payload = json.dumps(spec, separators=(",", ":")).encode("utf-8")
    encoded = base64.b64encode(payload).decode("ascii")
    started = time.monotonic()

    def _named(e: TransferRuntimeError) -> TransferRuntimeError:
        return type(e)(f"wsfiles_transfer {op}: {e}")

    drop = f"rm -rf {shlex.quote(drop_first)}*" if drop_first else ""

    async def _answer() -> tuple[Any, Any]:
        if len(encoded) <= INLINE_SPEC_LIMIT:
            cmd = f"python3 {shlex.quote(script)} {op} --spec-b64 {encoded}"
        else:
            try:
                await sandbox._upload_call(payload, in_path, retry_policy=RetryPolicy.SAFE)
            except Exception:
                if not drop:
                    raise
                # What is to be removed may be all that fills the disk.
                await sandbox._exec_call(drop, 30, retry_policy=RetryPolicy.SAFE, retries=1)
                await sandbox._upload_call(payload, in_path, retry_policy=RetryPolicy.SAFE)
            cmd = f"python3 {shlex.quote(script)} {op} {shlex.quote(in_path)}"
        if drop:
            cmd = f"{drop}; {cmd}"
        res = await sandbox._exec_call(cmd, timeout_s, retry_policy=RetryPolicy.SAFE, **call)
        try:
            return res, _parse_result(res.stdout, cut=res.stdout_truncated)
        except TransferRuntimeError as e:
            raise _named(e) from e

    def stale(res: Any, out: Any) -> bool:
        if out is None:
            return res.exit_code == 2
        return isinstance(out, dict) and not out.get("error") and any(k not in out for k in reports)

    try:
        res, out = await _answer()
        rerun = stale(res, out)
    except TransferResultTooLarge:
        # What a runtime from before ``result_file`` prints for a large
        # result; the current one would have used the file. A second cut
        # propagates. An op that changed the machine is not run again: the
        # fresh runtime answers its next call.
        if op not in _REPLAYABLE:
            await _upload_runtime(sandbox)
            raise
        rerun = True
    if rerun:
        await _upload_runtime(sandbox)
        res, out = await _answer()
    if isinstance(out, _ResultFile):
        size = out.size
        try:
            out = await _fetch_result_file(sandbox, result_path, out)
        except TransferRuntimeError as e:
            raise _named(e) from e
        logger.info(f"wsfiles_transfer {op}: the result came back as a file of {size} bytes")
    if out is None:
        tail = (res.stdout or "")[-2000:]
        raise TransferRuntimeError(
            f"wsfiles_transfer {op} exited {res.exit_code} without a result: {tail}"
        )
    if not isinstance(out, dict):
        raise TransferRuntimeError(f"wsfiles_transfer {op} wrote a non-object")
    if out.get("error"):
        # The runtime caught its own crash and reported it instead of
        # a result set; nothing below is trustworthy.
        raise TransferRuntimeError(f"wsfiles_transfer {op} failed: {out['error']}")
    if missing := [k for k in reports if k not in out]:
        raise TransferRuntimeError(f"wsfiles_transfer {op} reported no {missing[0]}")
    hs = out.get("handshakes") or {}
    hs_note = (
        f", tls full={hs.get('full', 0)} resumed={hs.get('resumed', 0)}"
        if isinstance(hs, dict) and hs
        else ""
    )
    logger.info(
        f"wsfiles_transfer {op}: {len(spec.get('items') or [])} item(s) in "
        f"{time.monotonic() - started:.1f}s{_slowest(out)}{hs_note}"
    )
    return out
