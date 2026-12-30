"""Command output from a Daytona sandbox, read as it arrives and cut at the cap.

The toolbox answers an exec, once the command has ended, with one JSON body
(``{"exitCode": ..., "result": "..."}``), and a session command's logs with
another (``stdout``, ``stderr`` and both again as ``output``). The SDK's
``process.exec`` and ``get_session_command_logs`` read such a body whole,
however much the command wrote, and the toolbox runs inside the sandbox. Here
the body is read in chunks through the SDK's own API client: each string the
caller wants is decoded as it comes and its first bytes kept, every other
string dropped, and the rest of the object parsed at the end, so the exit
code that may follow the output is still read and the server holds no more
than the cap of it.

The SDK privates this needs live here alone, as of the v0 client in daytona 2.22.0:
``AsyncProcess._api_client``, ``intercept_errors`` and ``http_timeout``.
"""

from __future__ import annotations

import codecs
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import structlog
from daytona.v0._utils.errors import intercept_errors
from daytona.v0._utils.timeout import http_timeout
from daytona_toolbox_api_client_async import ExecuteRequest
from daytona_toolbox_api_client_async.exceptions import ApiException
from daytona_toolbox_api_client_async.rest import RESTResponse

from src.utils.refusals import refused

from harness.core.sandbox.providers._output_cap import CappedOutput, truncation_notice
from harness.core.sandbox.runtime import OUTPUT_CAP, ExecResult

logger = structlog.get_logger(__name__)

_CHUNK = 64 * 1024
# The object around the strings: a few short keys and numbers.
_FRAME_MAX = 64 * 1024
# What one body may carry in all. The toolbox fails a command whose output
# passes about 128 MiB, and JSON's escapes can make a string several times
# its text, so a body past this did not come from it; reading stops there.
_BODY_MAX = 512 * 1024 * 1024
# Kept of an error answer, for its message.
_ERROR_BODY_MAX = 64 * 1024

# A string's content up to its closing quote: plain bytes and two-byte
# escapes. It stops early only at a backslash the chunk cut from what follows.
_STRING_RUN = re.compile(rb'(?:[^"\\]+|\\.)*', re.S)
_SURROGATE = re.compile("[\ud800-\udfff]")

# The answers each call's generated method deserializes, for its errors.
_EXEC_ANSWERS = {"200": "ExecuteResponse", "400": "ErrorResponse", "408": "ErrorResponse"}
_LOGS_ANSWERS = {
    "200": "SessionCommandLogsResponse",
    "400": "ErrorResponse",
    "403": "ErrorResponse",
    "404": "ErrorResponse",
    "500": "ErrorResponse",
}


class _Text:
    """One JSON string's content, decoded as its bytes arrive: the first
    ``cap`` bytes of its text kept, the rest counted."""

    def __init__(self, cap: int) -> None:
        self.kept = CappedOutput(cap)
        self.total = 0
        self.closed = False
        self._pending = b""  # an escape a chunk cut in two
        self._carry = ""  # half of a surrogate pair
        self._utf8 = codecs.getincrementaldecoder("utf-8")("replace")

    def feed(self, data: bytes) -> bytes:
        """Read *data*; once the closing quote came, what follows it."""
        buf = self._pending + data
        end = _STRING_RUN.match(buf).end()  # type: ignore[union-attr]
        if end < len(buf) and buf[end] == 0x22:
            self.closed = True
            self._pending = b""
            self._decode(buf[:end], final=True)
            return buf[end + 1 :]
        cut = _escape_start(buf, end)
        self._pending = buf[cut:]
        self._decode(buf[:cut], final=False)
        return b""

    def _decode(self, raw: bytes, *, final: bool) -> None:
        text = self._utf8.decode(raw, final)
        value = self._carry + (json.loads(f'"{text}"', strict=False) if text else "")
        self._carry = ""
        if not final and value and "\ud800" <= value[-1] <= "\udbff":
            self._carry, value = value[-1], value[:-1]
        if _SURROGATE.search(value):
            # Pairs escaped apart join; a lone half becomes U+FFFD.
            value = value.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")
        data = value.encode()
        self.total += len(data)
        self.kept.add(data)

    def text(self) -> str:
        """What was kept, with the notice when the cap cut it."""
        text = self.kept.bytes().decode(errors="replace")
        if self.kept.over:
            text += truncation_notice(self.total, cap=self.kept.cap)
        return text


def _refuse_reply(why: str) -> None:
    refused(
        logger,
        "sandbox.daytona_reply",
        "A Daytona toolbox answer was refused and reading stopped: %s",
        why,
        key=why,
    )


def _escape_start(buf: bytes, end: int) -> int:
    """Where to cut ``buf[:end]`` so that no escape is split: before the last
    escape when it starts in the final 12 bytes (a surrogate pair's length)."""
    k = buf.rfind(b"\\", max(0, end - 11), end)
    if k < 0:
        return end
    run_start = k
    while run_start > 0 and buf[run_start - 1] == 0x5C:
        run_start -= 1
    # In an even run the last backslash closes an escaped backslash.
    return end if (k - run_start) % 2 else k


class _Reply:
    """A JSON object read as it arrives. The string values of the keys in
    ``keep`` are kept, each up to its cap; every other string value is read
    and dropped, and what is left of the object (keys, numbers, nesting) is
    parsed at the end with those strings emptied. Built for the toolbox's
    flat answers."""

    def __init__(self, keep: Mapping[str, int]) -> None:
        self.kept: dict[str, _Text] = {}
        self._keep = keep
        self._frame = bytearray()
        self._last = b""  # the frame's last byte that is not whitespace
        self._depth = 0
        self._read = 0
        self._string: _Text | None = None
        self._is_value = False
        self._key: str | None = None
        self._value_key: str | None = None

    def feed(self, data: bytes) -> None:
        self._read += len(data)
        if self._read > _BODY_MAX:
            _refuse_reply(f"it passed {_BODY_MAX} bytes")
            raise ValueError(f"the toolbox's answer passed {_BODY_MAX} bytes")
        while data:
            if self._string is not None:
                data = self._string.feed(data)
                if not self._string.closed:
                    return
                self._end_string()
                continue
            quote = data.find(b'"')
            plain = data if quote < 0 else data[:quote]
            self._depth += plain.count(b"{") + plain.count(b"[")
            self._depth -= plain.count(b"}") + plain.count(b"]")
            self._frame += plain
            self._last = plain.rstrip()[-1:] or self._last
            self._check_frame()
            if quote < 0:
                return
            data = data[quote + 1 :]
            self._is_value = self._last == b":"
            self._value_key = self._key if self._is_value and self._depth == 1 else None
            if self._is_value:
                self._string = _Text(self._keep.get(self._value_key or "", 0))
            else:
                self._string = _Text(_FRAME_MAX)

    def _end_string(self) -> None:
        string, self._string = self._string, None
        assert string is not None
        self._last = b'"'
        if self._is_value:
            self._frame += b'""'
            if self._value_key in self._keep:
                self.kept[self._value_key] = string
        else:
            if string.kept.over:
                _refuse_reply("it has a key past its limit")
                raise ValueError("the toolbox's answer has a key past its limit")
            self._key = string.text()
            self._frame += json.dumps(self._key).encode()
        self._check_frame()

    def _check_frame(self) -> None:
        if len(self._frame) > _FRAME_MAX:
            _refuse_reply(f"its object outside the strings passed {_FRAME_MAX} bytes")
            raise ValueError("the toolbox's answer is not the object it sends")

    def finish(self) -> dict[str, Any]:
        if self._string is not None or self._depth != 0:
            raise ValueError("the toolbox's answer ended early")
        body = json.loads(bytes(self._frame))
        if not isinstance(body, dict):
            raise ValueError("the toolbox's answer is not an object")
        return body

    def text(self, key: str) -> str:
        string = self.kept.get(key)
        return "" if string is None else string.text()

    def cut(self, key: str) -> bool:
        """Whether the cap cut the value of ``key``."""
        string = self.kept.get(key)
        return string is not None and string.kept.over


async def _read(
    api: Any, response: Any, answers: Mapping[str, str], keep: Mapping[str, int]
) -> tuple[dict[str, Any], _Reply]:
    """Read *response*, an unread aiohttp response, raising for an error
    status as the generated method would."""
    try:
        if not 200 <= response.status <= 299:
            body = bytearray()
            while len(body) < _ERROR_BODY_MAX:
                chunk = await response.content.read(_ERROR_BODY_MAX - len(body))
                if not chunk:
                    break
                body += chunk
            answer = RESTResponse(response)
            answer.data = bytes(body)
            # Raises the status's ApiException, as the generated method does.
            api.api_client.response_deserialize(answer, dict(answers))
            raise ApiException(status=response.status, reason=response.reason)
        reply = _Reply(keep)
        async for chunk in response.content.iter_chunked(_CHUNK):
            reply.feed(chunk)
        return reply.finish(), reply
    finally:
        # Drops a connection left mid-body; one read to its end was released.
        response.close()


@intercept_errors(message_prefix="Failed to execute command: ")
async def exec_capped(
    process: Any,
    command: str,
    *,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    timeout: int | None = None,
    cap: int = OUTPUT_CAP,
) -> ExecResult:
    """``process.exec``, its output cut at ``cap`` bytes with the notice. The
    command has ended by the time its output arrives, so the rest is read and
    dropped, and the exit code is the command's."""
    api = process._api_client
    response = await api.execute_command_without_preload_content(
        request=ExecuteRequest(command=command, cwd=cwd, timeout=timeout, envs=env),
        _request_timeout=http_timeout(timeout + 5 if timeout else None),
    )
    body, reply = await _read(api, response, _EXEC_ANSWERS, {"result": cap})
    exit_code = body.get("exitCode")
    if exit_code is None:
        exit_code = body.get("code")
    if not isinstance(exit_code, int) or isinstance(exit_code, bool):
        exit_code = None
    return ExecResult(
        stdout=reply.text("result"),
        stderr="",
        exit_code=exit_code,
        stdout_truncated=reply.cut("result"),
    )


@dataclass(frozen=True)
class CommandLogs:
    stdout: str
    stderr: str


@intercept_errors(message_prefix="Failed to get session command logs: ")
async def session_command_logs_capped(
    process: Any,
    session_id: str,
    command_id: str,
    *,
    request_timeout: float,
    cap: int = OUTPUT_CAP,
) -> CommandLogs:
    """``process.get_session_command_logs``, its stdout and stderr cut at half
    of ``cap`` each; the combined ``output`` is dropped."""
    api = process._api_client
    response = await api.get_session_command_logs_without_preload_content(
        session_id=session_id,
        command_id=command_id,
        _request_timeout=http_timeout(request_timeout),
    )
    _, reply = await _read(
        api, response, _LOGS_ANSWERS, {"stdout": cap // 2, "stderr": cap // 2}
    )
    if reply.cut("stdout") or reply.cut("stderr"):
        refused(
            logger,
            "sandbox.output_cap",
            "Daytona session %s: command %s's logs passed the %d-byte cap; only "
            "their head was kept",
            session_id,
            command_id,
            cap,
            key=session_id,
        )
    return CommandLogs(stdout=reply.text("stdout"), stderr=reply.text("stderr"))
