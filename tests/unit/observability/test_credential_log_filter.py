"""A logged provider error keeps no key, in its message or in its traceback."""

from __future__ import annotations

import logging

from src.observability.private_query import CredentialLogFilter

_KEY = "sk-user-0123456789abcdef"


def _formatted(record: logging.LogRecord) -> str:
    CredentialLogFilter().filter(record)
    return logging.Formatter("%(message)s").format(record)


def _failed_call() -> logging.LogRecord:
    try:
        try:
            raise ValueError(f"Error code: 401 - Incorrect API key provided: {_KEY}")
        except ValueError as e:
            raise RuntimeError("https://user:pa55word@llm.example/v1?code=abc123 failed") from e
    except RuntimeError as e:
        return logging.LogRecord(
            "src.server.services.runs.sse_producer", logging.ERROR, __file__, 1,
            "Error in stream generator: %s", (e,), (type(e), e, e.__traceback__),
        )


def test_the_traceback_loses_the_key_and_the_url_credentials():
    logged = _formatted(_failed_call())
    assert "Traceback (most recent call last)" in logged
    assert "Incorrect API key provided" in logged
    assert "llm.example/v1?code=***" in logged
    for secret in (_KEY, "pa55word", "abc123"):
        assert secret not in logged


def test_a_message_quoting_a_key_loses_it():
    record = logging.LogRecord("x", logging.ERROR, __file__, 1, "provider said: %s", (f"bad key {_KEY}",), None)
    logged = _formatted(record)
    assert logged == "provider said: bad key [REDACTED]"


def test_a_stack_logged_with_the_line_loses_the_key():
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "here", None, None, sinfo=f"Stack: call({_KEY})")
    assert _KEY not in _formatted(record)


def test_a_line_with_no_credential_is_left_as_it_was():
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "%s took %d ms", ("turn", 12), None)
    CredentialLogFilter().filter(record)
    assert (record.msg, record.args) == ("%s took %d ms", ("turn", 12))
    assert record.exc_text is None
