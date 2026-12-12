"""Every guard's refusal is one greppable warning, and a repeated one cannot
fill the log."""

from __future__ import annotations

import logging

import pytest

from src.utils import refusals
from src.utils.refusals import refused

logger = logging.getLogger("tests.refusals")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(refusals, "_seen", {})


def test_a_refusal_is_a_warning_under_the_guard_prefix(caplog):
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        refused(logger, "egress.destination", "host %s is not public", "10.0.0.1")

    (record,) = caplog.records
    assert record.levelno == logging.WARNING
    assert record.getMessage() == "[guard:egress.destination] host 10.0.0.1 is not public"


def test_an_unkeyed_refusal_is_written_every_time(caplog):
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        for _ in range(3):
            refused(logger, "boot.setting", "X is unset")

    assert len(caplog.records) == 3


def test_a_keyed_refusal_is_written_once_a_minute_and_counts_the_rest(caplog, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(refusals.time, "monotonic", lambda: clock[0])
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        for _ in range(5):
            refused(
                logger,
                "cors.origin",
                "origin %s",
                "https://a.example",
                key="https://a.example",
            )
        refused(
            logger,
            "cors.origin",
            "origin %s",
            "https://b.example",
            key="https://b.example",
        )
        clock[0] += 61
        refused(
            logger,
            "cors.origin",
            "origin %s",
            "https://a.example",
            key="https://a.example",
        )

    messages = [r.getMessage() for r in caplog.records]
    assert messages == [
        "[guard:cors.origin] origin https://a.example",
        "[guard:cors.origin] origin https://b.example",
        "[guard:cors.origin] origin https://a.example (4 more like this since the last line)",
    ]


def test_the_keys_kept_are_bounded(monkeypatch):
    monkeypatch.setattr(refusals, "_MAX_KEYS", 3)
    for n in range(10):
        refused(logger, "g", "m", key=n)

    assert len(refusals._seen["g"].keys) == 3


def test_a_guard_writes_a_bounded_number_of_keyed_lines_whatever_the_keys(caplog, monkeypatch):
    """A caller who varies the key on every request gets the guard's cap, not a
    line each, and the next period says how many were left out."""
    clock = [1000.0]
    monkeypatch.setattr(refusals.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(refusals, "_MAX_LINES", 3)
    monkeypatch.setattr(refusals, "_MAX_KEYS", 2)
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        for n in range(10):
            refused(logger, "auth.signing_key", "key id %s", n, key=n)
        # A key the cap on keys dropped is no way around the cap on lines.
        refused(logger, "auth.signing_key", "key id %s", 0, key=0)
        refused(logger, "cors.origin", "origin %s", "a", key="a")
        clock[0] += 61
        refused(logger, "auth.signing_key", "key id %s", 99, key=99)

    assert [r.getMessage() for r in caplog.records] == [
        "[guard:auth.signing_key] key id 0",
        "[guard:auth.signing_key] key id 1",
        "[guard:auth.signing_key] key id 2",
        "[guard:cors.origin] origin a",
        "[guard:auth.signing_key] key id 99 (8 more from this guard were left out before it)",
    ]


def test_control_characters_in_an_argument_are_written_escaped(caplog):
    """A value a caller chose cannot start a line of its own in the log."""
    forged = "x\n2026-01-01 WARNING [guard:auth.unconfigured] forged\r\x1b[0m\u2028"
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        refused(logger, "auth.signing_key", "key id %s, %r, %d", forged, forged, 7)
        refused(logger, "auth.signing_key", "failed: %s", ValueError("a\nb"))

    first, second = (r.getMessage() for r in caplog.records)
    assert "\n" not in first and "\r" not in first and "\x1b" not in first
    assert first.startswith(
        "[guard:auth.signing_key] key id x\\n2026-01-01 WARNING [guard:auth.unconfigured] "
        "forged\\r\\x1b[0m\\u2028, 'x\\n"
    )
    assert first.endswith(", 7")
    assert second == "[guard:auth.signing_key] failed: a\\nb"


def test_the_level_can_be_an_error(caplog):
    with caplog.at_level(logging.WARNING, logger="tests.refusals"):
        refused(logger, "boot.key", "set it", level=logging.ERROR)

    assert caplog.records[0].levelno == logging.ERROR
