"""Unit tests for the service-token auth resolvers in server/utils/api.py.

Covers ``_service_token_user_id`` (the shared header parser) and
``get_stamp_auth`` (the stamp route's ``Optional[str]`` resolver) at the
function level — the header-matching, fall-through, and delegation branches
that the route-level tests in ``test_threads_stamp.py`` don't exercise directly.
"""

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.utils import api


def _req(headers=None):
    """Duck-typed request: ``_service_token_user_id`` only calls headers.get()."""
    return SimpleNamespace(headers=headers or {})


ROUTE = "/api/v1/threads/{thread_id}/messages"


def _routed(headers=None):
    """A request FastAPI matched to ``ROUTE``, which a guard line names."""
    return SimpleNamespace(headers=headers or {}, scope={"route": SimpleNamespace(path=ROUTE)})


@pytest.fixture
def guard_lines(monkeypatch):
    """The ``[guard:`` lines api.py writes, collected on its own logger rather
    than through the root logger, whose handlers the server's logging setup
    removes. The refusal logger's rate limit starts empty."""
    monkeypatch.setattr("src.utils.refusals._seen", {})
    lines: list[str] = []

    class _Collect(logging.Handler):
        def emit(self, record):
            if record.getMessage().startswith("[guard:"):
                lines.append(record.getMessage())

    handler = _Collect()
    level = api._logger.level
    monkeypatch.setattr(api._logger, "disabled", False)
    api._logger.setLevel(logging.WARNING)
    api._logger.addHandler(handler)
    yield lines
    api._logger.removeHandler(handler)
    api._logger.setLevel(level)


# ---------------------------------------------------------------------------
# _service_token_user_id — the shared (matched, user_id) parser
# ---------------------------------------------------------------------------


def test_no_service_token_configured_falls_through():
    """No INTERNAL_SERVICE_TOKEN set → service auth off → (False, None),
    regardless of any headers the caller sends."""
    with patch.object(api, "_SERVICE_TOKEN", ""):
        matched, user_id = api._service_token_user_id(
            _req({"X-Service-Token": "anything", "X-User-Id": "alice"})
        )
    assert matched is False
    assert user_id is None


def test_service_token_configured_but_header_absent_falls_through():
    """Token configured but request omits X-Service-Token → (False, None),
    so the caller falls through to the normal auth path (not a 401)."""
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"):
        matched, user_id = api._service_token_user_id(_req({"X-User-Id": "alice"}))
    assert matched is False
    assert user_id is None


def test_valid_token_with_user_id_matches():
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"):
        matched, user_id = api._service_token_user_id(
            _req({"X-Service-Token": "svc-secret", "X-User-Id": "alice"})
        )
    assert matched is True
    assert user_id == "alice"


def test_valid_token_without_user_id_matches_none():
    """Token-only privileged caller: matched True, user_id None."""
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"):
        matched, user_id = api._service_token_user_id(
            _req({"X-Service-Token": "svc-secret"})
        )
    assert matched is True
    assert user_id is None


def test_wrong_token_raises_401():
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"):
        with pytest.raises(HTTPException) as exc_info:
            api._service_token_user_id(_req({"X-Service-Token": "wrong"}))
    assert exc_info.value.status_code == 401


def test_non_ascii_token_raises_401_not_500():
    """A non-ASCII X-Service-Token returns 401, not a TypeError→500.

    hmac.compare_digest rejects non-ASCII str, and header values arrive
    latin-1-decoded, so the comparison is done on bytes.
    """
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"):
        with pytest.raises(HTTPException) as exc_info:
            api._service_token_user_id(_req({"X-Service-Token": "å-not-ascii"}))
    assert exc_info.value.status_code == 401


# ---------------------------------------------------------------------------
# get_stamp_auth — Optional[str] resolver for the stamp route
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_stamp_auth_service_caller_returns_user_id_verbatim():
    """A matched service call returns the (possibly None) X-User-Id without
    delegating to get_current_user_id."""
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"), patch.object(
        api, "is_server_request", return_value=True
    ):
        with patch.object(
            api, "get_current_user_id", new=AsyncMock()
        ) as delegate:
            result = await api.get_stamp_auth(
                _req({"X-Service-Token": "svc-secret"}), None
            )
    assert result is None
    delegate.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_stamp_auth_non_service_caller_delegates():
    """Not a service call → delegate to get_current_user_id and pass its result
    straight through."""
    with patch.object(api, "_SERVICE_TOKEN", ""), patch.object(
        api, "is_server_request", return_value=True
    ):
        with patch.object(
            api, "get_current_user_id", new=AsyncMock(return_value="delegated-user")
        ) as delegate:
            result = await api.get_stamp_auth(_req(), None)
    assert result == "delegated-user"
    delegate.assert_awaited_once()


@pytest.mark.asyncio
async def test_get_stamp_auth_logs_a_caller_the_server_did_not_send(guard_lines):
    with patch.object(api, "_SERVICE_TOKEN", ""), patch.object(
        api, "is_server_request", return_value=False
    ), patch.object(api, "get_current_user_id", new=AsyncMock(return_value="user-9")):
        with pytest.raises(HTTPException) as exc:
            await api.get_stamp_auth(_req(), None)
    assert exc.value.status_code == 403
    (line,) = guard_lines
    assert line.startswith("[guard:threads.external_id_stamp]") and "user-9" in line


# ---------------------------------------------------------------------------
# service_token_matches — the pure constant-time compare primitive
# (shared with threads.py's dispatch preflight)
# ---------------------------------------------------------------------------


def test_service_token_matches_true_on_exact_match():
    assert api.service_token_matches("svc-secret", "svc-secret") is True


def test_service_token_matches_false_on_mismatch():
    assert api.service_token_matches("wrong", "svc-secret") is False


def test_service_token_matches_false_when_secret_unset():
    """No configured secret → never a match, even for an empty candidate."""
    assert api.service_token_matches("svc-secret", "") is False
    assert api.service_token_matches("", "") is False


def test_service_token_matches_false_when_candidate_empty():
    assert api.service_token_matches("", "svc-secret") is False


def test_service_token_matches_non_ascii_returns_false_not_typeerror():
    """A non-ASCII candidate must compare False, never raise TypeError — the bug
    that made both auth paths 500 on a latin-1 header byte."""
    assert api.service_token_matches("å-not-ascii", "svc-secret") is False


# ---------------------------------------------------------------------------
# INTERNAL_SERVICE_ROLLOVER_TOKEN — a second value accepted while the token
# is being changed, never sent
# ---------------------------------------------------------------------------

ROLLOVER = "svc-next"
ROLLOVER_GUARD = "[guard:auth.service_token_rollover]"


def test_service_token_matches_the_primary_and_logs_nothing(guard_lines):
    assert api.service_token_matches("svc-secret", "svc-secret", ROLLOVER) is True
    assert guard_lines == []


def test_service_token_matches_the_rollover_and_logs_it_once(guard_lines):
    """The rollover is accepted, and an operator sees which route still gets
    it: one line however many calls, naming the route, never the value."""
    for _ in range(3):
        assert (
            api.service_token_matches(
                ROLLOVER, "svc-secret", ROLLOVER, request=_routed()
            )
            is True
        )
    (line,) = guard_lines
    assert line.startswith(ROLLOVER_GUARD) and ROUTE in line
    assert ROLLOVER not in line and "svc-secret" not in line


def test_service_token_matches_neither_value(guard_lines):
    assert api.service_token_matches("wrong", "svc-secret", ROLLOVER) is False
    assert guard_lines == []


@pytest.mark.parametrize("rollover", ["", "   "])
def test_a_blank_rollover_matches_nothing(rollover, guard_lines):
    """Unset or blank, the rollover never matches: not an empty candidate,
    not one equal to its blank value."""
    assert api.service_token_matches("", "svc-secret", rollover) is False
    assert api.service_token_matches(rollover, "svc-secret", rollover) is False
    assert api.service_token_matches("svc-secret", "svc-secret", rollover) is True
    assert guard_lines == []


@pytest.mark.parametrize("primary", ["", "  "])
def test_a_rollover_without_a_primary_accepts_nothing(primary, guard_lines):
    """Unset or blank, the primary leaves service auth off: neither the
    rollover nor a blank candidate (nor the blank primary itself) matches."""
    assert api.service_token_matches(ROLLOVER, primary, ROLLOVER) is False
    assert api.service_token_matches("", primary, ROLLOVER) is False
    assert api.service_token_matches("  ", primary, ROLLOVER) is False
    assert api.service_token_matches(primary, primary, ROLLOVER) is False
    assert guard_lines == []


def test_rollover_token_resolves_as_the_primary_would(guard_lines):
    """``_service_token_user_id`` reads the rollover beside the primary, so a
    caller sending it is the same service caller."""
    with patch.object(api, "_SERVICE_TOKEN", "svc-secret"), patch.object(
        api, "_SERVICE_ROLLOVER_TOKEN", ROLLOVER
    ):
        primary = api._service_token_user_id(
            _routed({"X-Service-Token": "svc-secret", "X-User-Id": "alice"})
        )
        rollover = api._service_token_user_id(
            _routed({"X-Service-Token": ROLLOVER, "X-User-Id": "alice"})
        )
    assert primary == rollover == (True, "alice")
    (line,) = guard_lines
    assert line.startswith(ROLLOVER_GUARD) and "alice" not in line


@pytest.mark.parametrize("primary", ["", "  "])
def test_rollover_token_alone_is_refused_as_any_wrong_token(primary):
    """With no primary configured service auth is off, rollover or not."""
    with patch.object(api, "_SERVICE_TOKEN", primary), patch.object(
        api, "_SERVICE_ROLLOVER_TOKEN", ROLLOVER
    ):
        assert api._service_token_user_id(_req({"X-Service-Token": ROLLOVER})) == (
            False,
            None,
        )


def test_is_server_request_reads_the_rollover_per_call(monkeypatch, guard_lines):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-secret")
    monkeypatch.setenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", ROLLOVER)
    assert api.is_server_request(_routed({"X-Service-Token": ROLLOVER})) is True
    monkeypatch.setenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", "")
    assert api.is_server_request(_routed({"X-Service-Token": ROLLOVER})) is False


def test_is_server_request_takes_a_blank_primary_as_unset(monkeypatch):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "  ")
    monkeypatch.setenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", ROLLOVER)
    assert api.is_server_request(_routed({"X-Service-Token": ROLLOVER})) is False
    assert api.is_server_request(_routed({"X-Service-Token": "  "})) is False
