"""Dispatch auth on ``X-Dispatch: background`` (``is_internal`` in threads.py).

The header is honoured only for authenticated internal service calls: a
matching ``X-Service-Token``, or oss mode with no ``INTERNAL_SERVICE_TOKEN``
configured (nothing to authenticate against — the self-dispatch is trusted).
Anything else is rejected with 403 rather than silently downgraded to a
foreground SSE run that burns credits for an ack the caller can't parse.
"""

import asyncio
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from harness.config.agent import CredentialSource
from tests.conftest import create_test_app, pin_chat_limit
from tests.unit.server.thread_rows import thread_row

THREADS_MOD = "src.server.app.threads.messaging"
RESERVE_MOD = "src.server.services.report_back.handoff.reserve"

USER = "usr-dispatch-001"
TOKEN = "test-internal-service-token"

_BODY = {
    "workspace_id": "ws-placeholder",
    "messages": [{"role": "user", "content": "test query"}],
}


RUNS_ON = {"id": "claude-sonnet-placeholder", "provider": "anthropic", "effort": "high"}


def _make_config():
    """Stub ``AgentConfig`` returned by ``resolve_llm_config`` (platform key)."""
    cfg = MagicMock()
    cfg.credential_source = CredentialSource.PLATFORM
    cfg.llm_client = None
    cfg.llm = MagicMock()
    cfg.llm.name = "claude-sonnet-placeholder"
    cfg.runs_on = RUNS_ON
    return cfg


def _stub_agent_workflow(**kwargs):
    """Stand-in for ``astream_agent_workflow``: a dispatched generator yields the
    post-START marker first (v4 2.4c — the handler primes to it before its
    202), a foreground one streams nothing."""

    async def _gen():
        if kwargs.get("dispatched"):
            from src.server.handlers.chat.request_prep import DISPATCH_STARTED_MARKER

            yield DISPATCH_STARTED_MARKER

    return _gen()


def _unset_token(monkeypatch):
    # setenv("") rather than delenv: a lazy import during the request may
    # re-run load_dotenv(), which repopulates a deleted var from .env but
    # never overrides an existing one. Empty and unset are equivalent here.
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "")


def _app():
    from src.server.app.threads import router
    from src.server.dependencies.usage_limits import ChatAuthResult

    app = create_test_app(router)
    pin_chat_limit(
        app, ChatAuthResult(user_id=USER, access_tier=0)
    )
    return app


@contextmanager
def _stub_workflow(release_burst=None, admit=None):
    """Patch everything past the dispatch-auth check, for both branches.

    The dispatched branch's admission singletons and phantom-refusal gate
    are mocked so a background dispatch returns its JSON ack without real
    Redis/task work. Yields the singleton mocks for call-shape assertions.
    """
    from src.server import runtime

    wm = MagicMock()
    wm.has_ready_session.return_value = True

    btm = MagicMock()
    btm.get_admission_lock = AsyncMock(return_value=asyncio.Lock())
    btm.wait_for_admission = AsyncMock(return_value=("fresh", None))

    consume = AsyncMock()

    gate = SimpleNamespace(
        admit=admit if admit is not None else AsyncMock(return_value=True),
        retract=AsyncMock(),
    )

    with (
        patch(
            f"{THREADS_MOD}.get_thread_auth_meta",
            new=AsyncMock(
                return_value=thread_row(user_id=USER, workspace_id="ws-placeholder")
            ),
        ),
        patch(
            "src.server.database.workspace.get_workspace",
            new=AsyncMock(
                return_value={
                    "workspace_id": "ws-placeholder",
                    "user_id": USER,
                    "status": "running",
                }
            ),
        ),
        patch.object(runtime, "agent_config", MagicMock()),
        patch(
            "src.server.services.llm.config.resolve_llm_config",
            new=AsyncMock(return_value=_make_config()),
        ),
        patch(
            "src.server.dependencies.usage_limits.enforce_credit_limit",
            new=AsyncMock(),
        ),
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=wm,
        ),
        patch(
            "src.server.handlers.chat.astream_agent_workflow",
            new=_stub_agent_workflow,
        ),
        patch(
            f"{THREADS_MOD}.observe_chat_stream",
            side_effect=lambda gen, **_: gen,
        ),
        patch(
            "src.server.services.runs.executor.LocalRunExecutor.get_instance",
            return_value=btm,
        ),
        patch(
            f"{RESERVE_MOD}.admit_dispatch_gen",
            new=gate.admit,
        ),
        patch(
            f"{RESERVE_MOD}.retract_dispatch_gen",
            new=gate.retract,
        ),
        patch(f"{THREADS_MOD}._consume_background_gen", new=consume),
        patch(
            f"{THREADS_MOD}._assert_stream_transport_ready",
            new=AsyncMock(),
        ),
        # Sync passthrough (patch() would auto-create an AsyncMock for this
        # async function, whose wrapper coroutine returns — never awaits —
        # the inner one, leaking it).
        patch(
            f"{THREADS_MOD}.observe_background_chat_turn",
            new=lambda coro, **_: coro,
        ),
        patch(
            "src.server.dependencies.usage_limits.release_burst_slot",
            new=release_burst if release_burst is not None else AsyncMock(),
        ),
    ):
        yield SimpleNamespace(btm=btm, gate=gate, consume=consume)


async def _post(app, *, headers=None, body=None):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        resp = await c.post(
            "/api/v1/threads/tid-dispatch/messages",
            json=body or _BODY,
            headers=headers or {},
        )
    # Drain the dispatched branch's fire-and-forget task so it finishes while
    # the patches (and the test's event loop) are still alive.
    for _ in range(3):
        await asyncio.sleep(0)
    return resp


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_oss_no_token_background_dispatch_returns_ack(monkeypatch):
    """The oss zero-config promise: no token configured, self-dispatch trusted."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
    _unset_token(monkeypatch)
    app = _app()
    with _stub_workflow():
        resp = await _post(app, headers={"X-Dispatch": "background"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "dispatched"


@pytest.mark.asyncio
async def test_oss_matching_token_dispatches(monkeypatch):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    with _stub_workflow():
        resp = await _post(
            app, headers={"X-Dispatch": "background", "X-Service-Token": TOKEN}
        )
    assert resp.status_code == 200
    assert resp.json()["status"] == "dispatched"
    # The model and level the turn runs on, as a run's card names them.
    assert resp.json()["runs_on"] == RUNS_ON


@pytest.mark.asyncio
async def test_oss_configured_token_still_enforced(monkeypatch):
    """A token set in oss mode must be honoured: request without it -> 403."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "oss")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    with _stub_workflow():
        resp = await _post(app, headers={"X-Dispatch": "background"})
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_platform_matching_token_dispatches(monkeypatch):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    with _stub_workflow():
        resp = await _post(
            app, headers={"X-Dispatch": "background", "X-Service-Token": TOKEN}
        )
    assert resp.status_code == 200
    assert resp.json()["status"] == "dispatched"


@pytest.mark.asyncio
async def test_platform_rollover_token_dispatches_as_the_primary(monkeypatch):
    """INTERNAL_SERVICE_ROLLOVER_TOKEN is accepted where the token is, so a
    service still sending the other value is not refused while it changes."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    monkeypatch.setenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", "test-next-service-token")
    app = _app()
    with _stub_workflow():
        resp = await _post(
            app,
            headers={
                "X-Dispatch": "background",
                "X-Service-Token": "test-next-service-token",
            },
        )
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "dispatched"


@pytest.mark.asyncio
async def test_platform_stray_dispatch_header_is_rejected(monkeypatch):
    """No service token configured -> 403, and the burst slot is released.

    Repins test_threads_authz.py's former internal-dispatch case, which
    asserted the silent downgrade to a foreground 200.
    """
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    _unset_token(monkeypatch)
    release = AsyncMock()
    app = _app()
    with _stub_workflow(release_burst=release):
        resp = await _post(app, headers={"X-Dispatch": "background"})
    assert resp.status_code == 403
    assert "INTERNAL_SERVICE_TOKEN" in resp.json()["detail"]
    release.assert_awaited_once()


@pytest.mark.asyncio
async def test_refused_admission_gate_aborts_dispatch(monkeypatch):
    """Codex round-9 F1, 2.4d form: the phantom-refusal gate returning False
    (receipted generation, or a fail-closed unavailable gate) must abort
    with 503 BEFORE priming/scheduling — and with nothing stamped there
    is nothing to retract."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    release = AsyncMock()
    app = _app()
    with _stub_workflow(
        release_burst=release, admit=AsyncMock(return_value=False)
    ) as stubs:
        resp = await _post(
            app,
            body={
                **_BODY,
                "origin_home_thread_id": "cos-1",
                "origin_dispatch_gen": "g-1",
            },
            headers={"X-Dispatch": "background", "X-Service-Token": TOKEN},
        )
    assert resp.status_code == 503
    stubs.consume.assert_not_called()
    stubs.gate.retract.assert_not_awaited()
    release.assert_awaited_once()


@pytest.mark.asyncio
async def test_dispatch_gen_runs_the_refusal_gate(monkeypatch):
    """Codex round-13 P0, 2.4d form: a gen-carrying dispatch admits through
    the receipt-gated intent stamp (one Lua: refuse if the orphan resolver
    receipted this generation, else stamp pre-START intent), so a receipted
    phantom can never admit late; a gen-less dispatch has nothing to receipt
    against and skips the gate."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    with _stub_workflow() as stubs:
        resp = await _post(
            app,
            body={
                **_BODY,
                "origin_home_thread_id": "cos-1",
                "origin_dispatch_gen": "g-1",
            },
            headers={"X-Dispatch": "background", "X-Service-Token": TOKEN},
        )
    assert resp.status_code == 200
    stubs.gate.admit.assert_awaited_once_with("tid-dispatch", "g-1", ANY)
    stubs.gate.retract.assert_not_awaited()

    app = _app()
    with _stub_workflow() as stubs:
        resp = await _post(
            app, headers={"X-Dispatch": "background", "X-Service-Token": TOKEN}
        )
    assert resp.status_code == 200
    stubs.gate.admit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc_factory,expected_status",
    [
        (lambda: __import__("fastapi").HTTPException(409, "busy"), 409),
        (lambda: RuntimeError("priming blew up"), 503),
    ],
)
async def test_priming_failure_retracts_intent_stamp(
    monkeypatch, exc_factory, expected_status
):
    """A pre-START priming failure (admission 409 or a wrapped 503) must
    retract the intent stamp CAS'd to this admission's run — else the
    resolver reads 'admitted' until the 24h origin TTL and never settles the
    phantom (the marker-era stuck-stamp bug)."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()

    exc = exc_factory()

    def _failing_gen(**kwargs):
        async def _gen():
            raise exc
            yield  # unreachable; makes this a generator function

        return _gen()

    with _stub_workflow() as stubs, patch(
        "src.server.handlers.chat.astream_agent_workflow", new=_failing_gen
    ):
        resp = await _post(
            app,
            body={
                **_BODY,
                "origin_home_thread_id": "cos-1",
                "origin_dispatch_gen": "g-1",
            },
            headers={"X-Dispatch": "background", "X-Service-Token": TOKEN},
        )

    assert resp.status_code == expected_status
    stubs.gate.retract.assert_awaited_once_with("tid-dispatch", "g-1", ANY)
    stubs.consume.assert_not_called()


@pytest.mark.asyncio
async def test_dispatch_retransmit_race_adopts_existing_run(monkeypatch):
    """A retransmit that slips past the route-level dedup probe (the first
    copy's START had not committed at probe time) surfaces in-generator as
    DuplicateRequestError during priming; the dispatch handler adopts the
    existing run in its ack instead of orphaning the caller (v4 2.4c) — and
    must NOT retract the intent stamp: the adopted run IS this generation
    admitted (2.4d)."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()

    def _dup_gen(**kwargs):
        async def _gen():
            from src.server.database.runs.lifecycle import DuplicateRequestError

            raise DuplicateRequestError(
                {"conversation_response_id": "run-existing"}
            )
            yield  # unreachable; makes this a generator function

        return _gen()

    with _stub_workflow() as stubs, patch(
        "src.server.handlers.chat.astream_agent_workflow", new=_dup_gen
    ):
        resp = await _post(
            app,
            body={
                **_BODY,
                "origin_home_thread_id": "cos-1",
                "origin_dispatch_gen": "g-1",
            },
            headers={"X-Dispatch": "background", "X-Service-Token": TOKEN},
        )

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "dispatched"
    assert body["run_id"] == "run-existing"
    # The loser's own run never schedules, and the winner's admission
    # (same gen) keeps its stamp.
    stubs.consume.assert_not_called()
    stubs.gate.retract.assert_not_awaited()


def _steering_gen(**kwargs):
    """A dispatched generator whose hand-off went into a running turn."""

    async def _gen():
        from src.server.handlers.chat.request_prep import HandOffSteered

        yield HandOffSteered("run-live", "job-1")

    return _gen()


@pytest.mark.asyncio
async def test_a_steered_hand_off_names_the_run_and_its_steer(monkeypatch):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)

    with _stub_workflow() as stubs, patch(
        "src.server.handlers.chat.astream_agent_workflow", new=_steering_gen
    ):
        resp = await _post(
            _app(),
            body={
                **_BODY,
                "origin_home_thread_id": "cos-1",
                "origin_dispatch_gen": "g-1",
            },
            headers={"X-Dispatch": "background", "X-Service-Token": TOKEN},
        )

    assert resp.status_code == 200
    body = resp.json()
    assert (body["status"], body["run_id"], body["steer_id"]) == (
        "steered",
        "run-live",
        "job-1",
    )
    stubs.consume.assert_not_called()


@pytest.mark.asyncio
async def test_no_dispatch_header_foreground_unchanged(monkeypatch):
    """Without X-Dispatch nothing changes: plain foreground SSE."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    _unset_token(monkeypatch)
    app = _app()
    with _stub_workflow():
        resp = await _post(app)
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({}, None),
        ({"X-Service-Token": TOKEN}, "Reply in one line."),
    ],
)
async def test_surface_rules_survive_only_a_service_token_request(monkeypatch, headers, expected):
    """The field is the gateway's; the text rides the operator role, so a
    user's own copy is dropped with the other internal-only fields."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    seen = {}

    def _capture(**kwargs):
        seen["request"] = kwargs["request"]
        return _stub_agent_workflow(**kwargs)

    with (
        _stub_workflow(),
        patch("src.server.handlers.chat.astream_agent_workflow", new=_capture),
    ):
        resp = await _post(
            app, headers=headers, body={**_BODY, "surface_rules": "Reply in one line."}
        )
    assert resp.status_code == 200, resp.text
    assert seen["request"].surface_rules == expected


_RUN = {
    "id": "exec-1",
    "targets": [
        {"entry": "slack:T/C", "address": "slack:T/C", "name": "#desk", "ok": True}
    ],
}
_EARLIER_RUN = {
    "id": "exec-0",
    "targets": [
        {"entry": "discord", "address": "discord:@me", "name": None, "ok": True}
    ],
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("headers", "carried"),
    [({}, False), ({"X-Service-Token": TOKEN}, True)],
    ids=["a user's request", "a service request"],
)
async def test_the_run_a_report_back_sends_for_reaches_only_a_service_turns_config(
    monkeypatch, headers, carried
):
    """A report-back turn sends for the automation run it names, as the run's
    own turn did; a user's own copy of the field is dropped, so no user can
    send under a run's id."""
    from src.server.services import automation_delivery

    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    seen = {}

    def _capture(**kwargs):
        seen.update(kwargs)
        return _stub_agent_workflow(**kwargs)

    with (
        _stub_workflow(),
        patch("src.server.handlers.chat.astream_agent_workflow", new=_capture),
    ):
        resp = await _post(
            app,
            headers=headers,
            body={
                **_BODY,
                "automation_delivery": _RUN,
                "automation_earlier_runs": [_EARLIER_RUN],
            },
        )
    assert resp.status_code == 200, resp.text
    if carried:
        assert seen["extra_configurable"] == automation_delivery.turn_configurable(
            automation_delivery.read_stamp(_RUN),
            [automation_delivery.read_stamp(_EARLIER_RUN)],
        )
        assert seen["extra_configurable"]["automation_execution_id"] == "exec-1"
    else:
        assert seen["request"].automation_delivery is None
        assert seen["request"].automation_earlier_runs is None
        assert seen["extra_configurable"] is None


@pytest.mark.asyncio
async def test_a_turn_naming_no_run_carries_none(monkeypatch):
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    seen = {}

    def _capture(**kwargs):
        seen.update(kwargs)
        return _stub_agent_workflow(**kwargs)

    with (
        _stub_workflow(),
        patch("src.server.handlers.chat.astream_agent_workflow", new=_capture),
    ):
        resp = await _post(app, headers={"X-Service-Token": TOKEN})
    assert resp.status_code == 200, resp.text
    assert seen["extra_configurable"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("headers", "kept"),
    [({}, False), ({"X-Service-Token": TOKEN}, True)],
)
async def test_report_source_survives_only_a_service_token_request(monkeypatch, headers, kept):
    """A user's own copy would label their message as a report-back."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    seen = {}

    def _capture(**kwargs):
        seen["request"] = kwargs["request"]
        return _stub_agent_workflow(**kwargs)

    with (
        _stub_workflow(),
        patch("src.server.handlers.chat.astream_agent_workflow", new=_capture),
    ):
        resp = await _post(
            app,
            headers=headers,
            body={
                **_BODY,
                "report_source": {"kind": "task", "task_id": "k3x9", "display_id": "Task-k3x9"},
            },
        )
    assert resp.status_code == 200, resp.text
    assert (seen["request"].report_source is not None) is kept


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name", ["report_back_analyst_thread_id", "report_back_ptc_thread_id"]
)
async def test_a_report_back_run_names_its_analyst_under_both_metadata_names(
    monkeypatch, name
):
    """A worker of the build before this one may finalize the run, and it
    reads only the earlier key: missing it, it enqueues no watch clear and
    the pair holds its cap slot for a day."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    seen = {}

    def _capture(**kwargs):
        seen.update(kwargs)
        return _stub_agent_workflow(**kwargs)

    with (
        _stub_workflow(),
        patch("src.server.handlers.chat.astream_agent_workflow", new=_capture),
    ):
        resp = await _post(
            app,
            headers={"X-Service-Token": TOKEN},
            body={**_BODY, name: "analyst-1", "origin_dispatch_gen": "gen-1"},
        )
    assert resp.status_code == 200, resp.text
    assert seen["run_metadata"] == {
        "report_back_analyst_thread_id": "analyst-1",
        "report_back_ptc_thread_id": "analyst-1",
        "origin_dispatch_gen": "gen-1",
    }


@pytest.mark.asyncio
async def test_non_ascii_service_token_rejected_not_500(monkeypatch):
    """A non-ASCII X-Service-Token must 403, not 500. Header values arrive
    latin-1-decoded, and the compare now runs through service_token_matches
    (bytes), so a high byte can't raise TypeError out of hmac.compare_digest."""
    monkeypatch.setattr("src.config.settings.HOST_MODE", "platform")
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", TOKEN)
    app = _app()
    with _stub_workflow():
        # Raw latin-1 byte 0xE5 → Starlette decodes it to a non-ASCII str.
        resp = await _post(
            app,
            headers={"X-Dispatch": "background", "X-Service-Token": b"\xe5-not-ascii"},
        )
    assert resp.status_code == 403
