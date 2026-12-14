"""PUT /threads/{thread_id}/external-id stamp + PATCH /threads/{thread_id} rename.

The channel-identity stamp and the title rename are separate routes with separate
auth: the stamp accepts a privileged service caller (valid X-Service-Token, no
X-User-Id) that skips the ownership check; the rename requires a concrete user.

Covers the stamp path (happy, idempotent re-stamp, conflict → 409, missing/empty
field → 422 via the required model, not-owner → 403, vanished thread → 404, and
the service-token backfill) plus the rename path (renames, service-only → 401).
"""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.database.conversation import ExternalIdConflictError
from src.server.utils.api import get_current_user_id, get_stamp_auth
from tests.conftest import create_test_app

from tests.unit.server.access_stub import as_owner  # noqa: E402

THREADS_MOD = "src.server.app.threads.crud"
AUTH_MOD = "src.server.utils.api"

USER = "test-user-123"
RUNS_CLAUDE_CODE = "src.server.services.llm.thread_model.next_turn_runs_claude_code"

# Sentinel so _stamp_app() can distinguish "use the default user-scoped caller"
# from an explicit ``None`` (the privileged service caller, resolved user_id None).
_UNSET = object()


def _stamp_app(auth=_UNSET):
    """Threads router with the stamp route's auth (``get_stamp_auth``) pinned.

    ``get_stamp_auth`` resolves to ``Optional[str]`` — the owner id, or ``None``
    for a privileged service caller. Defaults to a user-scoped caller (``USER``);
    pass ``None`` for a token-only service caller, or a user id for a service
    token acting as that user.
    """
    from src.server.app.threads import router

    app = create_test_app(router)
    resolved = USER if auth is _UNSET else auth
    app.dependency_overrides[get_stamp_auth] = lambda: resolved
    return app


def _title_app(user=USER):
    """Threads router with the rename route's auth (``get_current_user_id``) pinned."""
    from src.server.app.threads import router

    app = create_test_app(router)
    app.dependency_overrides[get_current_user_id] = lambda: user
    return app


def _real_app():
    """Threads router with NO auth override → the real dependencies run."""
    from src.server.app.threads import router

    return create_test_app(router)


def _thread_row(**overrides):
    now = datetime.now(timezone.utc)
    row = {
        "conversation_thread_id": "t-1",
        "workspace_id": "ws-1",
        "current_status": "completed",
        "msg_type": "agent",
        "thread_index": 0,
        "title": "Test Thread",
        "platform": None,
        "external_id": None,
        "subagents_allowed": True,
        "created_at": now,
        "updated_at": now,
    }
    row.update(overrides)
    return row


async def _put(app, body, headers=None):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        return await c.put("/api/v1/threads/t-1/external-id", json=body, headers=headers)


async def _patch(app, body, headers=None):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        return await c.patch("/api/v1/threads/t-1", json=body, headers=headers)


# ---------------------------------------------------------------------------
# Stamp path — PUT /threads/{id}/external-id
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stamp_success():
    app = _stamp_app()
    # The stamp's UPDATE returns the thread's current handle with the row.
    row = _thread_row(platform="telegram", external_id="chat:42", handle="launch-plan-4821")
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 200
    assert resp.json()["platform"] == "telegram"
    assert resp.json()["handle"] == "launch-plan-4821"
    m.assert_awaited_once_with("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
async def test_stamp_idempotent_restamp():
    """Re-stamping the same values returns 200 (DB-level no-op-safe)."""
    app = _stamp_app()
    row = _thread_row(platform="telegram", external_id="chat:42")
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ),
    ):
        first = await _put(app, {"platform": "telegram", "external_id": "chat:42"})
        second = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert first.status_code == 200
    assert second.status_code == 200


@pytest.mark.asyncio
async def test_stamp_conflict_returns_409():
    app = _stamp_app()
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(
                side_effect=ExternalIdConflictError(
                    platform="telegram", external_id="chat:42"
                )
            ),
        ),
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["error_type"] == "external_id_conflict"
    assert detail["platform"] == "telegram"
    assert detail["external_id"] == "chat:42"


@pytest.mark.asyncio
async def test_stamp_platform_only_is_422():
    """external_id is required — a lone field is rejected by the model (422)."""
    app = _stamp_app()
    with patch(
        f"{THREADS_MOD}.update_thread_external_id", new=AsyncMock()
    ) as m:
        resp = await _put(app, {"platform": "telegram"})

    assert resp.status_code == 422
    m.assert_not_awaited()


@pytest.mark.asyncio
async def test_stamp_external_id_only_is_422():
    app = _stamp_app()
    with patch(
        f"{THREADS_MOD}.update_thread_external_id", new=AsyncMock()
    ) as m:
        resp = await _put(app, {"external_id": "chat:42"})

    assert resp.status_code == 422
    m.assert_not_awaited()


@pytest.mark.asyncio
async def test_stamp_empty_fields_is_422():
    """Empty strings never clear external_id back to NULL — min_length rejects."""
    app = _stamp_app()
    with patch(
        f"{THREADS_MOD}.update_thread_external_id", new=AsyncMock()
    ) as m:
        resp = await _put(app, {"platform": "", "external_id": ""})

    assert resp.status_code == 422
    m.assert_not_awaited()


@pytest.mark.asyncio
async def test_stamp_not_owner_is_forbidden():
    app = _stamp_app()
    with (
        patch(
            f"{AUTH_MOD}.require_thread_owner",
            new=AsyncMock(
                side_effect=HTTPException(status_code=403, detail="Forbidden")
            ),
        ),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(),
        ) as m,
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 403
    m.assert_not_awaited()


@pytest.mark.asyncio
async def test_stamp_thread_missing_is_404():
    """update_thread_external_id returns None (thread vanished) → 404."""
    app = _stamp_app()
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=None),
        ),
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Privileged service caller (X-Service-Token, no X-User-Id): the backfill path
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stamp_service_no_user_skips_ownership():
    """Service-token-only caller (user_id=None) stamps without an ownership
    check, passing user_id-agnostic args to the DB (thread-id-scoped UPDATE)."""
    app = _stamp_app(None)
    row = _thread_row(platform="telegram", external_id="chat:42")
    with (
        as_owner(THREADS_MOD) as owner,
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 200
    owner.assert_not_awaited()  # ownership check skipped for the service caller
    m.assert_awaited_once_with("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
async def test_stamp_service_with_user_keeps_ownership():
    """A service token WITH X-User-Id still enforces ownership on the stamp."""
    app = _stamp_app(USER)
    row = _thread_row(platform="telegram", external_id="chat:42")
    with (
        as_owner(THREADS_MOD) as owner,
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 200
    owner.assert_awaited_once_with("t-1", USER)
    m.assert_awaited_once_with("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
@pytest.mark.parametrize("headers", [{}, {"X-Service-Token": "svc-secret"}])
async def test_stamp_refuses_a_caller_that_is_not_the_server(headers):
    """A user's own credential cannot claim a chat's id: the pair is unique
    across every user, so only a channel gateway stamps one."""
    app = _real_app()
    with (
        patch(f"{AUTH_MOD}._SERVICE_TOKEN", "svc-secret"),
        patch(f"{AUTH_MOD}.get_current_user_id", new=AsyncMock(return_value=USER)),
        patch(f"{AUTH_MOD}.is_server_request", return_value=False),
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id", new=AsyncMock()
        ) as m,
    ):
        resp = await _put(
            app, {"platform": "slack", "external_id": "C123:t1"}, headers=headers
        )

    assert resp.status_code == 403
    assert resp.json()["detail"] == (
        "Only a channel integration may stamp a thread's external id."
    )
    m.assert_not_awaited()


@pytest.mark.asyncio
async def test_stamp_service_conflict_still_409():
    """The service path surfaces the same 409 conflict body as the user path."""
    app = _stamp_app(None)
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(
                side_effect=ExternalIdConflictError(
                    platform="telegram", external_id="chat:42"
                )
            ),
        ),
    ):
        resp = await _put(app, {"platform": "telegram", "external_id": "chat:42"})

    assert resp.status_code == 409
    assert resp.json()["detail"]["error_type"] == "external_id_conflict"


# ---------------------------------------------------------------------------
# End-to-end through the REAL get_stamp_auth dependency (header handling)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stamp_real_service_token_no_user_id():
    """Real dependency: valid X-Service-Token with NO X-User-Id → privileged
    service caller, ownership skipped, DB called for the stamp."""
    app = _real_app()
    row = _thread_row(platform="telegram", external_id="chat:42")
    with (
        patch("src.server.utils.api._SERVICE_TOKEN", "svc-secret"),
        as_owner(THREADS_MOD) as owner,
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _put(
            app,
            {"platform": "telegram", "external_id": "chat:42"},
            headers={"X-Service-Token": "svc-secret"},
        )

    assert resp.status_code == 200
    owner.assert_not_awaited()
    m.assert_awaited_once_with("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
async def test_stamp_real_service_token_with_user_enforces_ownership():
    """Real dependency: X-Service-Token WITH X-User-Id acts as that user and the
    stamp keeps the ownership check."""
    app = _real_app()
    row = _thread_row(platform="telegram", external_id="chat:42")
    with (
        patch("src.server.utils.api._SERVICE_TOKEN", "svc-secret"),
        as_owner(THREADS_MOD) as owner,
        patch(
            f"{THREADS_MOD}.update_thread_external_id",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _put(
            app,
            {"platform": "telegram", "external_id": "chat:42"},
            headers={"X-Service-Token": "svc-secret", "X-User-Id": "alice"},
        )

    assert resp.status_code == 200
    owner.assert_awaited_once_with("t-1", "alice")
    m.assert_awaited_once_with("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
async def test_stamp_real_invalid_service_token_is_401():
    """Real dependency: a bad X-Service-Token is rejected before the handler."""
    app = _real_app()
    with (
        patch("src.server.utils.api._SERVICE_TOKEN", "svc-secret"),
        patch(
            f"{THREADS_MOD}.update_thread_external_id", new=AsyncMock()
        ) as m,
    ):
        resp = await _put(
            app,
            {"platform": "telegram", "external_id": "chat:42"},
            headers={"X-Service-Token": "wrong-token"},
        )

    assert resp.status_code == 401
    m.assert_not_awaited()


# ---------------------------------------------------------------------------
# Rename path — PATCH /threads/{id} (title only, requires a concrete user)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_patch_title_renames():
    app = _title_app()
    row = _thread_row(title="Renamed")
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=row),
        ) as m,
    ):
        resp = await _patch(app, {"title": "Renamed"})

    assert resp.status_code == 200
    assert resp.json()["title"] == "Renamed"
    m.assert_awaited_once_with("t-1", title="Renamed")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "refused"),
    [({"title": "New"}, True), ({"archived": True}, True), ({"is_pinned": True}, False)],
)
async def test_a_bots_conversation_is_renamed_and_archived_only_with_its_bot(body, refused):
    app = _title_app()
    meta = {"user_id": USER, "workspace_id": "ws-1", "bot_id": "b-1", "bot_role": "conversation"}
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.get_thread_auth_meta", new=AsyncMock(return_value=meta)),
        patch(f"{THREADS_MOD}.update_thread_fields", new=AsyncMock(return_value=_thread_row())) as update,
        patch(f"{THREADS_MOD}.publish_thread_pinned", new=AsyncMock()),
    ):
        resp = await _patch(app, body)

    if refused:
        assert resp.status_code == 409
        assert resp.json()["detail"]["type"] == "bot_conversation"
        update.assert_not_awaited()
    else:
        assert resp.status_code == 200


@pytest.mark.asyncio
async def test_a_bots_conversation_is_not_deleted_on_its_own():
    app = _title_app()
    meta = {"user_id": USER, "workspace_id": "ws-1", "bot_id": "b-1", "bot_role": "conversation"}
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.get_thread_auth_meta", new=AsyncMock(return_value=meta)),
        patch(f"{THREADS_MOD}.delete_thread_ending_commands", new=AsyncMock()) as delete,
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            resp = await c.delete("/api/v1/threads/t-1")

    assert resp.status_code == 409
    assert resp.json()["detail"]["type"] == "bot_conversation"
    delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_patch_title_service_no_user_is_401():
    """Rename requires a concrete user; a service-token-only caller → 401 from
    the real get_current_user_id dependency."""
    app = _real_app()
    # create_test_app bypasses get_current_user_id by default; drop that override
    # so the real dependency (which enforces X-User-Id) runs here.
    app.dependency_overrides.pop(get_current_user_id, None)
    with (
        patch("src.server.utils.api._SERVICE_TOKEN", "svc-secret"),
        as_owner(THREADS_MOD) as owner,
        patch(f"{THREADS_MOD}.update_thread_fields", new=AsyncMock()) as title,
    ):
        resp = await _patch(
            app, {"title": "Renamed"}, headers={"X-Service-Token": "svc-secret"}
        )

    assert resp.status_code == 401
    owner.assert_not_awaited()
    title.assert_not_awaited()


# ---------------------------------------------------------------------------
# Model path: PATCH /threads/{id} {llm_model}
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_patch_model_keeps_a_runnable_model():
    app = _title_app()
    row = _thread_row(llm_model="m-a")
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()) as check,
        patch(
            f"{THREADS_MOD}.update_thread_fields", new=AsyncMock(return_value=row)
        ) as update,
        patch(RUNS_CLAUDE_CODE, new=AsyncMock(return_value=False)),
    ):
        resp = await _patch(app, {"llm_model": "m-a"})

    assert resp.status_code == 200
    assert resp.json()["llm_model"] == "m-a"
    check.assert_awaited_once_with(USER, "m-a")
    update.assert_awaited_once_with("t-1", llm_model="m-a")


@pytest.mark.asyncio
async def test_patch_model_refuses_an_unknown_model_before_writing():
    from src.server.services.llm.availability import raise_model_unavailable

    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(
            f"{THREADS_MOD}.require_selectable_model",
            new=AsyncMock(side_effect=lambda _u, name: raise_model_unavailable(name)),
        ),
        patch(f"{THREADS_MOD}.update_thread_fields", new=AsyncMock()) as update,
    ):
        resp = await _patch(app, {"llm_model": "not-a-model"})

    assert resp.status_code == 400
    assert resp.json()["detail"]["type"] == "model_unavailable"
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_patch_model_null_returns_the_thread_to_the_default():
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()) as check,
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=_thread_row(llm_model=None)),
        ) as update,
    ):
        resp = await _patch(app, {"llm_model": None})

    assert resp.status_code == 200
    assert resp.json()["llm_model"] is None
    check.assert_not_awaited()
    update.assert_awaited_once_with("t-1", llm_model=None)


@pytest.mark.asyncio
async def test_patch_model_empty_name_is_422():
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.update_thread_fields", new=AsyncMock()) as update,
    ):
        resp = await _patch(app, {"llm_model": ""})

    assert resp.status_code == 422
    update.assert_not_awaited()


HAND_OFF = "src.server.handlers.thread_maintenance.hand_off_on_switch"
BRIEF = "src.server.handlers.handoff_brief.brief_on_switch"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "after"),
    [("m-a", "m-b"), (None, "m-b"), ("m-a", None)],
    ids=["to-another", "off-the-default", "to-the-default"],
)
@pytest.mark.parametrize("handed_off", [True, False])
async def test_patch_model_says_whether_the_summary_is_handed_off(before, after, handed_off):
    """A switch asks whether the model it leaves writes out a summary only its
    provider can read, naming that model (None for the account default)."""
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()),
        patch(
            f"{THREADS_MOD}.get_thread_auth_meta",
            new=AsyncMock(return_value={"llm_model": before, "workspace_id": "ws-1"}),
        ),
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=_thread_row(llm_model=after)),
        ) as update,
        patch(HAND_OFF, new=AsyncMock(return_value=handed_off)) as hand_off,
        patch(RUNS_CLAUDE_CODE, new=AsyncMock(return_value=False)),
    ):
        resp = await _patch(app, {"llm_model": after})

    assert resp.status_code == 200
    assert resp.json()["summary_handoff"] is handed_off
    update.assert_awaited_once_with("t-1", llm_model=after)
    hand_off.assert_awaited_once_with("t-1", USER, before)


@pytest.mark.asyncio
@pytest.mark.parametrize("briefed", [True, False])
async def test_patch_onto_claude_code_has_the_model_it_leaves_write_a_brief_instead(briefed):
    """Claude Code reads none of the thread's messages, so a switch onto it
    asks for a brief of the whole thread, not a summary only the old
    provider can read."""
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()),
        patch(
            f"{THREADS_MOD}.get_thread_auth_meta",
            new=AsyncMock(return_value={"llm_model": "m-a", "workspace_id": "ws-1"}),
        ),
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=_thread_row(llm_model="claude-sonnet-5-5-code")),
        ),
        patch(HAND_OFF, new=AsyncMock()) as hand_off,
        patch(BRIEF, new=AsyncMock(return_value=briefed)) as brief,
        patch(RUNS_CLAUDE_CODE, new=AsyncMock(return_value=True)),
    ):
        resp = await _patch(app, {"llm_model": "claude-sonnet-5-5-code"})

    assert resp.status_code == 200
    assert resp.json()["brief_handoff"] is briefed and resp.json()["summary_handoff"] is None
    brief.assert_awaited_once_with("t-1", USER, "claude-sonnet-5-5-code")
    hand_off.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_committed_switch_whose_routing_cannot_be_read_still_succeeds():
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()),
        patch(
            f"{THREADS_MOD}.get_thread_auth_meta",
            new=AsyncMock(return_value={"llm_model": "m-a", "workspace_id": "ws-1"}),
        ),
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=_thread_row(llm_model="claude-sonnet-5-5-code")),
        ),
        patch(HAND_OFF, new=AsyncMock()) as hand_off,
        patch(BRIEF, new=AsyncMock()) as brief,
        patch(RUNS_CLAUDE_CODE, new=AsyncMock(side_effect=RuntimeError("pool closed"))),
    ):
        resp = await _patch(app, {"llm_model": "claude-sonnet-5-5-code"})

    assert resp.status_code == 200
    assert resp.json()["brief_handoff"] is None and resp.json()["summary_handoff"] is None
    brief.assert_not_awaited()
    hand_off.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "row"),
    [
        ({"llm_model": "m-a"}, {"llm_model": "m-a"}),
        ({"title": "Renamed"}, {"title": "Renamed"}),
    ],
    ids=["same-model", "another-field"],
)
async def test_patch_without_a_switch_asks_for_no_hand_off(body, row):
    app = _title_app()
    with (
        as_owner(THREADS_MOD),
        patch(f"{THREADS_MOD}.require_selectable_model", new=AsyncMock()),
        patch(
            f"{THREADS_MOD}.get_thread_auth_meta",
            new=AsyncMock(return_value={"llm_model": "m-a", "workspace_id": "ws-1"}),
        ),
        patch(
            f"{THREADS_MOD}.update_thread_fields",
            new=AsyncMock(return_value=_thread_row(**row)),
        ),
        patch(f"{THREADS_MOD}.publish_thread_title", new=AsyncMock()),
        patch(HAND_OFF, new=AsyncMock(return_value=True)) as hand_off,
    ):
        resp = await _patch(app, body)

    assert resp.status_code == 200
    assert resp.json()["summary_handoff"] is None
    hand_off.assert_not_awaited()
