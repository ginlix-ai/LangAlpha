"""The approval store's refusal of an answer that does not fit the request.

Redis itself is exercised in ``tests/integration/test_cli_approvals_redis.py``;
here ``get`` answers, since each refusal is decided before anything is written.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.services import cli_approvals as store

APPROVAL = "f6600000-0000-4000-8000-000000000001"


def _approval(action: str = "secret_request", status: str = store.PENDING) -> store.Approval:
    now = datetime(2026, 11, 14, 12, tzinfo=UTC)
    return store.Approval(
        approval_id=APPROVAL,
        action=action,
        status=status,
        computer_id="c0000000-0000-4000-8000-000000000001",
        digest="d",
        summary={"target": {}, "details": {}, "requester": {}},
        created_at=now,
        expires_at=now + timedelta(minutes=30),
    )


@pytest.fixture
def found(monkeypatch):
    def _found(approval: store.Approval | None) -> None:
        monkeypatch.setattr(store, "get", AsyncMock(return_value=approval))

    return _found


@pytest.mark.asyncio
async def test_waiting_returns_the_request_that_awaits_this_kind_of_answer(found):
    secret = _approval()
    found(secret)
    assert await store.waiting("u", APPROVAL, with_value=True) == secret

    plain = _approval("thread_delete")
    found(plain)
    assert await store.waiting("u", APPROVAL, with_value=False) == plain


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("approval", "with_value", "raised", "kind"),
    [
        (None, True, store.Unknown, None),
        (_approval("thread_delete"), True, store.WrongAnswer, "not_a_secret_request"),
        (_approval(), False, store.WrongAnswer, "secret_required"),
        (_approval(status=store.APPROVED), True, store.AlreadyDecided, None),
        # Wrong kind of answer is told before the request's state.
        (_approval(status=store.APPROVED), False, store.WrongAnswer, "secret_required"),
    ],
)
async def test_waiting_refuses_in_order_unknown_wrong_answer_then_decided(
    found, approval, with_value, raised, kind
):
    found(approval)

    with pytest.raises(raised) as caught:
        await store.waiting("u", APPROVAL, with_value=with_value)

    if kind is not None:
        assert caught.value.kind == kind


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("approval", "with_value", "kind"),
    [
        (_approval(), False, "secret_required"),
        (_approval("thread_delete"), True, "not_a_secret_request"),
    ],
)
async def test_a_yes_that_does_not_fit_the_request_is_refused(found, approval, with_value, kind):
    found(approval)

    with pytest.raises(store.WrongAnswer) as caught:
        await store.decide("u", APPROVAL, approve=True, with_value=with_value)

    assert caught.value.kind == kind


@pytest.mark.asyncio
async def test_a_no_needs_no_value_even_for_a_request_for_a_secret(found, monkeypatch):
    found(replace(_approval()))
    # Past the fit check the store writes to Redis, which is not up here.
    monkeypatch.setattr(store, "get_cache_client", lambda: SimpleNamespace(enabled=False, client=None))

    with pytest.raises(store.Unavailable):
        await store.decide("u", APPROVAL, approve=False)
