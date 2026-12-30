"""POST /api/v1/threads with a title the caller names.

A thread is born titled: by default with the stamp of its first message, which
the title generator then replaces. A caller may name the title instead, for a
first turn that opens with no message of the user's (the first query is empty,
or is not the user's words): the row stores that title and no generation runs,
so nothing written for the model can become the thread's name.
"""

from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from src.server.models.conversation import ThreadCreateRequest
from tests.unit.server.app.test_threads_subagents_allowed import USER, _request, _row

CREATE_MOD = "src.server.app.threads.create"


async def _create(body):
    from src.server.services.turn_runtime import TurnRoute

    return await _create_as(TurnRoute("ws-1", "analyst", USER), body)


async def _create_as(route, body):
    with (
        patch(f"{CREATE_MOD}.HOST_MODE", "oss"),
        patch(
            f"{CREATE_MOD}.requested_workspace",
            new=AsyncMock(return_value={"workspace_id": "ws-1", "status": "active"}),
        ),
        patch(f"{CREATE_MOD}.turn_route", return_value=route),
        patch(
            f"{CREATE_MOD}.create_thread", new=AsyncMock(return_value=_row())
        ) as create,
        patch(
            f"{CREATE_MOD}.schedule_title_generation", return_value=None
        ) as generate,
    ):
        resp = await _request("POST", "/api/v1/threads", body)
    return resp, create, generate


@pytest.mark.asyncio
async def test_a_named_title_is_stored_and_nothing_generates_over_it():
    resp, create, generate = await _create({"workspace_id": "ws-1", "title": "Getting started"})

    assert resp.status_code == 201
    assert create.await_args.kwargs["title"] == "Getting started"
    assert resp.json()["title"] == "Getting started"
    generate.assert_not_called()


@pytest.mark.asyncio
async def test_a_named_title_wins_over_the_first_query():
    resp, create, generate = await _create(
        {"workspace_id": "ws-1", "first_query": "hello", "title": "Getting started"}
    )

    assert resp.status_code == 201
    assert create.await_args.kwargs["title"] == "Getting started"
    generate.assert_not_called()


@pytest.mark.asyncio
async def test_a_named_title_gives_the_thread_its_handle_at_once():
    # No title call will name it, so its handle is written where it is made.
    with patch(f"{CREATE_MOD}.issue_new", AsyncMock()) as issue:
        resp, _, _ = await _create({"workspace_id": "ws-1", "title": "Getting started"})
    issue.assert_awaited_once_with(resp.json()["thread_id"], "Getting started")
    with patch(f"{CREATE_MOD}.issue_new", AsyncMock()) as issue:
        await _create({"workspace_id": "ws-1", "first_query": "hello"})
    issue.assert_not_called()


@pytest.mark.asyncio
async def test_without_one_the_first_query_is_stamped_and_generated_from():
    resp, create, generate = await _create({"workspace_id": "ws-1", "first_query": "hello", "llm_model": "m-1"})

    assert resp.status_code == 201
    assert create.await_args.kwargs["title"] == "hello"
    generate.assert_called_once()
    assert generate.call_args.kwargs["first_query"] == "hello"
    assert generate.call_args.kwargs["expected_title"] == "hello"
    assert (generate.call_args.kwargs["reply_model"], generate.call_args.kwargs["model_named"]) == ("m-1", True)


@pytest.mark.asyncio
async def test_a_client_that_says_nothing_of_the_model_is_told_from_one_on_the_default():
    """The title goes beside a reply nobody has named the payer of yet."""
    _, _, generate = await _create({"workspace_id": "ws-1", "first_query": "hello"})
    assert generate.call_args.kwargs["model_named"] is False
    _, _, generate = await _create({"workspace_id": "ws-1", "first_query": "hello", "llm_model": None})
    assert generate.call_args.kwargs["model_named"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"workspace_id": "ws-1"},
        {"workspace_id": "ws-1", "first_query": ""},
        {"workspace_id": "ws-1", "first_query": "", "title": ""},
    ],
    ids=["neither", "blank-query", "blank-both"],
)
async def test_a_create_with_nothing_to_title_it_is_refused(body):
    resp, create, _ = await _create(body)

    assert resp.status_code == 422
    create.assert_not_awaited()


def test_a_named_title_is_capped_like_a_rename():
    with pytest.raises(ValidationError):
        ThreadCreateRequest(title="x" * 256)
    assert ThreadCreateRequest(title="x" * 255).first_query == ""


def test_a_reply_after_a_long_quote_survives_the_clip():
    message = '<quote source="Analyst">' + "word " * 1000 + "</quote>\n<reply>why?</reply>"
    assert ThreadCreateRequest(first_query=message).first_query == message


@pytest.mark.asyncio
async def test_a_shared_workspaces_thread_is_created_with_no_number():
    """A shared workspace numbers every member's threads in one sequence, so
    the number a create answered with would count the private ones."""
    from src.server.services.turn_runtime import TurnRoute

    holder = "shared-00000000-0000-4000-8000-0000000000aa"
    route = TurnRoute("ws-1", "analyst", holder)
    with patch.object(TurnRoute, "bind", new=AsyncMock(return_value=route)):
        shared, _, _ = await _create_as(route, {"workspace_id": "ws-1", "first_query": "hi"})
    own, _, _ = await _create({"workspace_id": "ws-1", "first_query": "hi"})

    assert shared.status_code == 201 and shared.json()["thread_index"] is None
    assert own.json()["thread_index"] == _row()["thread_index"]
