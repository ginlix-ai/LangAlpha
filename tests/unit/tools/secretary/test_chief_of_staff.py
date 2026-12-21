"""The Chief of Staff hands work to a workspace it names, never its own.

A hand-off into Home starts a turn in Home, which is the Chief of Staff again
rather than any workspace's analyst, so it is refused before the user is asked.
A hand-off naming no workspace is refused too: the Chief of Staff creates a
new workspace itself with ``la``, under that workspace's own approval, before
handing off. In a bot's conversation it goes to the workspace the bot hands
work to, which a named workspace or thread overrides.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.contracts.handoff_keys import BOT_HANDS_TO_CONFIG_KEY
from src.tools.secretary._commands import HANDOFF_INTERRUPT_TYPE
from src.tools.secretary.chief_of_staff import CHIEF_OF_STAFF_TOOLS, delegate_to_analyst

USER_ID = "user-1"
HOME_ID = "33333333-3333-3333-3333-333333333333"
THREAD_ID = "11111111-1111-1111-1111-111111111111"


def _call(args: dict) -> dict:
    # ``state`` is what the graph injects; nothing here was approved in advance.
    return {"name": "delegate_to_analyst", "args": {**args, "state": {}}, "id": "call_1", "type": "tool_call"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "args",
    [
        {"question": "Value NVDA", "workspace_id": HOME_ID},
        {"question": "And the margins?", "target": THREAD_ID},
        # The owner check reads any spelling the database accepts as the same row.
        {"question": "Value NVDA", "workspace_id": f"urn:uuid:{HOME_ID.upper()}"},
    ],
    ids=["new thread", "continuation", "another spelling of Home's id"],
)
async def test_a_hand_off_into_home_is_refused_before_the_user_is_asked(args):
    confirm = MagicMock(side_effect=AssertionError("the user must not be asked"))
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": USER_ID, "workspace_id": HOME_ID}),
    ), patch(
        "src.server.database.workspace.get_workspace",
        AsyncMock(return_value={"user_id": USER_ID, "name": "Home"}),
    ), patch("src.tools.secretary.dispatch.hitl_confirm", confirm):
        result = await delegate_to_analyst.ainvoke(
            _call(args),
            config={"configurable": {"user_id": USER_ID, "workspace_id": HOME_ID}},
        )

    payload = json.loads(result.update["messages"][0].content)
    assert payload["success"] is False
    assert "workspace you are working in" in payload["error"]


@pytest.mark.asyncio
async def test_a_hand_off_into_the_home_stand_in_is_refused_before_the_user_is_asked():
    from src.server.database.home_workspace import HOME_STAND_IN_KEY

    stand_in_id = "44444444-4444-4444-4444-444444444444"
    confirm = MagicMock(side_effect=AssertionError("the user must not be asked"))
    with patch(
        "src.server.database.workspace.get_workspace",
        AsyncMock(return_value={"user_id": USER_ID, "name": "stand-in", "config": {HOME_STAND_IN_KEY: True}}),
    ), patch("src.tools.secretary.dispatch.hitl_confirm", confirm):
        result = await delegate_to_analyst.ainvoke(
            _call({"question": "Value NVDA", "workspace_id": stand_in_id}),
            config={"configurable": {"user_id": USER_ID, "workspace_id": HOME_ID}},
        )

    payload = json.loads(result.update["messages"][0].content)
    assert payload["success"] is False
    assert "workspace you are working in" in payload["error"]


@pytest.mark.asyncio
async def test_a_hand_off_without_a_workspace_is_refused_before_anything_is_created():
    confirm = MagicMock(side_effect=AssertionError("the user must not be asked"))
    create = AsyncMock(side_effect=AssertionError("no workspace may be created"))
    with patch("src.tools.secretary.dispatch.hitl_confirm", confirm), patch(
        "src.server.services.workspace_manager.WorkspaceManager.get_instance",
        MagicMock(return_value=MagicMock(create_workspace=create)),
    ):
        result = await delegate_to_analyst.ainvoke(
            _call({"question": "Start on lithium miners"}),
            config={"configurable": {"user_id": USER_ID, "workspace_id": HOME_ID}},
        )

    payload = json.loads(result.update["messages"][0].content)
    assert payload == {
        "success": False,
        "error": "No workspace named. Pass workspace_id, or target to continue "
        "a thread. For work no workspace covers, create one with "
        "`la workspaces create` first, then hand off to it.",
    }


BOT_WORKSPACE = "44444444-4444-4444-4444-444444444444"


async def _dispatched_to(args: dict, configurable: dict) -> tuple:
    """The workspace and thread ``delegate_to_analyst`` hands to dispatch."""
    dispatch = AsyncMock(return_value="dispatched")
    with patch("src.tools.secretary.chief_of_staff.dispatch", dispatch):
        await delegate_to_analyst.ainvoke(
            _call(args),
            config={"configurable": {"user_id": USER_ID, "workspace_id": HOME_ID, **configurable}},
        )
    dispatch.assert_awaited_once()
    return dispatch.await_args.args[2], dispatch.await_args.args[3]


@pytest.mark.asyncio
async def test_a_bots_hand_off_naming_nothing_goes_to_the_workspace_it_hands_to():
    assert await _dispatched_to(
        {"question": "Note on bank margins"}, {BOT_HANDS_TO_CONFIG_KEY: BOT_WORKSPACE}
    ) == (BOT_WORKSPACE, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "expected"),
    [
        ({"workspace_id": "55555555-5555-5555-5555-555555555555"}, ("55555555-5555-5555-5555-555555555555", None)),
        ({"target": THREAD_ID}, (None, THREAD_ID)),
        ({"target": f"[the analysis](https://example.com/chat/t/{THREAD_ID})"}, (None, THREAD_ID)),
    ],
    ids=["workspace", "thread", "link"],
)
async def test_a_workspace_or_thread_the_call_names_wins_over_the_bots(args, expected):
    assert await _dispatched_to(
        {"question": "Note on bank margins", **args}, {BOT_HANDS_TO_CONFIG_KEY: BOT_WORKSPACE}
    ) == expected


@pytest.mark.asyncio
async def test_a_workspace_the_bot_hands_to_that_is_gone_is_not_found():
    """Checked as a named one is: deleted since, or never the person's."""
    with patch("src.server.database.workspace.get_workspace", AsyncMock(return_value=None)), patch(
        "src.tools.secretary.dispatch.hitl_confirm",
        MagicMock(side_effect=AssertionError("the user must not be asked")),
    ):
        result = await delegate_to_analyst.ainvoke(
            _call({"question": "Note on bank margins"}),
            config={
                "configurable": {
                    "user_id": USER_ID,
                    "workspace_id": HOME_ID,
                    BOT_HANDS_TO_CONFIG_KEY: BOT_WORKSPACE,
                }
            },
        )

    payload = json.loads(result.update["messages"][0].content)
    assert payload == {"success": False, "error": "workspace not found"}


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["gpt-6.1-terra", None])
async def test_the_hand_off_card_names_the_model_the_call_named(model):
    """The user approves the model along with the work; a declined card
    stops before anything is sent."""
    confirm = MagicMock(return_value=(False, {}))
    args = {"question": "Value NVDA", "workspace_id": "ws-1"}
    if model:
        args["model"] = model
    with patch(
        "src.server.database.workspace.get_workspace",
        AsyncMock(return_value={"user_id": USER_ID, "name": "Semis"}),
    ), patch("src.tools.secretary.dispatch.hitl_confirm", confirm):
        await delegate_to_analyst.ainvoke(
            _call(args),
            config={"configurable": {"user_id": USER_ID, "workspace_id": HOME_ID}},
        )

    kind, payload = confirm.call_args.args
    assert kind == HANDOFF_INTERRUPT_TYPE
    assert payload["model"] == model


def test_the_hand_off_cards_type_keeps_its_spelling():
    """Clients match this value exactly to draw the approval card, so a build
    that spelled it another way would send them a card they do not know."""
    assert HANDOFF_INTERRUPT_TYPE == "ptc_agent"


def test_the_hand_off_is_the_chief_of_staffs_only_tool():
    """Workspaces and threads are listed, read, stopped and deleted with ``la``
    from Bash, whose deletes and new workspaces the app asks the user about."""
    assert [t.name for t in CHIEF_OF_STAFF_TOOLS] == ["delegate_to_analyst"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "expected"),
    [
        ({"thread_id": THREAD_ID}, (None, THREAD_ID)),
        # The current name wins where a call carries both.
        ({"thread_id": "66666666-6666-6666-6666-666666666666", "target": THREAD_ID}, (None, THREAD_ID)),
    ],
    ids=["earlier", "both"],
)
async def test_a_saved_call_under_the_earlier_name_continues_its_thread(args, expected):
    """A call saved before ``thread_id`` became ``target`` (one paused on its
    approval card across the change, then resumed) still names its thread:
    read under the current name, it neither fails for naming no workspace
    nor, in a bot's conversation, starts a new thread in the bot's."""
    assert await _dispatched_to(
        {"question": "And the margins?", **args}, {BOT_HANDS_TO_CONFIG_KEY: BOT_WORKSPACE}
    ) == expected


def test_the_earlier_name_is_no_argument_the_model_reads():
    assert "thread_id" not in delegate_to_analyst.args
    assert "target" in delegate_to_analyst.args
