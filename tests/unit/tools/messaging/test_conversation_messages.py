"""send_message in a bot's own conversation, for a bot that answers in
messages: the message is the call, so posting one needs no gateway, and with
a gateway the same tool still reaches a chat app when given a target."""

from unittest.mock import AsyncMock, patch

import httpx
import pytest
from langchain_core.messages import ToolMessage

from harness.agent.wire import ENDS_TURN
from src.config import env
from src.server.contracts.message_refs import OwnChat
from src.tools.messaging import build_conversation_tools, build_messaging_tools
from src.tools.messaging import tools as messaging
from src.server.contracts.conversation_messages import CONVERSATION_MESSAGE
from src.tools.messaging.conversation import (
    CONVERSATION_AND_APPS_DESCRIPTION,
    CONVERSATION_DESCRIPTION,
    post_here,
)

GATEWAY = "http://gateway.test/api/prefix"
CONFIGURABLE = {
    "user_id": "user-1",
    "thread_id": "thread-1",
    "run_id": "run-1",
    "workspace_id": "ws-1",
    "platform": "web",
}


CHAT = OwnChat("thread-1", "ada-bots-1234", 3)


@pytest.fixture(autouse=True)
def numbered():
    """The chat's table numbers each post 2."""
    with patch(
        "src.server.database.bot_chat_messages.post", AsyncMock(return_value=(2, None))
    ) as post:
        yield post


@pytest.fixture
def no_gateway(monkeypatch):
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")
    monkeypatch.delenv("INTERNAL_SERVICE_TOKEN", raising=False)


@pytest.fixture
def gateway(monkeypatch):
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", GATEWAY)
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-token")
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json={"current": None, "targets": []})
        return httpx.Response(200, json={"status": "sent", "address": "discord:@me"})

    transport = httpx.MockTransport(handle)
    monkeypatch.setattr(messaging, "_client", lambda: httpx.AsyncClient(transport=transport))
    return requests


def _tools(role="analyst", apps=True):
    tools, _ = build_conversation_tools(role, CHAT, apps=apps)
    return {t.name: t for t in tools}


async def _invoke(tool, args: dict) -> ToolMessage:
    result = await tool.ainvoke(
        {"name": tool.name, "args": args, "id": "call-1", "type": "tool_call"},
        config={"configurable": CONFIGURABLE},
    )
    assert isinstance(result, ToolMessage)
    return result


class TestWhichToolsATurnGets:
    @pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
    def test_with_no_gateway_it_posts_here_and_takes_text_and_a_quote(self, no_gateway, role):
        tools = _tools(role)
        assert list(tools) == ["send_message"]
        send = tools["send_message"]
        assert send.description == CONVERSATION_DESCRIPTION
        props = send.tool_call_schema.model_json_schema()["properties"]
        assert set(props) == {"text", "quote", "final"}
        assert props["quote"]["description"]

    @pytest.mark.parametrize(
        ("role", "props"),
        [
            ("analyst", {"text", "files", "target", "quote", "new_thread", "final"}),
            ("chief_of_staff", {"text", "files", "workspace_id", "target", "quote", "new_thread", "final"}),
        ],
    )
    def test_with_a_gateway_a_target_sends_to_an_app(self, gateway, role, props):
        tools = _tools(role)
        assert list(tools) == ["send_message"]
        send = tools["send_message"]
        assert send.description == CONVERSATION_AND_APPS_DESCRIPTION
        # No reply: this conversation is no chat app's.
        assert set(send.tool_call_schema.model_json_schema()["properties"]) == props

    def test_a_shared_workspace_turn_posts_here_without_the_apps(self, gateway):
        """The apps are the sender's own chats, which a shared workspace's
        turn never reaches; its own conversation it still talks in."""
        assert list(_tools(apps=False)) == ["send_message"]

    @pytest.mark.parametrize(
        ("gw", "apps", "free"),
        [
            (False, True, ("send_message",)),
            (True, False, ("send_message",)),
            (True, True, ()),
        ],
    )
    def test_only_a_send_that_attaches_files_needs_a_computer(
        self, monkeypatch, gw, apps, free
    ):
        monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", GATEWAY if gw else "")
        monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-token")
        assert build_conversation_tools("analyst", CHAT, apps=apps)[1] == free

    def test_outside_a_bots_conversation_nothing_changes(self, no_gateway):
        assert build_messaging_tools("analyst") == []


class TestTheFinalMessage:
    """``final`` marks a sent message as ending the turn, and only a sent one."""

    @pytest.mark.asyncio
    async def test_a_final_message_that_went_ends_the_turn(self, no_gateway):
        result = await _invoke(_tools()["send_message"], {"text": "Done.", "final": True})

        assert result.content.startswith("status: sent")
        assert result.artifact == {"type": CONVERSATION_MESSAGE, "number": 2, ENDS_TURN: True}

    @pytest.mark.asyncio
    async def test_a_message_without_it_does_not(self, no_gateway):
        result = await _invoke(_tools()["send_message"], {"text": "On it."})

        assert ENDS_TURN not in result.artifact

    @pytest.mark.asyncio
    async def test_a_final_message_that_failed_lets_the_turn_go_on(self, no_gateway):
        result = await _invoke(_tools()["send_message"], {"text": "  ", "final": True})

        assert result.content.startswith("status: failed") and result.artifact is None

    @pytest.mark.asyncio
    async def test_a_final_send_to_an_app_ends_it_too(self, gateway):
        result = await _invoke(
            _tools()["send_message"], {"text": "Sent.", "target": "discord", "final": True}
        )

        assert result.content.startswith("status: sent") and result.artifact[ENDS_TURN] is True

    @pytest.mark.parametrize("status", ["partial", "unknown", "failed"])
    @pytest.mark.asyncio
    async def test_a_final_send_to_an_app_that_did_not_all_go_lets_the_turn_go_on(
        self, gateway, monkeypatch, status
    ):
        answer = httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={"current": None, "targets": []}
                if request.method == "GET"
                else {"status": status, "address": "discord:@me"},
            )
        )
        monkeypatch.setattr(messaging, "_client", lambda: httpx.AsyncClient(transport=answer))
        result = await _invoke(
            _tools()["send_message"], {"text": "Sent.", "target": "discord", "final": True}
        )

        assert result.content.startswith(f"status: {status}")
        assert ENDS_TURN not in result.artifact


class TestPostingHere:
    @pytest.mark.asyncio
    async def test_a_message_is_sent_and_marked_with_no_request(self, gateway, numbered):
        result = await _invoke(_tools()["send_message"], {"text": "On it."})

        assert result.content == "status: sent\nto: this conversation, as ada-bots-1234#2"
        assert result.artifact == {"type": CONVERSATION_MESSAGE, "number": 2}
        assert gateway == []
        (thread_id, message, turn_index), _ = numbered.await_args
        assert (thread_id, message.kind, message.text, turn_index) == ("thread-1", "post", "On it.", 3)

    @pytest.mark.asyncio
    async def test_with_no_gateway_too(self, no_gateway):
        result = await _invoke(_tools()["send_message"], {"text": "Done: see margins.md."})
        assert result.artifact == {"type": CONVERSATION_MESSAGE, "number": 2}

    @pytest.mark.parametrize(
        ("text", "files", "says"),
        [
            ("", None, "Nothing to send: pass the message as text."),
            ("  \n", None, "Nothing to send"),
            ("x" * (messaging.MAX_TEXT_CHARS + 1), None, "Split it across messages."),
            ("See attached.", ["report.md"], "carries text only, so nothing was sent"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_refused_message_is_not_marked_posted(self, text, files, says, numbered):
        content, artifact = await post_here(CHAT, text, files, key="k-1", quote="#1")
        assert content.startswith("status: failed")
        assert says in content
        assert artifact is None
        numbered.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_target_goes_to_the_gateway(self, gateway, numbered):
        result = await _invoke(
            _tools()["send_message"], {"text": "Hi there", "target": "discord"}
        )

        (request,) = gateway
        assert request.url.path == "/api/prefix/agent/send"
        assert result.artifact is None or result.artifact.get("type") != CONVERSATION_MESSAGE
        # A send to an app is no message of this chat.
        numbered.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("apps", [True, False])
    @pytest.mark.parametrize(
        "target", ["group:ada-bots-1234", "group:ADA-bots-1234#2", " group: ada-bots-1234 "]
    )
    async def test_its_own_handle_as_a_group_is_refused(self, gateway, numbered, apps, target):
        """A bot reads this chat's handle in its message ids; as a group
        address it names no group chat, so it is refused before any lookup."""
        from src.tools.messaging import conversation

        with patch.object(conversation, "post_to_group", AsyncMock()) as post:
            content, artifact = await conversation._route(
                CHAT, "hi", None, target, None, key="k-1",
                app=AsyncMock() if apps else None,
            )

        assert content == (
            "status: failed\ncode: invalid_request\n"
            '"ada-bots-1234" is this conversation, your LangAlpha DM with the user, not a '
            "group chat. Omit target to post here."
        )
        assert artifact is None
        post.assert_not_awaited()
        numbered.assert_not_awaited()
        assert gateway == []
