"""send_message in a bot's own conversation, for a bot that answers in
messages: the message is the call, so posting one needs no gateway, and with
a gateway the same tool still reaches a chat app when given a target."""

import httpx
import pytest
from langchain_core.messages import ToolMessage

from src.config import env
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
    tools, _ = build_conversation_tools(role, apps=apps)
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
    def test_with_no_gateway_it_posts_here_and_takes_only_text(self, no_gateway, role):
        tools = _tools(role)
        assert list(tools) == ["send_message"]
        send = tools["send_message"]
        assert send.description == CONVERSATION_DESCRIPTION
        assert set(send.tool_call_schema.model_json_schema()["properties"]) == {"text"}

    @pytest.mark.parametrize(
        ("role", "props"),
        [
            ("analyst", {"text", "files", "target", "new_thread"}),
            ("chief_of_staff", {"text", "files", "workspace_id", "target", "new_thread"}),
        ],
    )
    def test_with_a_gateway_a_target_sends_to_an_app(self, gateway, role, props):
        tools = _tools(role)
        assert list(tools) == ["send_message", "list_message_targets"]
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
            (True, True, ("list_message_targets",)),
        ],
    )
    def test_only_a_send_that_attaches_files_needs_a_computer(
        self, monkeypatch, gw, apps, free
    ):
        monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", GATEWAY if gw else "")
        monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-token")
        assert build_conversation_tools("analyst", apps=apps)[1] == free

    def test_outside_a_bots_conversation_nothing_changes(self, no_gateway):
        assert build_messaging_tools("analyst") == []


class TestPostingHere:
    @pytest.mark.asyncio
    async def test_a_message_is_sent_and_marked_with_no_request(self, gateway):
        result = await _invoke(_tools()["send_message"], {"text": "On it."})

        assert result.content == "status: sent\nto: this conversation"
        assert result.artifact == {"type": CONVERSATION_MESSAGE}
        assert gateway == []

    @pytest.mark.asyncio
    async def test_with_no_gateway_too(self, no_gateway):
        result = await _invoke(_tools()["send_message"], {"text": "Done: see margins.md."})
        assert result.artifact == {"type": CONVERSATION_MESSAGE}

    @pytest.mark.parametrize(
        ("text", "files", "says"),
        [
            ("", None, "Nothing to send: pass the message as text."),
            ("  \n", None, "Nothing to send"),
            ("x" * (messaging.MAX_TEXT_CHARS + 1), None, "Split it across messages."),
            ("See attached.", ["report.md"], "carries text only, so nothing was sent"),
        ],
    )
    def test_a_refused_message_is_not_marked_posted(self, text, files, says):
        content, artifact = post_here(text, files)
        assert content.startswith("status: failed")
        assert says in content
        assert artifact is None

    @pytest.mark.asyncio
    async def test_a_target_goes_to_the_gateway(self, gateway):
        result = await _invoke(
            _tools()["send_message"], {"text": "Hi there", "target": "discord"}
        )

        (request,) = gateway
        assert request.url.path == "/api/prefix/agent/send"
        assert result.artifact is None or result.artifact.get("type") != CONVERSATION_MESSAGE

    @pytest.mark.asyncio
    async def test_the_listing_says_how_to_post_here(self, gateway):
        result = await _invoke(_tools()["list_message_targets"], {})
        assert "This conversation: omit target to post here." in result.content
        assert "every send needs a target" not in result.content
