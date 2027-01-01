"""Which steers came through a chat gateway.

A gateway resubmits what its run missed itself, so its steers are returned on
a stop; a steer from a surface langalpha draws becomes the next turn. Web and
MarketView sends carry ``platform`` too, so "platform set" is not the test.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.handlers.chat.steering import is_chat_app, steer_payload, steer_subagent


@pytest.mark.parametrize(
    "platform, chat_app",
    [
        ("web", False),
        ("market_view:AAPL", False),
        ("telegram", True),
        ("slack", True),
        (None, False),
        ("", False),
    ],
)
def test_only_a_gateway_surface_is_a_chat_app(platform, chat_app):
    assert is_chat_app(platform) is chat_app


@pytest.mark.parametrize(
    "platform, chat_app",
    [("web", False), ("market_view:AAPL", False), ("telegram", True), (None, False)],
)
def test_the_payload_stamps_chat_app_from_its_platform(platform, chat_app):
    payload = steer_payload("also cover bonds", "u-1", platform=platform)

    assert payload["chat_app"] is chat_app
    assert payload["platform"] == (platform or None)


def test_the_payload_keeps_the_device_it_was_sent_from():
    assert steer_payload("also cover bonds", "u-1", device="phone")["device"] == "phone"
    assert "device" not in steer_payload("also cover bonds", "u-1")


# -- opening_message_ref ---------------------------------------------------------


class TestOpeningMessageRef:
    """The id of the message that opened a turn, which only a message its
    user wrote has, in a bot's own chat (``services/bots/own_chat.py``)."""

    @staticmethod
    def _request(**overrides):
        from types import SimpleNamespace

        fields = {
            "query_type": None, "platform": "web", "hitl_response": None,
            "request_key": "rk-1", "artifact_comments": None, "steer_job_id": None,
            "origin": None,
        }
        return SimpleNamespace(**{**fields, **overrides})

    async def _ref(
        self, request, *, origin=None, chat="own", again=False, numbered="ada-1#4",
        text="how did TSMC guide?",
    ):
        from unittest.mock import AsyncMock, patch

        from src.server.contracts.message_refs import OwnChat
        from src.server.handlers.chat.steering import opening_message_ref

        own = OwnChat("t-1", "ada-1", 2) if chat == "own" else None
        opening = AsyncMock(return_value=numbered)
        opener = AsyncMock(return_value=numbered)
        with (
            patch("src.server.services.report_back.steer.number_opening", opening),
            patch("src.server.services.bots.own_chat.opener_ref", opener),
        ):
            request.origin = origin
            ref = await opening_message_ref(request, own, "run-9", text, ["a.pdf"], again=again)
        return ref, opening, opener

    @pytest.mark.asyncio
    async def test_a_message_the_user_wrote_gets_its_id_by_its_send(self):
        from src.server.database.bot_chat_messages import Message

        ref, opening, opener = await self._ref(self._request())
        assert ref == "ada-1#4"
        (chat, run_id, message), _ = opening.await_args
        assert (chat.thread_id, run_id) == ("t-1", "run-9")
        # An opener: found by its send's key, and held by no request key.
        assert message == Message("send:rk-1", "opener", "how did TSMC guide?")
        opener.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_send_with_no_key_is_this_runs_alone(self):
        _, opening, _ = await self._ref(self._request(request_key=None))
        assert opening.await_args.args[2].source_key == "send:run-9"

    @pytest.mark.asyncio
    async def test_a_turn_a_steer_opens_is_keyed_as_the_steer_was(self):
        """A steer no turn read becomes a turn of its own: its opener meets
        the row a turn that held the steer gave it, so it keeps one number."""
        from src.server.database.bot_chat_messages import steer_key

        _, opening, _ = await self._ref(self._request(steer_job_id="j-7"))
        message = opening.await_args.args[2]
        assert (message.source_key, message.kind, message.request_key) == (
            steer_key("j-7"), "opener", None,
        )

    @pytest.mark.asyncio
    async def test_a_message_of_files_alone_is_named_by_its_files(self):
        _, opening, _ = await self._ref(self._request(), text="")
        assert opening.await_args.args[2].text == "a.pdf"

    @pytest.mark.asyncio
    async def test_a_send_with_file_comments_keeps_the_note_not_the_agents_block(self):
        from src.server.models.chat import ShownSend

        shown = ShownSend.model_validate(
            {"note": "why this?", "reading": "chat", "comments": []}
        )
        _, opening, _ = await self._ref(
            self._request(artifact_comments=shown),
            text="<file-comments>...</file-comments>\nwhy this?",
        )
        assert opening.await_args.args[2].text == "why this?"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("query_type", [None, "regenerate"])
    async def test_a_turn_run_over_finds_the_id_its_message_had(self, query_type):
        """A regenerate or retry carries no message of its own: the number
        is read for the turn, and nothing is numbered afresh."""
        ref, opening, opener = await self._ref(self._request(query_type=query_type), again=True)
        assert ref == "ada-1#4"
        assert opener.await_args.args[0].turn_index == 2
        opening.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("query_type", ["system", "market_target", "wakeup"])
    async def test_a_turn_the_server_posted_has_no_id(self, query_type):
        ref, opening, opener = await self._ref(self._request(query_type=query_type, platform=None))
        assert ref is None
        opening.assert_not_awaited()
        opener.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["automation", "agent"])
    async def test_a_turn_an_automation_or_an_agent_sent_has_no_id(self, kind):
        from harness.agent.wire import TurnOrigin

        ref, opening, _ = await self._ref(self._request(), origin=TurnOrigin(kind, agent="x"))
        assert ref is None
        opening.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_answer_to_a_pause_has_no_id(self):
        ref, opening, opener = await self._ref(
            self._request(hitl_response={"i-1": {"decisions": []}}), again=True
        )
        assert ref is None
        opening.assert_not_awaited()
        opener.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_outside_a_bots_own_chat_nothing_is_numbered(self):
        ref, opening, opener = await self._ref(self._request(), chat=None)
        assert ref is None
        opening.assert_not_awaited()
        opener.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("again", [False, True])
    async def test_a_message_that_could_not_be_numbered_opens_the_turn_without_an_id(self, again):
        ref, _, _ = await self._ref(self._request(), numbered=None, again=again)
        assert ref is None


@pytest.mark.asyncio
async def test_a_failed_task_steer_is_answered_without_its_text():
    failure = ConnectionError("no route to redis://u:hunter2@cache.test/0")
    with (
        patch(
            "src.server.services.report_back.task_steer.live_task_run",
            AsyncMock(side_effect=failure),
        ),
        pytest.raises(HTTPException) as caught,
    ):
        await steer_subagent("t-1", "abc", "hello", "u-1")

    assert (caught.value.status_code, caught.value.detail) == (500, "Failed to steer subagent")
