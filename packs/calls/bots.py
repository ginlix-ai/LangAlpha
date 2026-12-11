"""Who joins a booked call and records it.

``MeetingBot`` is the seam. With ``RECALL_API_KEY`` set, a Recall.ai bot is
scheduled to join at the call's start; without one, booking still works, the
call sits on the calendar, and its transcript is added afterwards from the
app (paste or upload), which summarizes it the same way.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import Protocol

import httpx

logger = logging.getLogger(__name__)

BOT_NAME = os.getenv("CALLS_BOT_NAME", "Meeting Notes")


class BotRefused(RuntimeError):
    """The bot service would not schedule the call; the words say why."""


class MeetingBot(Protocol):
    #: Shown in the app: "joins automatically" or "add the transcript after".
    joins: bool

    async def schedule(self, *, meeting_url: str, starts_at: datetime, passcode: str | None) -> str | None:
        """Schedule a join; the bot's id, or None where no bot joins."""
        ...

    async def cancel(self, bot_id: str) -> None: ...


class NoBot:
    joins = False

    async def schedule(self, *, meeting_url: str, starts_at: datetime, passcode: str | None) -> str | None:
        return None

    async def cancel(self, bot_id: str) -> None:
        return None


class RecallBot:
    joins = True

    def __init__(self, api_key: str, region: str) -> None:
        self._base = f"https://{region}.recall.ai/api/v1"
        self._headers = {"Authorization": f"Token {api_key}", "Content-Type": "application/json"}

    async def schedule(self, *, meeting_url: str, starts_at: datetime, passcode: str | None) -> str | None:
        body = {
            "meeting_url": meeting_url,
            "bot_name": BOT_NAME,
            "join_at": starts_at.isoformat(),
            "recording_config": {"transcript": {"provider": {"meeting_captions": {}}}},
        }
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                response = await client.post(f"{self._base}/bot/", headers=self._headers, json=body)
        except httpx.HTTPError as e:
            raise BotRefused(f"the meeting bot service could not be reached ({type(e).__name__})") from e
        if response.status_code >= 400:
            logger.info("calls.bot.refused", extra={"status": response.status_code, "body": response.text[:300]})
            raise BotRefused(f"the meeting bot service refused the call ({response.status_code})")
        return str(response.json().get("id"))

    async def cancel(self, bot_id: str) -> None:
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.delete(f"{self._base}/bot/{bot_id}/", headers=self._headers)
        except httpx.HTTPError:
            logger.info("calls.bot.cancel_failed", extra={"bot_id": bot_id})


def bot() -> MeetingBot:
    key = os.getenv("RECALL_API_KEY")
    if key:
        return RecallBot(key, os.getenv("RECALL_REGION", "us-west-2"))
    return NoBot()
