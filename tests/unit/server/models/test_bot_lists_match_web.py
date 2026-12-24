"""The look parts and tones a bot can have are listed twice: the server's
literals refuse what the web's lists cannot offer, and the reverse. Read the
web's lists from their source so the two cannot drift."""

from __future__ import annotations

import re
import typing
from pathlib import Path

import pytest

from src.server.models import bot

WEB = Path(__file__).resolve().parents[4] / "web" / "src"
_CONST = re.compile(r"export const (\w+) = \[(.*?)\] as const;", re.S)


def _web_lists(path: Path) -> dict[str, list[str]]:
    raw = {name: body for name, body in _CONST.findall(path.read_text())}
    lists: dict[str, list[str]] = {}
    for name, body in raw.items():
        items: list[str] = []
        for spread, word in re.findall(r"\.\.\.(\w+)|'([^']+)'", body):
            items.extend(lists[spread] if spread else [word])
        lists[name] = items
    return lists


LOOK = _web_lists(WEB / "components" / "botCharacter" / "look.ts")
TYPES = _web_lists(WEB / "types" / "bots.ts")


@pytest.mark.parametrize(
    ("literal", "web"),
    [
        (bot.AvatarShape, LOOK["BOT_SHAPES"]),
        (bot.AvatarHue, LOOK["BOT_HUES"]),
        (bot.AvatarEyes, LOOK["BOT_EYES"]),
        (bot.AvatarAccessory, LOOK["BOT_ACCESSORIES"]),
        (bot.AvatarKit, LOOK["BOT_KITS"]),
        (bot.BotTone, TYPES["BOT_TONES"]),
    ],
)
def test_server_literals_match_the_web_lists(literal, web):
    assert list(typing.get_args(literal)) == web


def test_the_panda_kits_own_parts_match():
    assert list(bot.PANDA_ONLY_HUES) == LOOK["BOT_PANDA_HUES"]
    assert list(bot.PANDA_ONLY_ACCESSORIES) == LOOK["BOT_PANDA_ACCESSORIES"]
