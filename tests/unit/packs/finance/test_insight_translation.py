"""A scheduled brief's translations: what is kept, and what each reader gets."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.packs.finance import insight_translation
from src.packs.finance.insight_translation import add_translations, in_language

BRIEF = {
    "headline": "Chips fall",
    "summary": "Stocks slipped.",
    "news_items": [
        {"title": "Nvidia drops", "body": "Down 3%.", "url": "https://example.com/a"},
        {"title": "Oil slips", "body": "Down 1%.", "url": None},
    ],
    "topics": [{"text": "Chips", "trend": "down"}, {"text": "Oil", "trend": "neutral"}],
}
CHINESE = {
    "headline": "芯片股下跌",
    "summary": "股市走低。",
    "news_items": [
        {"title": "英伟达下跌", "body": "跌3%。"},
        {"title": "油价走低", "body": "跌1%。"},
    ],
    "topics": ["芯片", "原油"],
}


REPLY = {
    "headline": "芯片股下跌",
    "summary": "股市走低。",
    "story_1_title": "英伟达下跌",
    "story_1_body": "跌3%。",
    "story_2_title": "油价走低",
    "story_2_body": "跌1%。",
    "topic_1": "芯片",
    "topic_2": "原油",
}


async def _saved(reply: str) -> AsyncMock:
    service = MagicMock(complete=AsyncMock(return_value=reply))
    with (
        patch.object(insight_translation, "llm_service", return_value=service),
        patch.object(insight_translation.insight_db, "save_translation", AsyncMock()) as save,
    ):
        await add_translations("ins-1", BRIEF, ["zh-CN"], user_id=None)
    return save


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [REPLY, dict(reversed(REPLY.items()))], ids=["in-order", "reordered"])
async def test_each_text_is_kept_where_it_belongs(reply):
    save = await _saved(f"```json\n{json.dumps(reply, ensure_ascii=False)}\n```")
    save.assert_awaited_once_with("ins-1", "zh-CN", CHINESE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        "I cannot help with that.",
        json.dumps({k: v for k, v in REPLY.items() if k != "story_2_body"}),
        json.dumps({**REPLY, "topic_3": "黄金"}),
        json.dumps({**REPLY, "headline": " "}),
    ],
)
async def test_a_reply_that_does_not_line_up_is_dropped(reply):
    save = await _saved(reply)
    save.assert_not_awaited()


ROW = {
    "headline": BRIEF["headline"],
    "summary": BRIEF["summary"],
    "content": BRIEF["news_items"],
    "topics": BRIEF["topics"],
    "translations": {"zh-CN": CHINESE},
}


@pytest.mark.parametrize("locale", ["zh-CN", "zh-cn", "zh", "zh-TW"])
def test_a_reader_gets_their_language_with_the_briefs_own_links_and_trends(locale):
    shown = in_language(ROW, locale)
    assert (shown["headline"], shown["summary"]) == ("芯片股下跌", "股市走低。")
    assert shown["content"][0] == {
        "title": "英伟达下跌", "body": "跌3%。", "url": "https://example.com/a",
    }
    assert shown["topics"] == [
        {"text": "芯片", "trend": "down"}, {"text": "原油", "trend": "neutral"},
    ]


@pytest.mark.parametrize("locale", ["en-US", "fr-FR", None])
def test_any_other_reader_gets_the_brief_as_written(locale):
    assert in_language(ROW, locale) is ROW


def test_a_card_row_carries_no_stories():
    card = {k: v for k, v in ROW.items() if k != "content"}
    assert "content" not in in_language(card, "zh-CN")
