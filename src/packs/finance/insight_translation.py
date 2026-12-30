"""A scheduled market brief in the languages its readers use.

One row serves every reader, so its text is translated once, after the brief
is published, and each reader gets the version for their language. Only text is
translated: links and trends are read from the brief itself.
"""

import asyncio
import json
import logging
from collections.abc import Sequence
from typing import Any

from src.packs.finance.database import market_insight as insight_db
from src.server.pack_api.runtime import llm_service

logger = logging.getLogger(__name__)

TIMEOUT_SECONDS = 180

_PROMPT = (
    "Translate every value of the JSON object in the user's message into {locale}. "
    "The values are the text of one market brief, for readers who follow the "
    "markets. Keep every fact, figure, date and ticker. Name companies, people and "
    "indices as the financial press in that language does, and keep the original "
    "name where it has none.\n\n"
    "Reply with only a JSON object of the same keys."
)


def _texts(brief: dict[str, Any]) -> dict[str, str]:
    """The brief's text, each piece under a key that says where it belongs."""
    texts = {"headline": brief["headline"], "summary": brief["summary"]}
    for i, story in enumerate(brief["news_items"], 1):
        texts[f"story_{i}_title"] = story["title"]
        texts[f"story_{i}_body"] = story["body"]
    for i, topic in enumerate(brief["topics"], 1):
        texts[f"topic_{i}"] = topic["text"]
    return texts


async def _translate(brief: dict[str, Any], locale: str, user_id: str | None) -> dict[str, Any]:
    service = llm_service()
    if service is None:
        raise RuntimeError("No LLM service in this process")
    source = _texts(brief)
    # No ``response_schema``: a model without native structured output is asked
    # again for each reply that fails to parse, and the brief stands without this.
    reply = await service.complete(
        user_id=user_id,
        system_prompt=_PROMPT.format(locale=locale),
        user_prompt=json.dumps(source, ensure_ascii=False),
        slot="background",
        reasoning_effort="low",
    )
    texts = json.loads(reply[reply.find("{") : reply.rfind("}") + 1])
    if texts.keys() != source.keys():
        raise ValueError(f"The reply's keys differ: {sorted(texts.keys() ^ source.keys())}")
    if not all(isinstance(text, str) and text.strip() for text in texts.values()):
        raise ValueError("The reply leaves a text out")
    return {
        "headline": texts["headline"],
        "summary": texts["summary"],
        "news_items": [
            {"title": texts[f"story_{i}_title"], "body": texts[f"story_{i}_body"]}
            for i in range(1, len(brief["news_items"]) + 1)
        ],
        "topics": [texts[f"topic_{i}"] for i in range(1, len(brief["topics"]) + 1)],
    }


async def add_translations(
    insight_id: str, brief: dict[str, Any], locales: Sequence[str], *, user_id: str | None
) -> None:
    """Translate a published brief into each of ``locales`` and keep the text on
    its row. One that fails is logged and its readers get the brief as written."""

    async def add(locale: str) -> None:
        try:
            # The save too: the schedule waits on this before its next brief.
            async with asyncio.timeout(TIMEOUT_SECONDS):
                text = await _translate(brief, locale, user_id)
                await insight_db.save_translation(insight_id, locale, text)
            logger.info(f"[MARKET_INSIGHT] Translated {insight_id} into {locale}")
        except Exception as e:
            logger.warning(
                f"[MARKET_INSIGHT] Could not translate {insight_id} into {locale}: {e!r}"
            )

    await asyncio.gather(*(add(locale) for locale in locales))


def in_language(row: dict[str, Any], locale: str | None) -> dict[str, Any]:
    """``row`` with its text in ``locale``, or as written where it has no
    translation for it. Another region of the language counts (zh for zh-CN)."""
    translations = row.get("translations") or {}
    if not locale or not translations:
        return row
    by_tag = {tag.lower(): text for tag, text in translations.items()}
    wanted = locale.lower()
    text = by_tag.get(wanted) or next(
        (t for tag, t in by_tag.items() if tag.split("-")[0] == wanted.split("-")[0]), None
    )
    if text is None:
        return row
    shown = {**row, "headline": text["headline"], "summary": text["summary"]}
    if row.get("topics"):
        shown["topics"] = [
            {**topic, "text": word} for topic, word in zip(row["topics"], text["topics"], strict=True)
        ]
    if row.get("content"):
        shown["content"] = [
            {**item, **story} for item, story in zip(row["content"], text["news_items"], strict=True)
        ]
    return shown
