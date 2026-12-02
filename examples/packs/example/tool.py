"""AddReadingItem: the agent's one way to put a page on the user's reading list."""

from __future__ import annotations

from typing import Any

from langchain_core.tools import tool

from src.packs.example import reading_list

NAME = "AddReadingItem"


def make_add_reading_item(user_id: str | None) -> Any:
    """The tool for one build, writing to ``user_id``'s list."""

    @tool(NAME)
    async def add_reading_item(url: str, title: str) -> str:
        """Add a web page to the user's reading list.

        Use it when the user asks to save a page or read it later, not for pages
        you only cite in an answer.

        Args:
            url: The page's full address, starting with http:// or https://.
            title: A short title the user will recognise the page by.
        """
        if user_id is None:
            return "Not added: this conversation has no user to keep a reading list for."
        url, title = url.strip(), title.strip()
        if not url.startswith(("http://", "https://")):
            return f"Not added: {url!r} is not an http or https address."
        if not title:
            return "Not added: the title is empty."
        try:
            item = await reading_list.add_item(user_id, url, title)
        except (reading_list.StoreMissing, reading_list.StoreSlow) as e:
            return f"Not added: {e}."
        return f"Added {item.title!r} to the reading list."

    return add_reading_item
