"""The reading list's rows, kept in the server's LangGraph store.

The store the server already holds needs no table and no migration, which
suits a sample. Its routes, its tool and its profile file all come through
here, so an add or a delete from either tells the user's open tabs the same
way.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from harness.agent.wire import store_label
from src.server.pack_api.feed import publish_pack_event
from src.server.pack_api.runtime import long_term_store

#: The most a list reads back, and how long a store call may take, as the
#: base's store routes bound theirs (``src/server/app/_store_helpers.py``).
MAX_ITEMS = 500
TIMEOUT_S = 2.0

#: The most items a list holds; an add past it is refused.
LIMIT = 50

#: The pack's name, the namespace of its events and refusal codes.
PACK = "example"

#: The event the user's open tabs get on an add or a delete, as
#: ``example.reading_list_changed``.
CHANGED_EVENT = "reading_list_changed"


class ListFull(RuntimeError):
    """The list already holds ``LIMIT`` items."""


class NotAddable(ValueError):
    """The page cannot go on the list as given; the words say why."""


class StoreMissing(RuntimeError):
    """The server runs with no long-term store, so there is no list."""


class StoreSlow(RuntimeError):
    """The store did not answer within ``TIMEOUT_S``: a slow store fails the
    call rather than holding it."""


@dataclass(frozen=True)
class ReadingItem:
    id: str
    url: str
    title: str
    #: ISO 8601, in UTC.
    added_at: str


@dataclass(frozen=True)
class AddedIn:
    """The turn a page was put on the list in, which only the server knows
    (``pack._turn_inputs``). The tool keeps it with the row, so the page can
    be traced back to the conversation that saved it."""

    thread_id: str
    turn_index: int


def namespace(user_id: str) -> tuple[str, ...]:
    # The last label keeps one user's prefix from matching another's, since
    # the Postgres store matches a namespace as a string prefix.
    return ("example", store_label(user_id), "reading_list")


def _store() -> Any:
    store = long_term_store()
    if store is None:
        raise StoreMissing("this server has no long-term store for the reading list")
    return store


async def _bounded[T](call: Awaitable[T]) -> T:
    try:
        return await asyncio.wait_for(call, TIMEOUT_S)
    except TimeoutError as e:
        raise StoreSlow("the store did not answer in time") from e


def _item(key: str, value: Any) -> ReadingItem | None:
    if not isinstance(value, dict):
        return None
    url, title, added_at = value.get("url"), value.get("title"), value.get("added_at")
    if not all(isinstance(v, str) for v in (url, title, added_at)):
        return None
    return ReadingItem(id=key, url=url, title=title, added_at=added_at)


def is_item_id(value: str) -> bool:
    """Whether ``value`` is an id ``add_item`` could have made."""
    return re.fullmatch(r"[0-9a-f]{32}", value) is not None


async def add_item(
    user_id: str, url: str, title: str, *, added_in: AddedIn | None = None
) -> ReadingItem:
    """Put a page on the list, with the turn it was added in where there is
    one. Raises ``NotAddable`` for a page that is not
    an http or https address or has no title, and ``ListFull`` at ``LIMIT``.

    Two adds at once can each read the list one short of the limit and both
    land, which a sample's list can bear. A pack whose limit matters makes the
    count and the write one step: a conditional insert into its own table, or
    both under a lock from ``pack_api.cache``.
    """
    url, title = url.strip(), title.strip()
    if not url.startswith(("http://", "https://")):
        raise NotAddable(f"{url!r} is not an http or https address")
    if not title:
        raise NotAddable("the title is empty")
    if len(await list_items(user_id)) >= LIMIT:
        raise ListFull(f"the reading list already holds {LIMIT} items")
    item = ReadingItem(
        id=uuid.uuid4().hex,
        url=url,
        title=title,
        added_at=datetime.now(UTC).isoformat(),
    )
    value: dict[str, Any] = {k: v for k, v in asdict(item).items() if k != "id"}
    if added_in is not None:
        value["added_in"] = asdict(added_in)
    await _bounded(_store().aput(namespace(user_id), item.id, value))
    await publish_pack_event(user_id, PACK, CHANGED_EVENT, change="added", item_id=item.id)
    return item


async def list_items(user_id: str) -> list[ReadingItem]:
    """The user's list, newest first."""
    found = await _bounded(_store().asearch(namespace(user_id), limit=MAX_ITEMS))
    items = [item for row in found if (item := _item(row.key, row.value)) is not None]
    return sorted(items, key=lambda item: item.added_at, reverse=True)


async def row(user_id: str, item_id: str) -> dict[str, Any] | None:
    """An item as it is stored, with what ``_item`` leaves out."""
    found = await _bounded(_store().aget(namespace(user_id), item_id))
    return found.value if found is not None else None


async def set_note(user_id: str, item_id: str, note: dict[str, Any]) -> bool:
    """Keep ``note``, which names a file's copy (``notes.py``), on the item;
    whether there still was one. Like ``add_item``, it reads and then writes:
    a delete that lands in between is undone."""
    value = await row(user_id, item_id)
    if value is None:
        return False
    await _bounded(_store().aput(namespace(user_id), item_id, {**value, "note": note}))
    return True


async def delete_item(user_id: str, item_id: str) -> bool:
    """Whether there was such an item to delete."""
    store = _store()
    if await _bounded(store.aget(namespace(user_id), item_id)) is None:
        return False
    await _bounded(store.adelete(namespace(user_id), item_id))
    await publish_pack_event(user_id, PACK, CHANGED_EVENT, change="deleted", item_id=item_id)
    return True
