"""Shared helpers for what reads and writes the agent long-term store for people.

memory.py (user/workspace memory) and workflows.py share the same BaseStore
wire protocol, auth + timeout story, and list-pagination shape. Anything that
isn't tied to a specific response model lives here so adding another tier in
the future doesn't fork the pattern.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Callable, Optional, TypeVar

from fastapi import HTTPException

from harness.agent.backends import (
    InvalidStoreKeyError,
    namespace_write_lock,
    validate_store_key,
    workspace_memory_namespace,
)

#: The most one stored text holds, as the agent's own writes are held to
#: (``langgraph_store.MAX_CONTENT_BYTES``).
MAX_TEXT_BYTES = 256 * 1024

# Matches the runtime-context baseline's per-aget budget. Utility store reads stay
# responsive even when the pool is slow.
STORE_OP_TIMEOUT_S = 2.0

# Caps a single list response so a runaway namespace can't pull unbounded rows
# back through the API. Increase per-router if a caller needs more.
MAX_LIST_LIMIT = 500


def require_store(store: Any) -> Any:
    """503 when the store isn't wired — local MemorySaver-mode dev or failed startup."""
    if store is None:
        raise HTTPException(
            status_code=503,
            detail="Long-term store is not configured on this server",
        )
    return store


def coerce_str(value: Any, default: str = "") -> str:
    return value if isinstance(value, str) else default


def stored_text(value: Any) -> str:
    """The text a store item holds, whose oldest ones keep it as lines."""
    raw = value.get("content") if isinstance(value, dict) else None
    return "\n".join(raw) if isinstance(raw, list) else coerce_str(raw)


def validate_key(key: str) -> None:
    """Raise HTTP 400 with the backend's rule text when a key fails the path-safe rules."""
    try:
        validate_store_key(key)
    except InvalidStoreKeyError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid key: {exc}") from exc


async def asearch(
    store: Any, namespace: tuple[str, ...], *, limit: int, offset: int
) -> list[Any]:
    """``store.asearch`` with a bounded timeout. 504 if the store is slow.

    Note on prefix semantics: ``AsyncPostgresStore`` does *string* prefix
    matching on ``".".join(namespace)``, so an exactly-equal tuple is not
    enough — sibling tiers must avoid being string prefixes of each other.
    See ``langgraph.store.postgres.base._namespace_to_text``.
    """
    try:
        return await asyncio.wait_for(
            store.asearch(namespace, limit=limit, offset=offset),
            timeout=STORE_OP_TIMEOUT_S,
        )
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail="Long-term store timed out. Retry shortly.",
        ) from exc


async def aget(store: Any, namespace: tuple[str, ...], key: str) -> Any:
    """store.aget with a bounded timeout. 504 if the store is slow."""
    try:
        return await asyncio.wait_for(
            store.aget(namespace, key),
            timeout=STORE_OP_TIMEOUT_S,
        )
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail="Long-term store timed out. Retry shortly.",
        ) from exc


async def aput(
    store: Any, namespace: tuple[str, ...], key: str, value: Any
) -> None:
    """store.aput with a bounded timeout. 504 if the store is slow."""
    try:
        await asyncio.wait_for(
            store.aput(namespace, key, value),
            timeout=STORE_OP_TIMEOUT_S,
        )
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail="Long-term store timed out. Retry shortly.",
        ) from exc


async def adelete(store: Any, namespace: tuple[str, ...], key: str) -> None:
    """store.adelete with a bounded timeout. 504 if the store is slow."""
    try:
        await asyncio.wait_for(
            store.adelete(namespace, key),
            timeout=STORE_OP_TIMEOUT_S,
        )
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail="Long-term store timed out. Retry shortly.",
        ) from exc


def text_value(content: str, was: Any = None) -> dict[str, Any]:
    """A text file's row as the agent's own writes store one, over ``was``,
    the row it replaces."""
    now = datetime.now(UTC).isoformat()
    created = was.get("created_at") if isinstance(was, dict) else None
    return {
        "content": content,
        "encoding": "utf-8",
        "created_at": created if isinstance(created, str) else now,
        "modified_at": now,
    }


@asynccontextmanager
async def write_lock(store: Any, namespace: tuple[str, ...]) -> AsyncIterator[None]:
    """The lock the agent's own saves take too, so the two doors serialize
    across workers; a wait past its limit answers as the store's own timeouts
    do."""
    try:
        async with namespace_write_lock(store, namespace):
            yield
    except TimeoutError as exc:
        raise HTTPException(
            status_code=504, detail="Long-term store timed out. Retry shortly."
        ) from exc


async def write_text(
    store: Any,
    namespace: tuple[str, ...],
    key: str,
    content: str,
    *,
    check: Callable[[Optional[str]], None],
    after: Callable[[], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    """Replace the text file ``key`` with ``content`` as the agent's own
    writes store one, under the namespace's write lock so no write of the
    agent's lands between the read and the put; the stored value. ``check``
    is given when the file last changed (None for no file) and refuses the
    write by raising, so a copy read before that replaces nothing. ``after``
    runs once it is stored, under the same lock. 413 past
    ``MAX_TEXT_BYTES``, 400 for a NUL, 504 when the store or its lock is
    slow."""
    if len(content.encode("utf-8")) > MAX_TEXT_BYTES:
        raise HTTPException(
            status_code=413, detail=f"Text can be at most {MAX_TEXT_BYTES} bytes."
        )
    if "\x00" in content:
        raise HTTPException(status_code=400, detail="Text cannot hold a NUL character.")
    async with write_lock(store, namespace):
        existing = await aget(store, namespace, key)
        was = existing.value if existing is not None else None
        check(coerce_str(was.get("modified_at")) or None if isinstance(was, dict) else None)
        value = text_value(content, was)
        await aput(store, namespace, key, value)
        if after is not None:
            await after()
    return value


def workspace_memory(owner_id: str, workspace_id: str) -> tuple[str, ...]:
    """The namespace of a workspace's memory tier, its owner's: a shared
    one's holder, never a member."""
    return workspace_memory_namespace(owner_id, workspace_id)


E = TypeVar("E")


async def paginate_namespace(
    store: Any,
    namespace: tuple[str, ...],
    value_to_entry: Callable[[str, Any], E],
    *,
    max_list_limit: int = MAX_LIST_LIMIT,
    page: int = 100,
) -> tuple[list[E], bool]:
    """Page through a namespace, mapping each store item to an entry.

    Returns (entries, truncated) where truncated indicates the namespace had
    more than ``max_list_limit`` items. Callers supply ``value_to_entry`` so
    each router can shape its own response rows independently.
    """
    entries: list[E] = []
    offset = 0
    while len(entries) < max_list_limit:
        results = await asearch(store, namespace, limit=page, offset=offset)
        if not results:
            break
        for item in results:
            entries.append(value_to_entry(item.key, item.value))
        if len(results) < page:
            break
        offset += page
    truncated = False
    if len(entries) >= max_list_limit:
        extra = await asearch(store, namespace, limit=1, offset=max_list_limit)
        truncated = bool(extra)
    return entries[:max_list_limit], truncated
