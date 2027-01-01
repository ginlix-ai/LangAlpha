"""What an order or a plan rests on: the argument the agent sends it in, and
which of it can be kept."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from src.packs.finance import order_rationale
from src.packs.finance.order_rationale import Kept, Refused, SentRationale
from src.server.models.orders import OrderRationale
from src.server.pack_api import files as seam
from src.server.services.file_copies import DriveVersion, FileCopy, NotRead, ReadFile

pytestmark = pytest.mark.pack("finance")

PLAN = "11111111-1111-4111-8111-111111111111"


def _tool(schema: Any) -> Any:
    return SimpleNamespace(name="mcp__moomoo__place", args_schema=schema)


def test_the_argument_joins_the_brokerages_own_and_is_not_required():
    schema = {"type": "object", "properties": {"qty": {"type": "number"}}, "required": ["qty"]}
    tool = _tool(schema)
    order_rationale.offer(tool, "place")
    assert list(tool.args_schema["properties"]) == ["qty", "order_rationale"]
    assert tool.args_schema["required"] == ["qty"]
    # The connection's stored schema is shared across turns.
    assert list(schema["properties"]) == ["qty"]


def test_with_nowhere_to_keep_files_none_are_asked_for(monkeypatch):
    monkeypatch.setattr(seam, "keeps_files", lambda: False)
    tool = _tool({"type": "object", "properties": {}})
    order_rationale.offer(tool, "place")
    assert list(tool.args_schema["properties"]["order_rationale"]["properties"]) == ["reason", "plan_id"]


@pytest.mark.parametrize("action", ["cancel", "unstage", "cancel_exercise", "confirm"])
def test_a_call_that_rests_on_nothing_of_its_own_is_offered_none(action):
    tool = _tool({"type": "object", "properties": {}})
    order_rationale.offer(tool, action)
    assert tool.args_schema["properties"] == {}


def test_a_bare_sentence_is_the_reason():
    assert order_rationale.parse(" Trim. ") == SentRationale(reason="Trim.")
    assert order_rationale.parse(None) == SentRationale()


@pytest.mark.parametrize("reason", ["", "  ", "\x00", "\u200b", "...", "\n-\n"])
def test_a_reason_with_nothing_to_read_is_none(reason):
    assert order_rationale.parse({"reason": reason}).reason is None


@pytest.mark.parametrize("reason", ["Trim.", "財報前減倉", "سبب", "5%"])
def test_a_reason_reads_in_any_language(reason):
    assert order_rationale.parse({"reason": reason}).reason == reason


@pytest.mark.parametrize(
    ("sent", "named"),
    [
        ({"why": "x"}, "order_rationale.why"),
        ({"reason": "x" * (order_rationale.REASON_MAX + 1)}, "order_rationale.reason"),
        ({"files": ["a"] * (order_rationale.FILES_MAX + 1)}, "order_rationale.files"),
        ([1], "order_rationale"),
    ],
)
def test_a_rationale_that_does_not_read_names_what_is_wrong(sent, named):
    with pytest.raises(Refused, match=named):
        order_rationale.parse(sent)


@pytest.fixture
def store(monkeypatch):
    kept: dict[str, bytes] = {}

    async def keep_file(pack, user_id, content, mime_type):
        assert (pack, user_id) == ("finance", "u1")
        kept[f"sha-{content.decode()}"] = content
        return f"sha-{content.decode()}"

    monkeypatch.setattr(seam, "keep_file", keep_file)
    monkeypatch.setattr(seam, "keeps_files", lambda: True)
    monkeypatch.setattr(
        seam, "copies_for",
        AsyncMock(return_value=[
            FileCopy(
                ReadFile("Apple.md", "Apple.md", "text/markdown", b"v3"), False,
                DriveVersion("s1", "personal", "e1", 3, True),
            ),
            FileCopy(ReadFile("out/m.xlsx", "m.xlsx", "application/x", b"model"), True),
        ]),
    )
    return kept


@pytest.mark.asyncio
async def test_each_file_is_kept_with_where_it_came_from(store):
    files = await order_rationale.keep_files("u1", "w1", ["a", "b", "a"])

    # Named twice, copied once.
    assert seam.copies_for.await_args.args == ("u1", "w1", ["a", "b"])
    assert store == {"sha-v3": b"v3", "sha-model": b"model"}
    memo, model = files
    assert memo["source"] == "drive" and memo["shared"] is False
    assert (memo["folder"], memo["entry_id"], memo["seq"], memo["memo"]) == ("personal", "e1", 3, True)
    assert model["source"] == "workspace" and model["workspace_id"] == "w1" and model["shared"]
    # What is stored is what the API reads.
    assert OrderRationale.model_validate({"files": files}).files[0].saved_at <= datetime.now(UTC)


@pytest.mark.asyncio
async def test_a_turn_in_homes_stand_in_reads_its_files_there(store):
    """The stand-in's files go back to Home, where the order's links look."""
    _, model = await order_rationale.keep_files("u1", "home", ["a", "b"], runs_in="stand-in")
    assert seam.copies_for.await_args.args[1] == "stand-in"
    assert model["workspace_id"] == "home"


@pytest.mark.asyncio
async def test_with_no_file_storage_the_agent_is_told_to_say_it_instead(store, monkeypatch):
    monkeypatch.setattr(seam, "keeps_files", lambda: False)
    with pytest.raises(Refused, match="cannot be attached here"):
        await order_rationale.keep_files("u1", "w1", ["a"])
    assert await order_rationale.keep_files("u1", "w1", []) == []
    seam.copies_for.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("why", "said"), [("missing", "no such file"), ("too_large", "20 MB"), ("unavailable", "just now")]
)
async def test_a_file_that_cannot_be_kept_is_named(store, monkeypatch, why, said):
    monkeypatch.setattr(seam, "copies_for", AsyncMock(side_effect=NotRead("gone.md", why)))
    with pytest.raises(Refused, match=f"gone.md was not attached: .*{said}"):
        await order_rationale.keep_files("u1", "w1", ["gone.md"])


def _plan_row(status: str) -> dict[str, Any]:
    terms = {"max_quantity": "100"}
    return {
        "plan_id": PLAN, "name": "Build Apple", "reason": "Services.", "status": status,
        "terms": terms, "proposed_terms": terms, "files": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["active", "paused", "stopped"])
async def test_an_order_keeps_the_plan_it_follows_as_it_stood(monkeypatch, status):
    monkeypatch.setattr(order_rationale, "get_plan", AsyncMock(return_value=_plan_row(status)))
    kept = await order_rationale.keep(SentRationale(plan_id=PLAN), user_id="u1", workspace_id="w1")
    assert kept.to_json() == {
        "plan": {"plan_id": PLAN, "name": "Build Apple", "reason": "Services.", "edited": False, "files": []}
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("row", [None, _plan_row("proposed"), _plan_row("rejected"), _plan_row("refused")])
async def test_a_plan_the_user_never_approved_cannot_be_followed(monkeypatch, row):
    monkeypatch.setattr(order_rationale, "get_plan", AsyncMock(return_value=row))
    with pytest.raises(Refused, match="no trading plan the user approved"):
        await order_rationale.keep(SentRationale(plan_id=PLAN), user_id="u1", workspace_id="w1")


@pytest.mark.asyncio
async def test_a_plans_name_in_place_of_its_id_is_told_where_ids_are(monkeypatch):
    monkeypatch.setattr(order_rationale, "get_plan", AsyncMock(side_effect=AssertionError))
    with pytest.raises(Refused, match="la trading-plans list"):
        await order_rationale.keep(SentRationale(plan_id="Build Apple"), user_id="u1", workspace_id="w1")


def test_a_plans_words_name_neither_account_it_was_asked_or_approved_for():
    row = _plan_row("active") | {
        "reason": "In 12345678, not 87654321.",
        "terms": {"account": "87654321"}, "proposed_terms": {"account": "12345678"},
    }
    assert order_rationale.of_plan(row)["reason"] == "In ending 5678, not ending 4321."


def test_an_order_that_rests_on_nothing_keeps_nothing():
    assert Kept().to_json() is None
