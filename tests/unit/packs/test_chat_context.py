"""What the running packs read off a chat request: merged in pack order, only
under the keys each names, and refused when two packs name one key."""

from __future__ import annotations

import logging

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.handlers.chat import pack_context
from src.server.handlers.chat.pack_context import ChatTurnContext
from src.server.models.chat import ChatRequest

SELECTION = {
    "type": "chart_selection", "symbol": "NVDA", "timeframe": "1day",
    "selection_type": "price_level", "price_low": 100, "price_high": 100,
}
VIEW = {
    "symbol": "NVDA", "timeframe": "1day", "theme": "dark", "from": "2026-01-02",
    "to": "2026-10-30", "width": 1200, "height": 600,
}


def _request(**fields) -> ChatRequest:
    return ChatRequest(workspace_id="ws-1", messages=[{"role": "user", "content": "hi"}], **fields)


def _pack(name, context, keys=()):
    return Pack(name=name, server=ServerPart(chat_context=lambda request: context, chat_context_keys=keys))


def test_the_running_packs_are_merged_in_pack_order(deploy):
    deploy(
        "tides",
        "quiet",
        "moons",
        on_disk=[
            _pack("tides", ChatTurnContext(metadata={"tide": 1}, reminder="<t/>", job_env={"TIDE": "1"}), ("tide", "TIDE")),
            _pack("quiet", None),
            _pack("moons", ChatTurnContext(metadata={"moon": 2}, reminder="<m/>"), ("moon",)),
            _pack("away", ChatTurnContext(metadata={"away": 3}), ("away",)),
        ],
    )
    added = pack_context.read(_request())
    assert added.metadata == {"tide": 1, "moon": 2}
    assert added.reminders == ("<t/>", None, "<m/>")
    assert added.job_env == {"TIDE": "1"}


def test_a_key_the_pack_does_not_name_is_dropped(deploy, caplog):
    context = ChatTurnContext(metadata={"tide": 1, "workspace_id": "x"}, job_env={"HOME": "/"})
    deploy("tides", on_disk=[_pack("tides", context, ("tide",))])
    with caplog.at_level(logging.WARNING, logger=pack_context.__name__):
        added = pack_context.read(_request())
    assert added.metadata == {"tide": 1} and added.job_env == {}
    assert [r.getMessage() for r in caplog.records] == [
        "Dropped the chat context key 'workspace_id': the pack 'tides' does not name it",
        "Dropped the chat context key 'HOME': the pack 'tides' does not name it",
    ]


def test_with_no_pack_the_charts_fields_validate_and_add_nothing(without_finance):
    request = _request(additional_context=[SELECTION], chart_views=[VIEW])
    added = pack_context.read(request)
    assert (added.metadata, added.reminders, added.job_env) == ({}, (), {})


def test_two_packs_naming_one_key_are_refused(deploy):
    with pytest.raises(PackError, match="'one' and 'two' both declare the chat context key 'tide'"):
        deploy("one", on_disk=[_pack("one", None, ("tide",)), _pack("two", None, ("tide",))])


def test_finance_names_every_key_it_adds(deploy):
    from src.packs.finance.chat_context import read
    from src.packs.finance.pack import PACK

    context = read(_request(additional_context=[SELECTION], chart_views=[VIEW]))
    assert set(context.metadata) | set(context.job_env) == set(PACK.server.chat_context_keys)
    deploy("finance")
    added = pack_context.read(_request(additional_context=[SELECTION], chart_views=[VIEW]))
    assert set(added.metadata) == {"chart_selections"} and added.reminders[0].startswith("\n\n<system-reminder>")


def test_a_selection_that_does_not_hold_is_refused_where_it_is_read(deploy):
    from pydantic import ValidationError

    deploy("finance")
    request = _request().model_copy(update={"additional_context": [{**SELECTION, "price_low": "x"}]})
    with pytest.raises(ValidationError):
        pack_context.read(request)
