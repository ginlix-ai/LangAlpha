"""What the user's settings leave a check's checker, and what they refuse."""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from harness.agent import parts
from harness.agent.bot_memory import BotMemory
from harness.agent.subagents import builtin_subagents
from harness.agent.subagents.ceiling import ToolCeiling
from harness.config.agent import CredentialSource
from src.llms.llm import MissingProviderKeyError
from src.server.services.checks import checker
from src.server.services.checks.computer import Where

CHECKER = replace(builtin_subagents()["checker"], tools=["web_search", "execute_code"])


@pytest.fixture
def account(monkeypatch):
    """Sets the user's checker; returns the models a client was asked for."""
    asked = []

    async def client(user_id, *, request_model, **_):
        asked.append(request_model)
        if request_model == "gone":
            raise HTTPException(403, {"message": "That model isn't on your plan."})
        if request_model == "keyless":
            raise MissingProviderKeyError("X_API_KEY environment variable is not set")
        if request_model == "down":
            raise HTTPException(503, "try again")
        paid_by = {"keyed": CredentialSource.BYOK, "signed-in": CredentialSource.OAUTH}
        return f"client of {request_model}", SimpleNamespace(
            credential_source=paid_by.get(request_model, CredentialSource.PLATFORM)
        )

    connectors = [
        SimpleNamespace(name="market-data", kind="builtin", enabled=True),
        SimpleNamespace(name="notes", kind="user", enabled=False),
        SimpleNamespace(name="broker", kind="brokerage", enabled=True),
    ]
    monkeypatch.setattr("src.server.runtime.llm_service", SimpleNamespace(client=client))
    monkeypatch.setattr("src.server.services.subagents.context.list_connectors", AsyncMock(return_value=connectors))

    def settings(definition=CHECKER):
        monkeypatch.setattr("src.server.services.llm.subagents.builtin_for", AsyncMock(return_value=definition))
        return asked

    return settings


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("definition", "spec", "why"),
    [
        (CHECKER, {}, None),
        # However the agent's code spells it.
        (CHECKER, {"data": ["market_data"]}, None),
        (None, {}, "switched off"),
        (CHECKER, {"model": "claude-sonnet-5-6-code"}, "chat model"),
        (CHECKER, {"model": "gone"}, "isn't on your plan"),
        (CHECKER, {"model": "keyless"}, "no key is set up for keyless"),
        (CHECKER, {"data": ["nowhere"]}, "no data server the user has on is named nowhere"),
        (CHECKER, {"data": ["notes"]}, "named notes"),
        (CHECKER, {"data": ["broker"]}, "brokerage connection"),
        (replace(CHECKER, brokerages="read"), {"data": ["broker"]}, None),
        (replace(CHECKER, connectors=False), {"data": ["market_data"]}, "connectors are off"),
        # Apart from brokerages, which have a switch of their own.
        (replace(CHECKER, connectors=False, brokerages="read"), {"data": ["broker"]}, None),
        (replace(CHECKER, connectors=False, brokerages="read"), {"data": ["broker", "market_data"]}, "connectors are off"),
        (replace(CHECKER, tools=["web_search"]), {"data": ["market_data"]}, "code tool is off"),
    ],
)
async def test_what_a_check_is_refused_for_as_it_is_set(account, definition, spec, why):
    account(definition)
    said = await checker.refusal({"agent": "b", **spec}, "u-1", shared=False)
    assert said is None if why is None else why in said


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("definition", "given", "why"),
    [
        (replace(CHECKER, tools=["execute_code"]), {"web_only": True}, "web search is off for the checker"),
        # Switched off since the check was set.
        (CHECKER, {"data": ["broker"]}, "brokerage connection"),
        (CHECKER, {"data": ["notes"]}, "named notes"),
        (replace(CHECKER, connectors=False), {"data": ["market_data"]}, "connectors are off"),
    ],
)
async def test_a_look_keeps_to_the_settings_as_they_are_now(account, definition, given, why):
    account(definition)
    where = Where(workspace_id="ws-1", folder="f", owner_id="u-1", look="w:1")
    with pytest.raises(HTTPException) as refused:
        await checker.ask_checker("b", steps=3, where=where, user_id="u-1", computer=None, **given)
    assert why in str(refused.value.detail)


@pytest.mark.asyncio
@pytest.mark.parametrize(("shared", "skills"), [(False, ["mine"]), (True, [])])
async def test_a_shared_workspaces_checker_loads_no_skill_of_the_senders(monkeypatch, account, shared, skills):
    """What it finds is posted where every member reads."""
    account()
    config = SimpleNamespace(user_skills=["mine"])
    ran = AsyncMock(return_value=("said", 1))
    monkeypatch.setattr(checker, "_client", AsyncMock(return_value=("client", config)))
    monkeypatch.setattr("src.server.services.llm.config.apply_fetch_override", lambda _c: None)
    monkeypatch.setattr(checker, "run_checker", ran)
    where = Where(workspace_id="ws-1", folder="f", owner_id="u-1", look="w:1", shared=shared)
    computer = SimpleNamespace(opened=False, open=None)
    await checker.ask_checker("b", steps=3, where=where, user_id="u-2", computer=computer, web_only=True)
    assert ran.await_args.kwargs["config"].user_skills == skills


@pytest.mark.asyncio
async def test_a_bots_settings_bound_the_checks_it_sets(account):
    """Its own turns could not do what it would have a check do."""
    account()
    async def refused(off, spec):
        with parts.scope(None, ceiling=ToolCeiling.of(off, ())):
            return await checker.refusal(spec, "u-1", shared=False)

    assert await refused(["code"], {"script": "a.py"}) is None
    assert "no script can run" in await refused(["code", "shell"], {"script": "a.py"})
    assert "web is off" in await refused(["web"], {"ask": "q"})
    assert await refused(["code"], {"agent": "b"}) is None
    with parts.scope(None, ceiling=ToolCeiling.of(["code"], ())):
        assert (await checker._definition("u-1", shared=False)).tools == ["web_search"]
    assert "code tool is off" in await refused(["code"], {"agent": "b", "data": ["market_data"]})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("definition", "spec", "own"),
    [
        (CHECKER, {"agent": "b", "model": "keyed"}, True),
        (CHECKER, {"agent": "b", "model": "signed-in"}, True),
        (CHECKER, {"agent": "b"}, False),
        (replace(CHECKER, model="keyed"), {"ask": "q"}, True),
        # Nothing to ask about: no model, or none it may run.
        (CHECKER, {"script": "a.py"}, None),
        (CHECKER, {"agent": "b", "model": "gone"}, None),
        (None, {"agent": "b"}, None),
    ],
)
async def test_whose_credential_pays_is_that_of_the_model_it_runs(account, definition, spec, own):
    account(definition)
    assert await checker.own_model(spec, "u-1", shared=False) is own


@pytest.mark.asyncio
async def test_a_model_lookup_that_gives_no_answer_is_not_read_as_a_refusal(account):
    account()
    with pytest.raises(HTTPException) as e:
        await checker.own_model({"agent": "b", "model": "down"}, "u-1", shared=False)
    assert e.value.status_code == 503


@pytest.mark.asyncio
@pytest.mark.parametrize("pin", ["gone", "keyless", "claude-sonnet-5-6-code"])
async def test_a_saved_model_that_cant_run_falls_back_to_the_background_one(account, pin):
    """As a turn's subagent does, where a check's own choice is refused."""
    asked = account()
    client, _ = await checker._client("u-1", replace(CHECKER, model=pin), None)
    assert client == "client of None"
    assert asked == ([None] if pin.endswith("-code") else [pin, None])


@pytest.mark.asyncio
@pytest.mark.parametrize(("shared", "read"), [(False, ["person u-1", "workspace owner ws-1"]), (True, ["workspace owner ws-1"])])
async def test_a_shared_workspaces_check_reads_no_ones_own_memory(monkeypatch, shared, read):
    """What it finds is posted where every member reads."""
    async def aget(_store, tier, name):
        return SimpleNamespace(value={"content": tier if isinstance(tier, str) else f"bot {name}"})

    monkeypatch.setattr("src.server.runtime.store", object())
    monkeypatch.setattr("src.server.utils.store_files.aget", aget)
    monkeypatch.setattr("src.server.utils.store_files.user_memory", lambda u: f"person {u}")
    monkeypatch.setattr("src.server.utils.store_files.workspace_memory", lambda o, w: f"workspace {o} {w}")
    where = Where(workspace_id="ws-1", folder="f", owner_id="owner", look="w:1", shared=shared)
    assert await checker._memory(where, "u-1") == "\n\n".join(read)
    with parts.scope(None, bot_memory=BotMemory("b-1", in_home=True)):
        # Home's is the Chief of Staff's. The bot's own is read wherever it runs.
        own = [*(r for r in read if "workspace" not in r), "bot memory/memory.md"]
        assert await checker._memory(where, "u-1") == "\n\n".join(own)
