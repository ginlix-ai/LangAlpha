"""One user's subagents for one turn: their rows merged, and what can be served.

The merge is pure (``harness.agent.subagents.merge``). What lives here needs
the turn: the user's rows, their plan and keys, and, once the clients exist,
which pinned models got one. A pinned model the turn cannot serve becomes
Inherit for this turn only; the saved value is never touched, because a model
absent here may be back on the next deploy.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from harness.agent.subagents.merge import (
    BaseSubagent,
    ResolvedSubagents,
    merge_subagents,
    narrow_to_request,
    plan_gated,
    turn_roster,
)
from harness.agent.roles import AgentRole
from harness.agent.subagents.definition import SubagentDefinition
from harness.config.agent import RunModel, SubagentsConfig
from src.llms.claude_code import is_claude_code_model
from src.llms.llm import LLM
from src.llms.model_identity import catalog_model, client_effort
from src.llms.preferences import resolve_tuning

from . import logger, user_models
from src.server.services.policy import Policy

from .availability import model_on_plan, policy_refuses
from .capabilities import TierPermits, gate_search
from .claude_code import role_resolves
from .clients import LLMRole

#: The user's rows, their bases and the base names offered to them.
SubagentReads = tuple[list[dict[str, Any]], dict[str, BaseSubagent], tuple[str, ...]]


async def read_user_subagents(user_id: str, subagents: SubagentsConfig | None) -> SubagentReads:
    """What the merge reads, from one snapshot.

    An uninstall or update changes a plugin's subagents and the user's
    overrides of them in one transaction. Reads on two connections could land
    either side of it and pair a base with its override gone, running a
    subagent the user switched off. Nothing here depends on the turn's model
    or plan, so a turn starts it before those are settled.
    """
    from src.server.database.plugin_subagents import subagents_snapshot
    from src.server.database.user_subagents import list_user_subagents
    from src.server.services.subagents.context import roster

    async with subagents_snapshot() as conn:
        rows = await list_user_subagents(user_id, conn=conn)
        bases, offered = await roster(user_id, subagents, conn=conn)
    return rows, bases, offered


async def builtin_subagent_reads(subagents: SubagentsConfig | None) -> SubagentReads:
    """:func:`read_user_subagents` with nothing of any one person's: the
    deployment's subagents alone, for a turn in a shared workspace."""
    from harness.agent.subagents.merge import add_plugin_bases, base_subagents
    from src.server.services.subagents.context import _agent_config

    subagents = subagents or _agent_config().subagents
    bases, offered = add_plugin_bases(base_subagents(subagents), subagents.enabled, ())
    return [], bases, offered


def pins_claude_code(reads: SubagentReads) -> bool:
    """Whether any of the user's subagents may pin a Claude Code row, read
    off the rows and bases before the merge, so that only a turn with such a
    pin asks where Claude Code runs."""
    rows, bases, _ = reads
    pins = [(row.get("fields") or {}).get("model") for row in rows]
    pins += [base.definition.model for base in bases.values()]
    return any(is_claude_code_model(pin) for pin in pins)


async def pinned_to_claude_code(user_id: str, name: str, role: AgentRole) -> bool:
    """Whether a ``role`` turn compiles the user's subagent ``name`` now with
    a Claude Code pin, read as a turn's merge reads it, for a caller that
    holds no turn: a pin the user changed, removed or moved off ``role`` since
    a run counts as gone."""
    rows, bases, offered = await read_user_subagents(user_id, None)
    resolved = merge_subagents(bases, offered, rows)
    return any(d.name == name and is_claude_code_model(d.model) for d in resolved.for_role(role))


async def builtin_for(user_id: str, name: str, *, shared: bool) -> SubagentDefinition | None:
    """The built-in subagent ``name`` with the user's settings over it, None
    where they or the deployment have it off: for work that runs one by name
    with no turn to merge it. A subagent of the user's own by that name is not
    it. ``shared`` work carries nothing of any one person's, as its turns do."""
    reads = await (builtin_subagent_reads(None) if shared else read_user_subagents(user_id, None))
    rows, bases, offered = reads
    resolved = merge_subagents(
        bases, offered, [r for r in rows if r["name"] == name and r.get("kind") == "override"]
    )
    return resolved.definitions[name] if name in resolved.enabled else None


async def resolve_user_subagents(
    user_id: str,
    reads: SubagentReads,
    *,
    model_pref: dict,
    permits: TierPermits,
    is_byok: bool,
    search_api: str,
    search_depth: str,
    requested: list[str] | None = None,
    claude_code: bool = False,
    policy: Policy,
) -> ResolvedSubagents:
    """The roster this user's turn compiles, before any client is built.

    ``search_api`` and ``search_depth`` are the user's own pair, already
    gated, which a subagent's search settings inherit and fall back to.
    ``claude_code`` keeps a Claude Code pin, which runs only where Claude
    Code runs the turn's subagents.

    A failed read of the rows raises rather than resolving without them: a
    user's off-switch is a restriction, and a turn that silently drops it
    would run a subagent they turned off.
    """
    rows, bases, offered = reads
    resolved = merge_subagents(bases, offered, rows)
    if resolved.orphaned:
        logger.info(
            f"[CHAT] Ignoring subagent overrides whose base is gone or not offered for user={user_id}: "
            f"{list(resolved.orphaned)}"
        )
    if resolved.shadowed:
        logger.info(
            f"[CHAT] User {user_id}'s own subagents hide the base of the same name: "
            f"{list(resolved.shadowed)}"
        )
    resolved, dropped = narrow_to_request(resolved, requested)
    if dropped:
        logger.info(
            f"[CHAT] Dropping requested subagents not on user={user_id}'s roster: {dropped}"
        )
    resolved = await _demote_unservable(
        user_id, resolved, bases, model_pref=model_pref, permits=permits, is_byok=is_byok,
        claude_code=claude_code, policy=policy,
    )
    return await _gate_search(
        user_id, resolved, search_api=search_api, search_depth=search_depth, permits=permits,
    )


async def _gate_search(
    user_id: str,
    resolved: ResolvedSubagents,
    *,
    search_api: str,
    search_depth: str,
    permits: TierPermits,
) -> ResolvedSubagents:
    """Each searching subagent's provider and depth, as this turn can run them.

    The pair is written only where it differs from the user's own, so a
    subagent that inherits, or names the pair the user already runs, shares
    the main agent's search tool and its build is unchanged. A subagent
    without web keeps its saved values, unused.
    """
    same = await gate_search(
        None, None, effective_provider=search_api, effective_depth=search_depth, permits=None,
    )
    inherited = (same.provider, same.depth)
    definitions = dict(resolved.definitions)
    changed = False
    for name in resolved.enabled:
        defn = definitions[name]
        if "web_search" not in defn.tools or (
            defn.search_provider is None and defn.search_depth is None
        ):
            continue
        gate = await gate_search(
            defn.search_provider, defn.search_depth,
            effective_provider=search_api, effective_depth=search_depth, permits=permits,
        )
        if gate.provider_fallback or gate.depth_fallback:
            logger.info(
                f"[CHAT] Subagent {name!r} searches with {gate.provider}/{gate.depth} "
                f"for user={user_id}: provider {gate.provider_fallback or 'kept'}, "
                f"depth {gate.depth_fallback or 'kept'}"
            )
        pair = (gate.provider, gate.depth)
        provider, depth = (None, None) if pair == inherited else pair
        if (provider, depth) != (defn.search_provider, defn.search_depth):
            definitions[name] = replace(defn, search_provider=provider, search_depth=depth)
            changed = True
    if not changed:
        return resolved
    return replace(resolved, definitions=definitions)


async def _demote_unservable(
    user_id: str,
    resolved: ResolvedSubagents,
    bases: dict[str, BaseSubagent],
    *,
    model_pref: dict,
    permits: TierPermits,
    is_byok: bool,
    claude_code: bool = False,
    policy: Policy,
) -> ResolvedSubagents:
    """Pinned models this turn cannot run, as Inherit.

    By name for every pin, since a name the manifest lacks fails the build,
    and so does a Claude Code row where Claude Code does not run the turn's
    subagents (``claude_code``), and by the policy for every pin, the
    deployment's own included.
    By plan only for a model the user chose, a plugin's pin included since
    the user installed it: a deployment's own pin is the operator's call, and
    gating it would change the turn of a user who never touched their
    subagents.
    """
    definitions = dict(resolved.definitions)
    byok_cache: dict[str, dict | None] = {}
    changed = False
    for name in resolved.enabled:
        defn = definitions[name]
        if not defn.model:
            continue
        if (
            role_resolves(model_pref, defn.model, claude_code=claude_code)
            and policy_refuses(policy, model_pref, defn.model) is None
        ) and (
            not plan_gated(defn, bases.get(name))
            or await model_on_plan(
                user_id, defn.model, model_pref=model_pref, permits=permits,
                is_byok=is_byok, byok_cache=byok_cache,
            )
        ):
            continue
        logger.info(
            f"[CHAT] Subagent {name!r} runs on the turn's model: {defn.model!r} "
            f"is not available to user={user_id}"
        )
        definitions[name] = replace(defn, model=None)
        changed = True
    if not changed:
        return resolved
    return replace(resolved, definitions=definitions)


def subagent_roles(
    roster: ResolvedSubagents, model_pref: dict, turn_model: str | None,
    *, role: AgentRole = "analyst",
) -> list[LLMRole]:
    """A client role for each subagent ``role`` compiles that pins a model or an effort.

    A pinned model runs at the effort the subagent sets, else at its own
    saved level. A set effort with no model is the turn's model at that
    effort: a copy of the main client cannot carry it, because a level is
    turned into request parameters when a client is built.
    """
    roles: list[LLMRole] = []
    for defn in roster.for_role(role):
        effort = defn.reasoning_effort
        runs = defn.model or (turn_model if effort else None)
        if runs:
            roles.append(LLMRole(
                f"subagent:{defn.name}", runs,
                reasoning_effort=effort or resolve_tuning(model_pref, runs).reasoning_effort,
                effort_follows=bool(effort), own_client=True,
            ))
    return roles


def demote_clientless(config: Any) -> None:
    """After the clients are built, a pinned model that got no client is Inherit.

    That is a custom model whose last key was removed, or a provider with no
    key on this deployment: the first pass checks names and plans, not keys,
    so it cannot see either. The role also loses the prompt guidance
    ``resolve_clients`` stamped from its pinned model, since the subagent now
    runs the turn's.
    """
    resolved = config.subagents.resolved
    if resolved is None:
        return
    definitions = dict(resolved.definitions)
    changed = False
    for name in resolved.enabled:
        defn = definitions[name]
        key = f"subagent:{name}"
        if not defn.model or key in config.subsidiary_llm_clients:
            continue
        config.role_prompt_guidance.pop(key, None)
        definitions[name] = replace(defn, model=None)
        changed = True
    if changed:
        config.subagents.resolved = replace(resolved, definitions=definitions)


def subagent_models(
    config: Any, model_pref: dict, turn_model: str, *, role: AgentRole = "analyst",
) -> dict[str, RunModel]:
    """The model each subagent runs and the level it sends, by name.

    Read off the client the compiler will hand the subagent, not off its pin:
    a pinned role with no key of its own runs a copy of the main client, and
    an effort with no pin runs the turn's model at that effort. A role with no
    client of its own runs the turn's (``demote_clientless`` has already
    unpinned one whose client could not be built), as ``config.runs_on``
    names it, or its steady twin's where it has one.
    """
    models: dict[str, RunModel] = {}
    # A subagent with no client of its own runs the steady twin where the turn
    # has one, not the client ``runs_on`` names.
    steady = getattr(config, "steady_llm_client", None)
    unpinned = card_model(model_pref, steady, turn_model) if steady is not None else config.runs_on
    for defn in turn_roster(config.subagents).for_role(role):
        client = config.subsidiary_llm_clients.get(f"subagent:{defn.name}")
        model = (
            card_model(model_pref, client, defn.model or turn_model)
            if client is not None
            else unpinned
        )
        if model:
            models[defn.name] = model
    return models


def run_effort(client: Any, name: str) -> str | None:
    """The level a run on ``client`` sends, None for a model with no levels.

    No client yet is the turn's own, built later from the manifest by name
    with no level asked (``AgentConfig.get_llm_client``), so it sends that
    model's default.
    """
    if client is not None:
        return client_effort(client)
    return LLM.get_model_config().get_reasoning_effort_default(name)


def card_model(model_pref: dict, client: Any, name: str) -> RunModel | None:
    """What a card names for a run on ``client``: the catalog model it runs
    (``name`` for a client the factory never built, or none built yet), the
    provider serving it, and the level it sends. None where no catalog
    provider serves it, since there is no mark to show."""
    runs = catalog_model(client) or name
    provider = _serving_provider(model_pref, runs)
    if not provider:
        return None
    effort = run_effort(client, runs)
    return {"id": runs, "provider": provider, **({"effort": effort} if effort else {})}


def _serving_provider(model_pref: dict, name: str) -> str | None:
    """The catalog provider serving ``name``. A user's own provider is a
    variant of a catalog one, which is the one with a mark to show."""
    provider = (user_models.model_entry(model_pref, name) or {}).get("provider")
    custom = user_models.custom_provider(model_pref, provider)
    return (custom or {}).get("parent_provider") or provider
