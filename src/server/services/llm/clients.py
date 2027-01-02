"""Building an LLM client for a model, and recording which credential built it.

The OAuth / BYOK / platform ladder, and the provider walk that finds a stored
key under a slug's own family. Separate from ``config`` because choosing a
model for a turn and building a client for a model are different questions.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from harness.config.agent import CredentialSource
from src.llms.claude_code import is_claude_code_model
from src.llms.client_copy import without_fast
from src.llms.model_spec import (
    canonical_reasoning_efforts,
    reasoning_block,
    summary_reasoning_effort,
)
from src.llms.preferences import RunUse, resolve_tuning, resolve_turn_tuning
from src.llms.reasoning import PERSISTENT, PERSISTENT_TURN_S
from src.server.services.policy import OWN_SUBSCRIPTIONS, Policy, raise_model_denied
from src.server.services.account import require_policy

from . import logger, user_models
from .availability import (
    raise_byok_key_required,
    raise_oauth_plan_no_api_access,
    raise_oauth_reauth_required,
    raise_oauth_refresh_unavailable,
)
from .byok import byok_candidates, call_endpoint, stored_key, walk_byok_candidates
from .speed import helper_speed, plan_speed, speed_kwargs
from .user_models import ModelSource

if TYPE_CHECKING:
    from src.server.services.oauth_providers import SubscriptionProvider


@dataclass(frozen=True)
class ResolvedClient:
    """A resolved LLM client plus its model and credential provenance.

    ``model_source`` (a ``ModelSource``) and ``credential_source`` are
    orthogonal — a BYOK user on a system-catalog model yields SYSTEM + BYOK.
    """

    client: Any | None
    model_source: Any | None  # ModelSource
    credential_source: CredentialSource


def is_own_key_turn(config: Any) -> bool:
    """Did the user's own credential pay the vendor for this turn?

    The billing question, and deliberately not the same one as ``is_byok``,
    which asks whether to attempt the BYOK ladder. For an OAuth-only user the
    two answers differ, and reading the ladder's answer as the billing one
    meters an own-key turn as though the platform had funded it.

    Taken off the RESOLVED credential rather than off a flag a caller passed
    down, because the caller that knows which ladder to try is not always the
    one that knows who ends up paying.
    """
    return getattr(config, "credential_source", None) in (
        CredentialSource.OAUTH,
        CredentialSource.BYOK,
    )


async def _resolve_custom_model_byok(
    user_id: str,
    model_name: str,
    custom_config: dict,
    mc,
    _pref_cache: dict | None = None,
    _byok_cache: dict | None = None,
):
    """
    Resolve BYOK key + base_url for a user-defined custom model.

    Key lookup order:
    1. Model name as a custom sub-provider (model and provider share a name).
    2. Custom model's provider field as a custom sub-provider.
    3. System provider fan-out: the provider's own slug, then its parent, then
       every non-platform sibling variant of the parent. The sibling step
       handles the mirror case where the custom model is tagged with the
       parent slug (e.g. ``moonshot``) but the user only configured a variant
       (e.g. ``moonshot-coding``) so the key lives under that variant.
       Platform-only variants are excluded (BYOK keys are never stored there).
       Unlike a system model's walk, this one crosses a separate credential
       (``own_api_key``): the client is built against the endpoint of the slug
       that held the key, so the key still goes to the service that issued it.

    Returns the key, its base URL, the entry to build from, and the slug that
    held the key, whose account the calls bill.
    """
    provider = custom_config["provider"]

    # 1. and 2. The model name, then the provider field, as a custom sub-provider
    for slug in (model_name, provider):
        custom_provider = await user_models.get_custom_provider_config(user_id, slug, _pref_cache=_pref_cache)
        if not custom_provider:
            continue
        byok_config = await stored_key(user_id, slug, _byok_cache=_byok_cache)
        if byok_config:
            parent = custom_provider["parent_provider"]
            base_url = byok_config.get("base_url") or mc.get_provider_info(parent).get("base_url")
            custom_config = user_models.route_custom_entry(custom_config, custom_provider, mc)
            return byok_config, base_url, custom_config, slug

    # 3. System provider — walk [provider → parent → sibling variants] for a
    #    stored key. The sibling step covers the mirror case where a custom
    #    model is tagged with the parent slug but the user only configured a
    #    variant (e.g. coding-plan) so the key lives under the variant.
    byok_config, holding = await walk_byok_candidates(
        user_id, provider, mc, _byok_cache=_byok_cache, any_credential=True,
    )
    if byok_config:
        # ``create_llm_from_custom`` reads SDK / default_headers /
        # use_response_api from the provider field, so it names the endpoint
        # called: a GLM client pointed at an Anthropic-shaped URL fails every
        # request.
        endpoint = call_endpoint(provider, holding, mc, custom=True)
        base_url = byok_config.get("base_url") or mc.get_provider_info(endpoint).get("base_url")
        if endpoint != provider:
            custom_config = {**custom_config, "provider": endpoint}
        return byok_config, base_url, custom_config, holding

    return None, None, custom_config, None


async def _custom_provider_model(
    user_id: str, model_name: str, _pref_cache: dict | None = None
) -> dict | None:
    """``model_name`` as a custom model on the user's custom provider of that
    name, or None when it names none: a provider slug picked as the model runs
    on that provider's key, so its key decides whether it runs at all."""
    cp_config = await user_models.get_custom_provider_config(
        user_id, model_name, _pref_cache=_pref_cache,
    )
    if not cp_config:
        return None
    return {
        "name": model_name,
        "model_id": model_name,
        "provider": cp_config["parent_provider"],
    }


async def _egress_kwargs(model_name: str, base_url: str | None, params: dict | None = None) -> dict:
    """``egress_transport=`` for a client on the user's own key that goes where
    the user pointed it, in platform mode.

    Only the user's own endpoints are held: a base URL saved with the key, an
    endpoint or connection in a custom model's parameters, a local provider's
    default. One the policy refuses is refused here, before the client exists,
    so the user is told why instead of a call failing. So are Vertex keys in the
    parameters, even beside an operator's endpoint, which they would replace.
    """
    from . import egress

    if not egress.enforced():
        return {}
    urls = egress.user_endpoints(base_url, params)
    await egress.refuse_model_endpoints(model_name, urls, params)
    if not urls and not egress.connection_params(params):
        return {}
    return {"egress_transport": egress.sdk_transport}


@dataclass(frozen=True)
class SubscriptionRoute:
    """The model runs on the user's sign-in to ``subscription`` or not at all.

    ``model_info`` is the entry the turn reads the plans that include the
    model from (``oauth_plans``): the user's custom entry, or the manifest's.
    """

    subscription: SubscriptionProvider
    model_info: dict


@dataclass(frozen=True)
class OwnKeyRoute:
    """The user's stored key serves the model.

    ``provider`` is the provider the client is built as; ``custom_config`` the
    entry a custom (or custom-provider) model is built from, None for a
    manifest model, which is built by name.
    """

    key: dict
    base_url: str | None
    provider: str
    custom_config: dict | None = None
    holding: str | None = None


@dataclass(frozen=True)
class DeploymentRoute:
    """Nothing of the user's serves this manifest model: a turn runs it on the
    deployment's key or local server, which a plan gates in platform mode."""

    model_info: dict

    @property
    def provider(self) -> str | None:
        return self.model_info.get("provider")


@dataclass(frozen=True)
class ClaudeCodeRoute:
    """A Claude Code row: the runtime runs it on the setup token the user
    saved for it, so it bills their Claude plan and never a key."""

    model_info: dict


@dataclass(frozen=True)
class NoRoute:
    """Nothing serves the model: a custom one with no key, or an unknown name."""


Route = SubscriptionRoute | ClaudeCodeRoute | OwnKeyRoute | DeploymentRoute | NoRoute


def subscription_route(model_name: str, mc, *, custom_entry: dict | None) -> SubscriptionRoute | None:
    """The subscription a model runs on, by the provider of the user's custom
    entry when there is one (it shadows the manifest as everywhere else),
    else of the manifest's."""
    from src.server.services.oauth_providers import SUBSCRIPTIONS

    model_info = custom_entry if custom_entry is not None else mc.get_model_config(model_name)
    if not model_info:
        return None
    subscription = SUBSCRIPTIONS.get(model_info["provider"])
    return SubscriptionRoute(subscription, model_info) if subscription else None


def plan_includes(model_info: dict, plan_type: str | None) -> bool:
    """Whether a subscription on ``plan_type`` may run the model (manifest
    ``oauth_plans``). A model that lists no plans takes any, and a plan not
    read (None or empty) passes, since the upstream stays the authority; a
    plan that was read must be on the list."""
    allowed = model_info.get("oauth_plans")
    plan = (plan_type or "").lower()
    return not (allowed and plan and plan not in {p.lower() for p in allowed})


async def byok_key(
    user_id: str,
    model_name: str,
    source: ModelSource,
    entry: dict,
    mc,
    *,
    _pref_cache: dict | None = None,
    _byok_cache: dict | None = None,
) -> OwnKeyRoute | None:
    """The user's stored key that would serve ``model_name``, and where its
    calls go, or None when no key does. Whether keys are switched on is the
    caller's question.

    - System model: walk [provider → parent → sibling variants] for the key
      (coding-plan variants store it under their own slug), but call the
      endpoint ``call_endpoint`` picks, never merely the candidate that held it.
    - Custom model (custom shadows built-in when names collide): walk the
      custom/provider/variant key chain via ``_resolve_custom_model_byok``.
    - Unknown name that matches one of the user's ``custom_providers``:
      a custom model entry synthesized on that provider's key.
    """
    if source == ModelSource.UNKNOWN:
        entry = await _custom_provider_model(user_id, model_name, _pref_cache=_pref_cache)
        if entry is None:
            return None
    if source in (ModelSource.CUSTOM, ModelSource.UNKNOWN):
        byok_config, base_url, custom_config, holding = await _resolve_custom_model_byok(
            user_id, model_name, entry, mc,
            _pref_cache=_pref_cache, _byok_cache=_byok_cache,
        )
        if not byok_config:
            return None
        return OwnKeyRoute(byok_config, base_url, custom_config["provider"], custom_config, holding=holding)

    provider = entry["provider"]
    byok_config, holding = await walk_byok_candidates(
        user_id, provider, mc, _byok_cache=_byok_cache,
    )
    if not byok_config:
        return None
    # base_url precedence: a user custom base_url on the holding slug wins;
    # otherwise the endpoint ``call_endpoint`` picks.
    endpoint = call_endpoint(provider, holding, mc, custom=False)
    base_url = byok_config.get("base_url") or mc.get_provider_info(endpoint).get("base_url")
    return OwnKeyRoute(byok_config, base_url, provider, holding=holding)


async def resolve_byok_llm_client(
    user_id: str,
    model_name: str,
    is_byok: bool,
    reasoning_effort: str | None = None,
    _pref_cache: dict | None = None,
    cache_key: str | None = None,
    _byok_cache: dict | None = None,
    speed: str = "standard",
):
    """
    If BYOK is active, build an LLM client for ``model_name`` on the key
    ``byok_key`` finds. Returns None if BYOK isn't applicable or no key is
    configured. ``resolve_llm_config`` converts a None result into a
    user-facing ``byok_key_required`` HTTPException for custom models on the
    main-model path — this function stays at debug log level so the user sees
    one error, not two.

    ``classify_model`` is O(1) with ``_pref_cache`` populated, so callers
    don't need to pre-classify — pass the cache and this function does its
    own lookup. ``_byok_cache`` is a request-scoped tri-state cache threaded
    into ``walk_byok_candidates`` (see its contract). ``speed`` counts
    only for a model that has it (``speed_kwargs``).
    """
    if not is_byok:
        return None

    from src.llms.llm import LLM as LLMFactory, create_llm, create_llm_from_custom

    mc = LLMFactory.get_model_config()
    source, config_entry = await user_models.classify_model(
        user_id, model_name, _pref_cache=_pref_cache,
    )
    route = await byok_key(
        user_id, model_name, source, config_entry, mc,
        _pref_cache=_pref_cache, _byok_cache=_byok_cache,
    )
    if route is None:
        if source == ModelSource.CUSTOM:
            # ``resolve_llm_config`` converts this None into an HTTPException
            # for the main-model path, and logs its own warning for custom
            # fallback models. Keep this at debug so the chat-level error
            # (with CTA) is the single user-visible signal.
            logger.debug(
                f"[CHAT] No BYOK key found for custom model={model_name} "
                f"provider={config_entry['provider']}."
            )
        return None

    if route.custom_config is not None:
        if source == ModelSource.CUSTOM:
            logger.info(
                f"[CHAT] Using BYOK key for custom model={model_name} "
                f"provider={route.provider} base_url={route.base_url or 'SDK default'}"
            )
        return create_llm_from_custom(
            route.custom_config,
            api_key=route.key["api_key"],
            base_url=route.base_url,
            cache_key=cache_key,
            reasoning_effort=reasoning_effort,
            **speed_kwargs(speed, route.provider),
            **await _egress_kwargs(model_name, route.base_url, route.custom_config.get("parameters")),
        )

    logger.debug(
        f"[CHAT] Resolved BYOK client for system model={model_name} "
        f"provider={route.provider} key_held_by={route.holding} "
        f"base_url={route.base_url or 'SDK default'}"
    )
    return create_llm(
        model_name,
        api_key=route.key["api_key"],
        base_url=route.base_url,
        reasoning_effort=reasoning_effort,
        cache_key=cache_key,
        **speed_kwargs(speed, route.provider, config_entry),
        **await _egress_kwargs(model_name, route.base_url),
    )


def _check_plan(model_name, model_info, plan_type):
    from fastapi import HTTPException

    # Plan-gated OAuth models (manifest `oauth_plans`): reject early with a
    # clear message instead of an opaque upstream error. Unknown plan_type
    # fails open — the upstream backend remains the authority.
    if not plan_includes(model_info, plan_type):
        allowed_plans = model_info["oauth_plans"]
        plan_type = plan_type.lower()
        raise HTTPException(
            status_code=400,
            detail={
                "message": (
                    f"Model '{model_name}' is not available on your connected "
                    f"'{plan_type}' plan (available on: {', '.join(allowed_plans)})."
                ),
                "type": "oauth_plan_unsupported",
            },
        )


async def resolve_oauth_llm_client(
    user_id: str,
    model_name: str,
    reasoning_effort: str | None = None,
    speed: str = "standard",
    cache_key: str | None = None,
    *,
    custom_entry: dict | None = None,
    model_pref: dict | None = None,
):
    """Resolve OAuth-connected LLM client. Independent of BYOK toggle.

    ``custom_entry`` is the user's custom model of this name, which shadows the
    manifest as everywhere else. One saved on a subscription provider (an
    untuned model the subscription lists) runs on its token like a built-in.
    """
    from fastapi import HTTPException

    from src.llms.llm import LLM as LLMFactory, create_llm, create_llm_from_custom
    from src.server.services.oauth_health import (
        OAuthPlanNoApiAccess,
        OAuthReauthRequired,
        OAuthRefreshUnavailable,
        valid_token,
    )

    mc = LLMFactory.get_model_config()
    route = subscription_route(model_name, mc, custom_entry=custom_entry)
    if route is None:
        return None
    subscription, model_info = route.subscription, route.model_info
    provider = model_info["provider"]

    from src.server.services import chatgpt_relay

    local = await chatgpt_relay.selected(user_id, provider, model_pref=model_pref)
    if local:
        from src.llms.codex_wire import CODEX_API
        from src.server.services.chatgpt_relay.transport import RelayTransport

        from . import egress

        if custom_entry and egress.routing_params(custom_entry.get("parameters") or {}):
            raise HTTPException(400, "ChatGPT on your computer cannot use a custom endpoint.")
        chatgpt_relay.require_enabled()
        # An upgrade can happen before the next catalog refresh. The
        # computer asks ChatGPT with its live account on every request.
        build = create_llm_from_custom if custom_entry is not None else create_llm
        return build(
            custom_entry if custom_entry is not None else model_name,
            api_key="local", base_url=CODEX_API if local.method == "codex" else "https://api.openai.com/v1",
            reasoning_effort=reasoning_effort, cache_key=cache_key,
            chatgpt_route=local.method, egress_transport=lambda _: RelayTransport(user_id, local),
            **speed_kwargs(speed, provider, model_info if custom_entry is None else None),
        )

    try:
        # The client keeps this token for the whole turn, and a persistent
        # turn, on a built-in model that runs one, may last a day.
        runs_persistent = (
            reasoning_effort == PERSISTENT
            and custom_entry is None
            and mc.get_persistent_mode(model_name) is not None
        )
        token = await valid_token(
            user_id, provider,
            lasts=timedelta(seconds=PERSISTENT_TURN_S) if runs_persistent else None,
        )
    except OAuthReauthRequired as e:
        raise_oauth_reauth_required(subscription, model_name, e.code)
    except OAuthPlanNoApiAccess:
        raise_oauth_plan_no_api_access(subscription)
    except OAuthRefreshUnavailable:
        raise_oauth_refresh_unavailable(subscription)
    if token is None:
        raise HTTPException(
            status_code=400,
            detail={
                "message": f"Model '{model_name}' requires a connected {provider} account.",
                "type": "oauth_required",
                "link": {"url": "/setup/method", "label": "Connect account"},
            },
        )

    _check_plan(model_name, model_info, token.plan_type)

    if not token.access_token:
        logger.error(f"[CHAT] OAuth token is empty for provider={provider}")
        return None

    headers = subscription.request_headers(token)
    logger.debug(f"[CHAT] Resolved {subscription.account_name} OAuth client for model={model_name}")
    if custom_entry is not None:
        from . import egress

        params = custom_entry.get("parameters") or {}
        # The token is the user's sign-in, for the provider that issued it:
        # parameters that move the endpoint would send it elsewhere.
        if egress.routing_params(params):
            raise HTTPException(
                status_code=400,
                detail={
                    "message": (
                        f"Model '{model_name}' runs on your {subscription.account_name} "
                        "sign-in and cannot set its own endpoint. Remove it from its settings."
                    ),
                    "type": "oauth_custom_endpoint",
                },
            )
        # A custom model's headers ride its parameters, over any it saved.
        extra = (
            {"default_headers": {**(params.get("default_headers") or {}), **headers}}
            if headers else {}
        )
        return create_llm_from_custom(
            custom_entry,
            api_key=token.access_token,
            cache_key=cache_key,
            reasoning_effort=reasoning_effort,
            **speed_kwargs(speed, provider),
            **await _egress_kwargs(model_name, None, params),
            **extra,
        )
    return create_llm(
        model_name,
        api_key=token.access_token,
        default_headers=headers or None,
        reasoning_effort=reasoning_effort,
        cache_key=cache_key,
        **speed_kwargs(speed, provider, model_info),
    )


async def resolve_model_client(
    user_id,
    model_name,
    *,
    is_byok,
    cache_key=None,
    reasoning_effort=None,
    speed="standard",
    allow_platform_fallback=False,
    policy: Policy | None = None,
    _pref_cache=None,
    _byok_cache=None,
) -> ResolvedClient:
    """Resolve a client for ``model_name`` and report which credential built it.

    Tries OAuth first (always, independent of ``is_byok``), then BYOK (if
    enabled), then a platform-keyed client (only for SYSTEM models when
    ``allow_platform_fallback`` is set). ``model_source`` classifies the model;
    ``credential_source`` records which credential produced the client — the two
    are orthogonal. An OAuth-required HTTPException is allowed to propagate.

    ``speed`` is offered to all three routes; each drops it for a model
    without it (``speed_kwargs``). On the platform's key the user's plan has to
    reach that speed (``plan_speed``), and one that does not runs the model at
    standard speed, as the composer shows. ``credential_route``
    answers which of the three serves a model without building a client; its
    steps are the ones the builders here ask, so keep the two in this order.

    A Claude Code row resolves to its runtime target, on the user's own
    credential: the runtime signs in with the setup token kept for it, never a key.

    Own access the ``policy`` denies (looked up when not given) is skipped as
    if it were not there, and a model that runs only on a denied sign-in is
    refused.
    """
    if policy is None:
        policy = await require_policy(user_id)
    source, entry = await user_models.classify_model(user_id, model_name, _pref_cache=_pref_cache)
    custom_entry = entry if source == ModelSource.CUSTOM else None

    if source == ModelSource.SYSTEM and is_claude_code_model(model_name):
        from src.llms.llm import create_llm

        if not policy.allows(OWN_SUBSCRIPTIONS):
            raise_model_denied(policy, OWN_SUBSCRIPTIONS, model_name)
        return ResolvedClient(
            create_llm(model_name, reasoning_effort=reasoning_effort), source, CredentialSource.OAUTH
        )

    if policy.allows(OWN_SUBSCRIPTIONS):
        client = await resolve_oauth_llm_client(
            user_id, model_name, reasoning_effort,
            speed=speed, cache_key=cache_key,
            custom_entry=custom_entry, model_pref=_pref_cache,
        )
        if client:
            return ResolvedClient(client, source, CredentialSource.OAUTH)
    else:
        from src.llms.llm import LLM as LLMFactory

        if subscription_route(model_name, LLMFactory.get_model_config(), custom_entry=custom_entry):
            raise_model_denied(policy, OWN_SUBSCRIPTIONS, model_name)

    if policy.byok(is_byok):
        client = await resolve_byok_llm_client(
            user_id, model_name, is_byok, reasoning_effort,
            _pref_cache=_pref_cache, cache_key=cache_key, _byok_cache=_byok_cache,
            speed=speed,
        )
        if client:
            return ResolvedClient(client, source, CredentialSource.BYOK)

    # Platform fallback — only for SYSTEM-catalog models. Reached when OAuth and
    # BYOK both miss.
    if allow_platform_fallback and source == ModelSource.SYSTEM:
        from src.llms.llm import MissingProviderKeyError, create_llm

        speed = await plan_speed(user_id, entry, speed)
        try:
            client = create_llm(
                model_name, reasoning_effort=reasoning_effort, cache_key=cache_key,
                **speed_kwargs(speed, entry.get("provider"), entry),
            )
        except MissingProviderKeyError as exc:
            # Built eagerly only because the model was tuned. Without a key
            # the turn takes the lazy path an untuned turn takes,
            # and fails there as a run the user can see and retry, not as a
            # 500 before it starts.
            logger.warning("[CHAT] No platform client for %s: %s", model_name, exc)
            return ResolvedClient(None, source, CredentialSource.NONE)
        return ResolvedClient(client, source, CredentialSource.PLATFORM)

    return ResolvedClient(None, source, CredentialSource.NONE)


async def credential_route(
    user_id: str,
    model_name: str,
    *,
    is_byok: bool,
    policy: Policy | None = None,
    _pref_cache: dict | None = None,
    _byok_cache: dict | None = None,
) -> Route:
    """Which credential a turn on ``model_name`` runs on, building no client.

    ``resolve_model_client``'s ladder, asked through the helpers its builders
    use: a subscription's model runs on that sign-in or not at all (whether
    the sign-in is there and its plan includes the model is the caller's
    question, ``plan_includes``); then the user's own key, when keys are on;
    then, for a manifest model, the deployment. Own access the ``policy``
    denies is no route.
    """
    from src.llms.llm import LLM as LLMFactory

    if policy is None:
        policy = await require_policy(user_id)
    mc = LLMFactory.get_model_config()
    source, entry = await user_models.classify_model(user_id, model_name, _pref_cache=_pref_cache)
    custom = source == ModelSource.CUSTOM
    if source == ModelSource.SYSTEM and is_claude_code_model(model_name):
        return ClaudeCodeRoute(entry) if policy.allows(OWN_SUBSCRIPTIONS) else NoRoute()
    if route := subscription_route(model_name, mc, custom_entry=entry if custom else None):
        return route if policy.allows(OWN_SUBSCRIPTIONS) else NoRoute()
    if policy.byok(is_byok) and (route := await byok_key(
        user_id, model_name, source, entry, mc,
        _pref_cache=_pref_cache, _byok_cache=_byok_cache,
    )):
        return route
    if source == ModelSource.SYSTEM:
        return DeploymentRoute(entry)
    return NoRoute()


# ---------------------------------------------------------------------------
# LLM roles — compaction / fetch / per-subagent. A dumb record + builder so the
# resolution loop is a flat iteration instead of bespoke per-role branches.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LLMRole:
    """A subsidiary model slot to resolve a client for.

    ``key`` is the ``subsidiary_llm_clients`` key ("compaction" |
    "compaction_fallback" | "fetch" | "subagent:<name>"). ``fallback_to_main``
    controls whether a keyless role inherits a copy of the main client at
    materialization time.

    ``reasoning_effort`` is the role model's own resolved level, because a
    level set on a model is a fact about that model wherever it runs. The
    compaction role is the exception: a summary runs at the summary level
    (``summary_reasoning_effort``), whatever the model is set to for
    conversations, and so does the model a summary falls back to.
    A role never runs Fast: speed is bought per call, so honoring it here would
    multiply one Fast turn across compaction, fetch and every enabled
    subagent. It does run Flex with a Flex turn, which was picked for its
    price (``resolve_clients`` hands the roles the speed they run).

    ``effort_follows`` marks ``reasoning_effort`` as a level a subagent sets
    for itself. Unlike a model's own level it belongs to the subagent, so it
    still applies when the role falls back to the main model. ``own_client``
    is a role that must always be built as a client (see ``_needs_own_client``).
    """

    key: str
    model: str | None
    fallback_to_main: bool = True
    reasoning_effort: str | None = None
    effort_follows: bool = False
    own_client: bool = False


def _summary_effort(model_pref: dict, model: str | None) -> str | None:
    """The level a summary runs ``model`` at, by its own effort ladder."""
    return summary_reasoning_effort(canonical_reasoning_efforts(
        reasoning_block(user_models.model_entry(model_pref, model)).get("efforts")
    ))


def role_registry(config, model_pref, turn_model: str | None = None) -> list[LLMRole]:
    """The compaction and fetch roles to resolve for this request, in order.

    A subagent's roles come from ``subagents.subagent_roles``. Each role
    carries the tuning its own model resolves to, compaction's effort aside
    (see ``LLMRole``). The turn-level override is deliberately not applied: it
    names the model the composer picked, not whichever model a role pins.
    None on a Claude Code row, which a role cannot call: a summary that
    falls back to the turn's model is langalpha's compaction, which a Claude
    Code turn does not run.
    """
    compaction = config.llm.compaction_name
    # A summary written by a model picked for it falls back to the turn's
    # model; one on the turn's own model, to the model the turn falls back to,
    # since the main client would be the model that just failed.
    if turn_model and compaction != turn_model:
        summary_fallback = turn_model
    else:
        summary_fallback = next(iter(config.llm.fallbacks_for(compaction)), None)
    roles = [
        LLMRole(
            "compaction", compaction,
            reasoning_effort=_summary_effort(model_pref, compaction),
        ),
        LLMRole(
            "compaction_fallback", summary_fallback, fallback_to_main=False,
            reasoning_effort=_summary_effort(model_pref, summary_fallback),
        ),
        LLMRole(
            "fetch", config.llm.fetch_name,
            reasoning_effort=resolve_tuning(model_pref, config.llm.fetch_name).reasoning_effort,
        ),
    ]
    return [r for r in roles if r.model and not is_claude_code_model(r.model)]


async def _prefetch_byok_cache(
    user_id: str, config, effective_model: str, model_pref: dict,
    roles: list[LLMRole],
) -> dict[str, dict | None]:
    """Best-effort batch BYOK prefetch → tri-state cache for ``walk_byok_candidates``.

    Gathers candidate provider slugs across the main model, every role model
    (compaction / fetch / subagent), and every fallback model, issues ONE
    ``get_byok_configs_for_providers`` query, and seeds the cache. Pure perf:
    every walk is cache-miss-safe (a slug absent from the cache falls back to a
    direct lookup), so this must never become a correctness dependency. On any
    error returns ``{}`` — each walk then does its own direct lookup (correct,
    just unoptimized).
    """
    from src.llms.llm import LLM as LLMFactory

    try:
        mc = LLMFactory.get_model_config()
        candidate_models = [effective_model]
        candidate_models += [r.model for r in roles if r.model]
        candidate_models += list(config.llm.fallback or [])
        all_slugs: set[str] = set()
        for m in candidate_models:
            src_, cfg = await user_models.classify_model(user_id, m, _pref_cache=model_pref)
            # SYSTEM (models.json) and CUSTOM (user config) both carry a
            # "provider" slug; UNKNOWN carries nothing.
            prov = cfg.get("provider") if src_ != ModelSource.UNKNOWN else None
            if prov:
                all_slugs.update(byok_candidates(prov, mc))
        if not all_slugs:
            return {}
        from src.server.database.api_keys import get_byok_configs_for_providers

        slugs = list(all_slugs)
        configs = await get_byok_configs_for_providers(user_id, slugs)
        return {slug: configs.get(slug) for slug in slugs}
    except Exception:
        logger.warning(
            "[CHAT] BYOK batch prefetch failed; falling back to per-walk lookups",
            exc_info=True,
        )
        return {}


def _stamp(config, client, prompt_guidance: str | None) -> None:
    """Put the turn-shaping facts the factory cannot see on a built client.

    Every client a turn can reach passes through here exactly once, at the
    point it is built. Stamping at prompt-build time instead reached whichever
    single client the prompt builder happened to hold.
    """
    from src.llms.llm import stamp_call_metadata

    stamp_call_metadata(
        client,
        prompt_guidance=prompt_guidance,
        compaction_profile=config.compaction.profile,
    )


async def _resolve_role_clients(
    config, user_id: str, roles: list[LLMRole], model_pref: dict,
    byok_cache: dict, *, is_byok: bool, cache_key: str | None, policy: Policy,
    main_model: str | None = None, speed: str = "standard",
) -> None:
    """Resolve compaction/fetch/subagent role clients onto ``config`` in place.

    Assumes ``config`` is already a copy and ``config.credential_source`` /
    ``config.llm_client`` are set. A keyless role for an OAUTH/BYOK user is
    seeded with a copy of the main client (BYOK-pure), while PLATFORM/NONE users
    store nothing so the cheap name-based path stays -- unless the role is
    tuned or a subagent's, which ``_needs_own_client`` decides. Each role's I/O
    (OAuth check + BYOK walk) runs concurrently; writes happen after the gather
    so the SSE hot path waits one round-trip, not N. A keyless compaction role
    gets ``main_model`` at the summary level instead, so a summary keeps its
    level, and a keyless role with a set effort gets it at that effort.
    """
    # A turn on the user's own key or subscription never moves onto credits.
    platform_ok = not is_own_key_turn(config)

    def _needs_own_client(role: LLMRole) -> bool:
        """Whether this role has to be materialized rather than left to its name.

        A client is what carries tuning here; a bare model name carries none, so
        the cheap name path rebuilds from manifest defaults and drops the role's
        effort. A subagent's name never reaches the manifest at all: the agent
        factory hands a bare string to the chat-model initializer, which knows
        neither the catalog's providers nor its keys. OAUTH/BYOK users are
        excluded because the block below already gives them the main client,
        and a platform client would move a role off the user's own key.
        """
        return (
            role.reasoning_effort is not None or role.own_client or speed != "standard"
        ) and platform_ok

    async def _main_client_at(model: str, effort: str | None):
        """``model`` at ``effort``, on the key the turn itself runs on, or None."""
        try:
            rc = await resolve_model_client(
                user_id, model, is_byok=is_byok, cache_key=cache_key,
                allow_platform_fallback=platform_ok,
                speed=speed, reasoning_effort=effort, policy=policy,
                _pref_cache=model_pref, _byok_cache=byok_cache,
            )
        except Exception:
            logger.warning(
                "[CHAT] No client for %s at %s", model, effort, exc_info=True
            )
            return None
        if rc.client is not None:
            _stamp(config, rc.client, config.prompt_guidance)
        return rc.client

    async def _resolve_one(role: LLMRole):
        try:
            return role, await resolve_model_client(
                user_id, role.model, is_byok=is_byok, cache_key=cache_key,
                allow_platform_fallback=_needs_own_client(role),
                speed=speed,
                reasoning_effort=role.reasoning_effort, policy=policy,
                _pref_cache=model_pref, _byok_cache=byok_cache,
            )
        except Exception:
            logger.error(
                "[CHAT] Failed to resolve role %s model %s, skipping",
                role.key, role.model, exc_info=True,
            )
            return role, None

    # Every role runs the model it names until the main-client fallback below
    # says otherwise, so this is also the answer for the name-based path, where
    # there is no client to carry it.
    for role in roles:
        config.role_prompt_guidance[role.key] = user_models.guidance_for(model_pref, role.model)

    for role, rc in await asyncio.gather(*(_resolve_one(r) for r in roles)):
        if rc is None:
            continue
        if rc.client is not None:
            _stamp(config, rc.client, config.role_prompt_guidance[role.key])
            config.subsidiary_llm_clients[role.key] = rc.client
        elif rc.model_source == ModelSource.CUSTOM:
            logger.warning(
                "[CHAT] Role '%s' model '%s' is a custom model without a usable "
                "BYOK key — falling back to default.",
                role.key, role.model,
            )
        elif rc.model_source == ModelSource.UNKNOWN:
            # ``resolve_llm_config`` already dropped a missing saved model, so
            # this is deployment config or a custom-provider slug with no key.
            logger.warning(
                "[CHAT] Role '%s' model '%s' is in neither the model manifest "
                "nor the user's custom models.",
                role.key, role.model,
            )

    # A subagent's set effort is the user's choice for that subagent, whatever
    # serves it, so a role whose own model got no client runs the main model
    # at that effort before anything coarser. A model's own saved level never
    # moves this way: it is a fact about that model. One client per level
    # serves every role at it; ``client_for_role`` hands each a copy.
    if main_model:
        pending = [
            role for role in roles
            if role.effort_follows
            and role.model != main_model
            and role.key not in config.subsidiary_llm_clients
        ]
        efforts = list(dict.fromkeys(role.reasoning_effort for role in pending))
        at_effort = dict(zip(efforts, await asyncio.gather(
            *(_main_client_at(main_model, effort) for effort in efforts)
        )))
        for role in pending:
            client = at_effort[role.reasoning_effort]
            if client is not None:
                config.subsidiary_llm_clients[role.key] = client
                if config.prompt_guidance:
                    config.role_prompt_guidance[role.key] = config.prompt_guidance

    # BYOK-pure write-time materialization. Gate purely on the credential
    # SIGNAL: by the primitive's invariant OAUTH/BYOK ⟹ llm_client is set, so a
    # main-client copy is safe. PLATFORM/NONE users store nothing → cheap name
    # path stays (a non-BYOK reasoning user's PLATFORM client is NOT copied).
    # The explicit None check makes the invariant a guard, not an assumption.
    if is_own_key_turn(config) and main_model and config.llm_client is not None:
        for role in roles:
            if role.fallback_to_main and role.key not in config.subsidiary_llm_clients:
                summary_client = (
                    await _main_client_at(main_model, _summary_effort(model_pref, main_model))
                    if role.key == "compaction" and main_model
                    else None
                )
                config.subsidiary_llm_clients[role.key] = (
                    summary_client
                    # Never the persistent client itself (``steady_llm_client``).
                    or config.role_base_client().model_copy()
                )
                # The copy runs the MAIN model, so the level resolved for the
                # role's own name stops being the answer for it.
                if config.prompt_guidance:
                    config.role_prompt_guidance[role.key] = config.prompt_guidance
                logger.info(
                    "[CHAT] Role '%s' has no own key; falling back to the user's "
                    "main client (cost shifts to main-model rate).",
                    role.key,
                )


async def _resolve_fallback_clients(
    config, user_id: str, model_pref: dict, byok_cache: dict,
    *, is_byok: bool, cache_key: str | None, policy: Policy,
    reasoning_effort: str | None = None, speed: str = "standard",
) -> None:
    """Resolve ``config.llm.fallback`` names into client instances in place.

    A fallback never mixes our bill with the user's, whoever saved the list.
    On a turn the user's key or subscription pays for, a fallback they hold no
    credential for is skipped rather than built on the platform's key
    (``is_own_key_turn``). On a platform turn a SYSTEM fallback without a
    user key yields a platform client; one the user holds a key for is still
    built on it, for a subagent on their key, and the resilience middleware
    keeps each call to fallbacks its own payer bills. Custom/unknown
    fallbacks without a usable key warn + skip.

    A fallback takes the turn's effort, unlike a role: it stands in for the
    model the request named, so "think harder this turn" still applies. So does
    the turn's ``speed``, but for one thing: Fast was picked at the primary's
    price, so a fallback runs it only where its own settings say Fast too.
    """
    fallback_models = config.llm.fallback or []
    platform_ok = not is_own_key_turn(config)
    # Persistent is the main model's mode on this thread, never a fallback's:
    # a fallback serves subagents too, and a hosted thread runs it only from
    # its first turn.
    if reasoning_effort == PERSISTENT:
        reasoning_effort = None

    async def _resolve_one(model_name: str):
        try:
            tuning = resolve_turn_tuning(
                model_pref, model_name,
                reasoning_effort=reasoning_effort,
            )
            return model_name, await resolve_model_client(
                user_id, model_name, is_byok=is_byok, cache_key=cache_key,
                allow_platform_fallback=platform_ok,
                speed=speed if speed != "fast" or tuning.speed == "fast" else "standard",
                reasoning_effort=tuning.reasoning_effort, policy=policy,
                _pref_cache=model_pref, _byok_cache=byok_cache,
            )
        except Exception:
            logger.error(
                "[CHAT] Failed to resolve fallback model %s, skipping",
                model_name, exc_info=True,
            )
            return model_name, None

    merged_fallbacks = []
    merged_fallback_names = []
    byok_count = 0
    # Resolve concurrently; append in declared order to preserve fallback priority.
    for model_name, fc in await asyncio.gather(
        *(_resolve_one(m) for m in fallback_models)
    ):
        if fc is None:
            continue
        if fc.client is not None:
            # The system prompt is rendered once, from the primary's guidance,
            # and a mid-turn swap to this client does not re-render it. Stamping
            # the fallback's own level would claim scaffolding the turn never
            # applied, which is worse than naming the level it really ran.
            _stamp(config, fc.client, config.prompt_guidance)
            merged_fallbacks.append(fc.client)
            merged_fallback_names.append(model_name)
            if fc.credential_source in (CredentialSource.OAUTH, CredentialSource.BYOK):
                byok_count += 1
        elif fc.model_source == ModelSource.CUSTOM:
            logger.warning(
                "[CHAT] Fallback model '%s' is a custom model without a "
                "usable BYOK key — skipping. Add a key in Settings to enable.",
                model_name,
            )
        elif fc.model_source == ModelSource.UNKNOWN:
            logger.warning(
                "[CHAT] Fallback model '%s' is in neither the model manifest nor "
                "the user's custom models — skipping.",
                model_name,
            )
        elif not platform_ok:
            logger.info(
                "[CHAT] Default fallback model '%s' has no key or subscription "
                "of the user's and would run on the deployment's key; skipping.",
                model_name,
            )
        # else: SYSTEM with no client on a platform turn (a missing platform
        # key) — guard by skipping.

    # Empty is authoritative too: every candidate may have been rejected.
    # Leaving None would let agent construction retry the original names.
    config.fallback_llm_clients = merged_fallbacks
    config.fallback_llm_names = merged_fallback_names
    if byok_count:
        logger.debug(
            f"[CHAT] Resolved {byok_count}/{len(fallback_models)} fallback models via OAuth/BYOK"
        )


async def _stamp_credential_payer(
    config, user_id: str, model_name: str, *, is_byok: bool, model_pref: dict, byok_cache: dict,
    policy: Policy,
) -> None:
    """Record who the main model's credential bills, for a failed turn to name.

    Asked of the same ladder that built the client, from the caches it read,
    so no lookup repeats, as the picker's badge asks it. On the deployment's
    credential only a local server answers from the route (a server on the
    machine is nobody's account, as the badge says); otherwise, or failing
    that, the source does.
    """
    from src.llms.llm import LLM as LLMFactory

    from .payers import route_payer, source_payer  # lazy: payers imports this module

    config.credential_payer = source_payer(config.credential_source)
    own = config.credential_source in (CredentialSource.OAUTH, CredentialSource.BYOK)
    try:
        route = await credential_route(
            user_id, model_name, is_byok=is_byok, policy=policy,
            _pref_cache=model_pref, _byok_cache=byok_cache,
        )
        named = route_payer(route, LLMFactory.get_model_config())
        if named is not None and (own or named.payer == "local"):
            config.credential_payer = named
    except Exception:
        # Naming the account is wording only; the turn runs without it.
        logger.warning("[CHAT] Could not name the credential for %s", model_name, exc_info=True)


async def resolve_clients(
    config, user_id: str, effective_model: str, model_pref: dict,
    subagent_roles: list[LLMRole], *, is_byok: bool, thread_id: str | None,
    reasoning_effort: str | None, speed: str | None, user_defined: bool,
    policy: Policy, use: RunUse = "chat",
) -> None:
    """Build every client this turn can reach, tuned and stamped as it is built.

    Main model, subsidiary roles and fallbacks all go through one primitive, so
    a trace reads the guidance and compaction facts off the client that made
    the call rather than off whichever one a prompt builder happened to hold.

    ``reasoning_effort`` and ``speed`` are the request's own overrides, not
    a settled answer: which model each client runs differs, and a level is
    resolved against the model that will run it. Resolving once for the main
    model and reusing it is how a fallback came to be charged the primary's
    speed.

    ``subagent_roles`` are the roles of the subagents this build compiles;
    the role list is built here because both things that read it, the BYOK
    prefetch and the role resolver, are below this line.
    """
    if reasoning_effort == PERSISTENT:
        from src.llms.llm import LLM as LLMFactory

        if LLMFactory.get_model_config().get_persistent_mode(effective_model) is None:
            # A thread kept on persistent across a switch to a model without
            # it runs that model's own level, as the composer shows.
            reasoning_effort = None
    main_tuning = resolve_turn_tuning(
        model_pref, effective_model,
        reasoning_effort=reasoning_effort, speed=speed, use=use,
    )
    # The run's one speed: every client below runs it, or Standard.
    config.run_speed = speed = main_tuning.speed
    roles = [*role_registry(config, model_pref, effective_model), *subagent_roles]

    # STEP 0 — best-effort batch BYOK prefetch (pure perf; see helper docstring).
    byok_cache: dict[str, dict | None] = (
        await _prefetch_byok_cache(user_id, config, effective_model, model_pref, roles)
        if is_byok
        else {}
    )

    # Main model — single primitive call. OAuth-first → BYOK → platform fallback
    # (only when allow_platform_fallback and the model is SYSTEM).
    # A non-credentialed request that tunes the model gets an eager platform
    # client (tagged PLATFORM), since a client is what carries tuning; an
    # untuned one leaves llm_client=None (NONE) for the lazy OSS path, which
    # builds from the name. An OAuth-required HTTPException propagates.
    main = await resolve_model_client(
        user_id, effective_model, is_byok=is_byok, cache_key=thread_id,
        reasoning_effort=main_tuning.reasoning_effort,
        speed=speed,
        allow_platform_fallback=bool(main_tuning.reasoning_effort) or speed != "standard",
        policy=policy,
        _pref_cache=model_pref, _byok_cache=byok_cache,
    )
    # Always store credential_source (even NONE) — single source of truth
    # downstream (credit gate, materialization gate, billing signal).
    config.credential_source = main.credential_source
    await _stamp_credential_payer(
        config, user_id, effective_model, is_byok=is_byok,
        model_pref=model_pref, byok_cache=byok_cache, policy=policy,
    )
    if main.client is not None:
        _stamp(config, main.client, config.prompt_guidance)
        config.llm_client = main.client
        if (main.client.metadata or {}).get("reasoning_effort") == PERSISTENT:
            # The same model on the same key and speed at the level the
            # person's Settings give it, for every role that would otherwise
            # copy the persistent client.
            steady = await resolve_model_client(
                user_id, effective_model, is_byok=is_byok, cache_key=thread_id,
                reasoning_effort=resolve_tuning(model_pref, effective_model).reasoning_effort,
                speed=speed,
                allow_platform_fallback=True, policy=policy,
                _pref_cache=model_pref, _byok_cache=byok_cache,
            )
            if steady.client is not None:
                _stamp(config, steady.client, config.prompt_guidance)
                if config.credential_payer and config.credential_payer.payer == "credits":
                    # Persistent runs on the person's own key or sign-in (or
                    # a self-hosted server's own key), never on credits: there
                    # the turn runs at the Settings level, as the composer shows.
                    config.llm_client = steady.client
                else:
                    config.steady_llm_client = steady.client
        # What Fast costs is the person's own turn's to pay: roles that would
        # copy the client run it off Fast (``LLMRole``).
        unhurried = without_fast(config.role_base_client())
        if unhurried is not None:
            config.steady_llm_client = unhurried
    elif user_defined:
        # Custom model selected but no usable key — fail loud with a CTA.
        raise_byok_key_required(effective_model)

    # Stash on config so the lazy ``AgentConfig.get_llm_client()`` path forwards
    # it to ``create_llm`` when no client was pre-built.
    if thread_id and config.cache_key != thread_id:
        config.cache_key = thread_id

    # Subsidiary role clients (compaction / fetch / subagent:*) + BYOK-pure
    # materialization, and fallback models. Both resolve through the primitive
    # and write disjoint config fields (subsidiary_llm_clients vs
    # fallback_llm_clients), so they run concurrently. A Claude Code turn's
    # own model is no client to lend a role: each role keeps the model it names.
    await asyncio.gather(
        _resolve_role_clients(
            config, user_id, roles, model_pref, byok_cache,
            is_byok=is_byok, cache_key=thread_id, policy=policy,
            main_model=None if is_claude_code_model(effective_model) else effective_model,
            speed=helper_speed(speed),
        ),
        _resolve_fallback_clients(
            config, user_id, model_pref, byok_cache,
            is_byok=is_byok, cache_key=thread_id, policy=policy,
            reasoning_effort=reasoning_effort, speed=speed,
        ),
    )
