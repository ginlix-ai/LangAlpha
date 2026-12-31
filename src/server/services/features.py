"""Per-user feature-flag resolution and overrides.

User overrides live under ``user_preferences.other_preference.feature_overrides``
— the server-managed JSONB bag that is deliberately excluded from the agent's
sandbox view, so the LLM can never edit a flag. Feature checks use committed
overrides even if Redis invalidation fails. Writes merge
under the profile lock and invalidate the cache. Plan gates use the platform
access tier (Redis-cached, fetched only when a plan-gated feature exists).
The organization tier comes from ``services.account``, which reads nothing
unless the deployment enables ``teams``; while it cannot say which
organization a user is in, every feature resolves off for that user.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel

from src.config import settings
from src.config.features import (
    USER_CONTROLLABLE_GATES,
    FeatureCategory,
    FeatureGate,
    FeatureGuide,
    effective_flags,
    feature_catalog,
    has_plan_gated_features,
    org_value,
    system_flag,
)
from src.server.services import account as accounts
from src.server.services import membership
from src.server.services.account_contract import Account, Org
from src.server.services.policy import Policy
from src.server.database.pool import get_db_connection
from src.server.database.user import (
    get_user,
    get_user_preferences,
    invalidate_user_prefs_cache,
    lock_user_preferences,
    read_feature_overrides,
    upsert_user_preferences,
    users_with_feature_override,
)
from src.server.database import shared_workspaces as shared_rows
from src.server.database.shared_workspaces import SharedRow, is_holder

logger = logging.getLogger(__name__)


class FeatureState(BaseModel):
    """Resolved state of one cataloged feature, shaped for the API.

    The service owns this shape (it builds it); the router imports it for its
    response envelope so the wire contract is declared once.
    """

    key: str
    label: str
    description: str
    #: How Experiments lists it, and what it shows a user deciding (``FeatureSpec``).
    category: FeatureCategory | None = None
    preview: bool = False
    guide: FeatureGuide | None = None
    enabled: bool
    gate: Literal["none", "opt_in", "opt_out", "plan", "grant"]
    min_tier: int | None = None
    user_override: bool | None = None
    #: Where the user turns it on, when not in Experiments (``FeatureSpec.home``).
    home: Literal["model_access"] | None = None
    #: The user's organization decided this one, so the user cannot change it.
    set_by_organization: bool = False
    #: Features this one depends on (``FeatureSpec.requires``): it is off
    #: wherever any of them is.
    requires: list[str] = []


#: The feature that lets a user size a computer themselves.
OWN_SIZES = "computer_sizes"


class UnknownFeatureError(KeyError):
    """The feature key is not in the code catalog."""


class FeatureNotOverridableError(PermissionError):
    """The feature's gate does not accept per-user overrides."""


class FeatureNotGrantedError(PermissionError):
    """The feature's gate is not one a user is given it through."""


class UnknownUserError(KeyError):
    """No user has the id."""


class FeatureSetByOrganizationError(FeatureNotOverridableError):
    """The user's organization has turned the feature off."""


class FeatureOffFailed(RuntimeError):
    """What has to end before the feature is off for the user did not, so
    the override was not saved."""


def _overrides_from(prefs: dict[str, Any] | None) -> dict[str, Any]:
    other = (prefs or {}).get("other_preference") or {}
    overrides = other.get("feature_overrides")
    return dict(overrides) if isinstance(overrides, dict) else {}


async def _access_tier(user_id: str) -> int | None:
    """Platform access tier for plan gates; None when nothing needs it.

    Skipped entirely unless a plan-gated feature exists and we're in platform
    mode — ``effective_flags`` bypasses plan gates outside platform mode.
    """
    if not has_plan_gated_features() or not settings.multi_user():
        return None
    if is_holder(user_id):
        # No plan: a plan-gated feature reads off for a holder.
        return None
    tier = await membership.access_tier(user_id)
    # -1 is no access, which a plan gate reads as no plan at all.
    return tier if tier is not None and tier >= 0 else None


async def _platform_context(user_id: str) -> tuple[Account | None, int | None]:
    """The user's account and access tier.

    Asked in turn, not together: on a cold cache the account read fills the
    membership entry the tier read then finds, so the two never send the auth
    service two requests for one user.
    """
    account = await accounts.account_for(user_id)
    return account, await _access_tier(user_id)


def _resolve(
    overrides: dict[str, Any], account: Account | None, access_tier: int | None
) -> dict[str, bool]:
    """Every feature for one user; all off while the account is unknown, since
    any of them might be one the organization turned off."""
    # ``account_for`` is the door, so it alone decides ``teams``, whatever a
    # deployment sets as its gate. Forced inside the resolution rather than
    # after it, so a feature that requires ``teams`` follows the door too.
    return effective_flags(
        overrides,
        access_tier=access_tier,
        org_features=account.features if account is not None else None,
        account_unknown=account is None,
        forced={"teams": account is not None and account.org is not None},
    )


async def effective_flags_for_user(
    user_id: str, overrides: dict[str, Any] | None = None
) -> dict[str, bool]:
    """Resolved feature map for one user; ``overrides`` skips the prefs read
    when the caller already holds a fresh snapshot of the overrides. Every
    feature reads off while the user's account is unknown."""
    if overrides is None:
        overrides, (account, access_tier) = await asyncio.gather(
            read_feature_overrides(user_id), _platform_context(user_id)
        )
    else:
        account, access_tier = await _platform_context(user_id)
    return _resolve(overrides, account, access_tier)


async def user_feature_enabled(user_id: str, key: str) -> bool:
    """Effective flag for one user; unknown keys resolve False."""
    return (await effective_flags_for_user(user_id)).get(key, False)


async def user_feature_enabled_or(user_id: str, key: str, *, on_error: bool) -> bool:
    """:func:`user_feature_enabled` for a caller that has to act either way:
    a failed read answers ``on_error``, which the caller picks by which
    mistake costs less, running what the user turned off or skipping what
    they left on."""
    try:
        return await user_feature_enabled(user_id, key)
    except Exception:
        logger.warning(
            "[Features] %s read failed; taking it as %s", key, on_error, exc_info=True
        )
        return on_error


async def flags_for_account(
    user_id: str, account: Account | None
) -> dict[str, bool]:
    """:func:`effective_flags_for_user` for an account the caller has already
    read through ``account_for``, so the membership is not read twice."""
    overrides = await read_feature_overrides(user_id)
    return _resolve(overrides, account, await _access_tier(user_id))


async def feature_enabled_for_account(
    user_id: str, key: str, account: Account | None
) -> bool:
    """:func:`flags_for_account` for one feature."""
    return (await flags_for_account(user_id, account)).get(key, False)


def org_flags(account: Account) -> dict[str, bool]:
    """Every feature as ``account``'s organization grants it, none of the
    person's own settings and no plan: what a shared workspace's holder,
    which has neither, reads through one of the organization's members."""
    return _resolve({}, account, None)


#: How many of a shared workspace's people are read at once to find one who
#: speaks for its organization (``shared_org_flags``).
_HOLDER_VIEWS = 5
#: The most of those who started its threads read after its listed people.
_HOLDER_STARTERS = 20


def _speaks_for(account: Account, shared: SharedRow) -> bool:
    org = account.org
    return (
        org is not None
        and org.id == shared.org_id
        and not org.suspended
        and not account.suspended
    )


async def shared_org_flags(
    shared: SharedRow, *, sender: str | None = None
) -> dict[str, bool] | None:
    """Every feature as the organization of the shared workspace ``shared``
    grants it: what its holder, which has no account the auth service knows,
    reads. Read through the account of one of the workspace's people active
    in that organization (``org_flags``): ``sender`` first, a turn's sender,
    whose account its request has already read, so a turn reads no member
    list; then whoever made the workspace, then its members, a few at a time
    past those who left; then whoever started its latest threads, which
    reaches the people of a workspace open to everyone or naming a team whom
    no row lists. Empty (every feature off) with the teams door shut or none
    of them active there, which is also what a suspended organization reads;
    None when no account could be read."""
    if not membership.teams_door_open():
        return {}
    unknown = False
    tried: set[str] = set()
    if sender is not None and not is_holder(sender):
        account = await accounts.account_for(sender)
        if account is not None and _speaks_for(account, shared):
            return org_flags(account)
        unknown = account is None
        tried.add(sender)

    async def listed() -> list[str]:
        return [shared.created_by] + [
            r["user_id"] for r in await shared_rows.list_members(shared.workspace_id)
        ]

    async def starters() -> list[str]:
        return await shared_rows.thread_starters(shared.workspace_id, _HOLDER_STARTERS)

    for source in (listed, starters):
        people = [p for p in dict.fromkeys(await source()) if p not in tried]
        tried.update(people)
        for at in range(0, len(people), _HOLDER_VIEWS):
            batch = people[at : at + _HOLDER_VIEWS]
            for account in await asyncio.gather(*map(accounts.account_for, batch)):
                if account is None:
                    unknown = True
                elif _speaks_for(account, shared):
                    return org_flags(account)
    return None if unknown else {}


async def owner_flags(
    owner_id: str, *, shared: SharedRow | None = None, sender: str | None = None
) -> dict[str, bool] | None:
    """Every feature of the computer owner ``owner_id``, resolved as the
    server resolves the account's; for a shared workspace's holder, as its
    organization grants them (``shared_org_flags``, through ``sender`` first,
    and from ``shared``, the holder's row, when the caller holds it). None
    while that cannot be told because no account could be read, where
    ``effective_flags_for_user`` would read every feature off."""
    if is_holder(owner_id):
        if shared is None:
            shared = await shared_rows.shared_of_holder(owner_id)
            if shared is None:
                return {}
        return await shared_org_flags(shared, sender=sender)
    overrides, (account, access_tier) = await asyncio.gather(
        read_feature_overrides(owner_id), _platform_context(owner_id)
    )
    if account is None:
        return None
    return _resolve(overrides, account, access_tier)


@dataclass(frozen=True)
class Member:
    """An active member of an organization, as :func:`org_member` reads one."""

    account: Account
    org: Org
    policy: Policy


async def org_member(
    user_id: str, feature: str | None = None, *, recheck: bool = False
) -> Member | None:
    """The user as an active member of an organization that allows ``teams``,
    with ``feature`` on for them when one is named. None for an account in no
    organization, a suspended one, the feature off, and with the door shut,
    which reads nothing. Raises the 503 while the account cannot be read.
    ``recheck`` asks the auth service past the cached entry, for a grant
    about to be acted on (``read_standing``), and counts only its answer: the
    last one on record standing in for it raises the 503 too."""
    if not membership.teams_door_open():
        return None
    standing = await accounts.read_standing(user_id, recheck=recheck, answered_only=recheck)
    account = standing.account
    if account is None:
        raise accounts.AccountUnknown()
    if account.org is None or account.suspended:
        return None
    if feature is not None and not await feature_enabled_for_account(
        user_id, feature, account
    ):
        return None
    return Member(account, account.org, standing.policy)


async def list_user_features(user_id: str) -> list[FeatureState]:
    """Resolved state of every cataloged feature, shaped for the API.

    Kill-switched features (deployment ``enabled: false``) are omitted — the
    catalog contract is that the kill switch hides every surface, and a listed
    entry would render a Settings toggle that can never turn on.
    """
    overrides, (account, access_tier) = await asyncio.gather(
        read_feature_overrides(user_id), _platform_context(user_id)
    )
    return _feature_states(overrides, account, access_tier)


def _feature_states(
    overrides: dict[str, Any], account: Account | None, access_tier: int | None
) -> list[FeatureState]:
    resolved = _resolve(overrides, account, access_tier)
    org_features = account.features if account is not None else None
    features = []
    for key, spec in feature_catalog().items():
        flag = system_flag(key)
        if not flag.enabled:
            continue
        override = overrides.get(key)
        user_controllable = flag.gate in USER_CONTROLLABLE_GATES
        org = org_value(org_features, key)
        features.append(
            FeatureState(
                key=key,
                label=spec.label,
                description=spec.description,
                category=spec.category,
                preview=spec.preview,
                guide=spec.guide,
                enabled=resolved[key],
                gate=flag.gate.value,
                min_tier=flag.min_tier,
                home=spec.home,
                requires=list(spec.requires),
                user_override=(
                    override
                    if user_controllable and isinstance(override, bool)
                    else None
                ),
                set_by_organization=(
                    org is False or (org is True and flag.gate is FeatureGate.GRANT)
                ),
            )
        )
    return features


async def _get_skills_prefs(user_id: str) -> dict[str, Any]:
    """Read the server-managed ``other_preference.skills`` from cached preferences."""
    prefs = await get_user_preferences(user_id)
    other = (prefs or {}).get("other_preference") or {}
    skills = other.get("skills")
    return dict(skills) if isinstance(skills, dict) else {}


async def _write_skills_prefs(user_id: str, skills: dict[str, Any]) -> None:
    """Rewrite the whole ``skills`` sub-dict (the JSONB merge in
    ``upsert_user_preferences`` is one-level shallow, so a partial write would
    drop sibling keys); an emptied dict deletes the key outright."""
    await upsert_user_preferences(
        user_id, other_preference={"skills": skills or None}
    )
    await invalidate_user_prefs_cache(user_id)


def _parse_disabled(skills: dict[str, Any]) -> set[str]:
    raw = skills.get("disabled_builtins")
    if not isinstance(raw, list):
        return set()
    return {str(name) for name in raw}


async def get_disabled_builtin_skills(user_id: str) -> frozenset[str]:
    """Builtin skills this user has switched off."""
    return frozenset(_parse_disabled(await _get_skills_prefs(user_id)))


async def set_builtin_skill_disabled(
    user_id: str, name: str, disabled: bool
) -> frozenset[str]:
    """Set or clear one builtin skill's per-user disable; return the new set."""
    skills = await _get_skills_prefs(user_id)
    current = _parse_disabled(skills)
    if disabled:
        current.add(name)
    else:
        current.discard(name)
    if current:
        skills["disabled_builtins"] = sorted(current)
    else:
        skills.pop("disabled_builtins", None)
    await _write_skills_prefs(user_id, skills)
    return frozenset(current)


async def get_skill_command_overrides(user_id: str) -> dict[str, str]:
    """Per-user platform-skill command renames: skill name → alias.

    An alias REPLACES the registry command as the trigger; user/workspace
    skill aliases live on their rows instead.
    """
    overrides = (await _get_skills_prefs(user_id)).get("command_overrides")
    if not isinstance(overrides, dict):
        return {}
    return {str(k): str(v) for k, v in overrides.items() if v}


async def set_skill_command_override(
    user_id: str, name: str, command: str | None
) -> dict[str, str]:
    """Set (or clear, with None) one platform skill's command alias; return
    the new override map. Collision/charset checks are the caller's job."""
    skills = await _get_skills_prefs(user_id)
    overrides = skills.get("command_overrides")
    overrides = dict(overrides) if isinstance(overrides, dict) else {}
    if command is None:
        overrides.pop(name, None)
    else:
        overrides[name] = command
    if overrides:
        skills["command_overrides"] = overrides
    else:
        skills.pop("command_overrides", None)
    await _write_skills_prefs(user_id, skills)
    return {str(k): str(v) for k, v in overrides.items()}


def _apply_override(overrides: dict[str, Any], key: str, enabled: bool | None) -> None:
    if enabled is None:
        overrides.pop(key, None)
    else:
        overrides[key] = enabled


async def set_feature_override(
    user_id: str, key: str, enabled: bool | None
) -> list[FeatureState]:
    """Set (or clear, with ``None``) a user's override and return the new state.

    Only ``opt_in``/``opt_out`` gates accept overrides, and not one the
    user's organization has turned off. The whole
    ``feature_overrides`` sub-dict is rewritten because the JSONB merge in
    ``upsert_user_preferences`` is shallow; an emptied dict deletes the key
    outright (``None`` value = per-key delete in the DB layer).
    """
    if key not in feature_catalog():
        raise UnknownFeatureError(key)
    if system_flag(key).gate not in USER_CONTROLLABLE_GATES:
        raise FeatureNotOverridableError(key)
    # An unknown account does not refuse: the setting is the user's to keep,
    # and the organization's off still wins wherever the flag is resolved.
    account, access_tier = await _platform_context(user_id)
    if account is not None and org_value(account.features, key) is False:
        raise FeatureSetByOrganizationError(key)

    overrides = await _save_override(user_id, key, enabled)
    # Use the snapshot this write committed. A second read could fail or
    # see a later re-enable and skip cancellation of the old wakeups.
    states = _feature_states(overrides, account, access_tier)
    if not any(s.enabled for s in states if s.key == key):
        await _run_feature_off_hooks(user_id, key)
    return states


async def _save_override(user_id: str, key: str, enabled: bool | None) -> dict[str, Any]:
    """Write one override and return them all as committed."""
    await _before_feature_save(user_id, key, enabled)
    # Read and merge under the same lock even when the user has no row yet.
    async with get_db_connection() as conn, conn.transaction():
        prefs = await lock_user_preferences(user_id, conn=conn)
        overrides = _overrides_from(prefs)
        _apply_override(overrides, key, enabled)
        await upsert_user_preferences(
            user_id, other_preference={"feature_overrides": overrides or None}, conn=conn
        )
    await invalidate_user_prefs_cache(user_id)
    return overrides


def _require_grant_gate(key: str) -> None:
    if key not in feature_catalog():
        raise UnknownFeatureError(key)
    if system_flag(key).gate is not FeatureGate.GRANT:
        raise FeatureNotGrantedError(key)


async def set_feature_grant(user_id: str, key: str, granted: bool) -> None:
    """Give one user a ``grant`` feature, or take it back. An organization's
    own answer for the feature still wins over it."""
    _require_grant_gate(key)
    if await get_user(user_id) is None:
        raise UnknownUserError(user_id)
    await _save_override(user_id, key, True if granted else None)
    if not granted and not await user_feature_enabled(user_id, key):
        await _run_feature_off_hooks(user_id, key)


async def list_feature_grants(key: str) -> list[str]:
    """The ids of everyone a ``grant`` feature was given to by name."""
    _require_grant_gate(key)
    return await users_with_feature_override(key)


# Per feature, what ends the work a user's setting no longer allows once it
# resolves off: a feature whose open work would otherwise outlive the
# setting registers here at startup, as an outbox executor registers its
# hook type.
_FEATURE_OFF_HOOKS: dict[str, list[Callable[[str], Awaitable[None]]]] = {}
# Those whose work nothing later could tell apart from work the setting
# allows, so the override is saved only once they finish.
_FEATURE_BEFORE_OFF_HOOKS: dict[str, list[Callable[[str], Awaitable[None]]]] = {}


def register_feature_off_hook(
    key: str, hook: Callable[[str], Awaitable[None]], *, before_save: bool = False
) -> None:
    """Run ``hook(user_id)`` each time a user's override leaves ``key`` off:
    once it is saved, best effort, or with ``before_save`` before it is,
    where a failure saves no override (``FeatureOffFailed``). Idempotent for
    the same function."""
    registry = _FEATURE_BEFORE_OFF_HOOKS if before_save else _FEATURE_OFF_HOOKS
    hooks = registry.setdefault(key, [])
    if hook not in hooks:
        hooks.append(hook)


async def _before_feature_save(user_id: str, key: str, enabled: bool | None) -> None:
    """Hooks may write preferences. Run them before taking the profile lock
    and discard the snapshot they used to decide whether to stop work."""
    before = _FEATURE_BEFORE_OFF_HOOKS.get(key, ())
    if not before:
        return
    proposed = await read_feature_overrides(user_id)
    _apply_override(proposed, key, enabled)
    if (await effective_flags_for_user(user_id, proposed)).get(key, False):
        return
    try:
        for hook in before:
            await hook(user_id)
    except Exception as exc:
        logger.warning(
            "[Features] off hook for %s failed before save user_id=%s",
            key,
            user_id,
            exc_info=True,
        )
        raise FeatureOffFailed(key) from exc


async def _run_feature_off_hooks(user_id: str, key: str) -> None:
    """Best effort once the override is saved: a feature reads its setting
    again where its work runs, and ends there what a failure here leaves."""
    for hook in _FEATURE_OFF_HOOKS.get(key, ()):
        try:
            await hook(user_id)
        except Exception:
            logger.warning(
                "[Features] off hook for %s failed user_id=%s",
                key,
                user_id,
                exc_info=True,
            )
