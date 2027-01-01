"""User Management API Router — user profile and preferences endpoints."""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi import File, UploadFile
from pydantic import BaseModel, Field
from src.llms.preferences import (
    MOVED_MODEL_KEYS,
    PROFILE_FIELDS,
    TuningError,
    validate_tuning,
)
from src.utils.refusals import refused
from src.utils.storage import MAX_UPLOAD_SIZE, get_public_url, upload_bytes

from src.server.auth.jwt_bearer import get_current_auth_info, AuthInfo
from src.server.database.onboarding_progress import (
    get_onboarding_progress,
    patch_onboarding_progress,
)
from src.server.database.pool import get_db_connection
from src.server.dependencies.principal import CurrentPrincipal, ReadUserId
from src.server.database.user import (
    PreferenceChanged,
    backfill_user_name as db_backfill_user_name,
    refresh_sign_in as db_refresh_sign_in,
    claim_legacy_user,
    create_user as db_create_user,
    create_user_from_auth,
    delete_user_preferences as db_delete_user_preferences,
    get_user as db_get_user,
    get_user_preferences as db_get_user_preferences,
    lock_user_preferences as db_lock_user_preferences,
    get_user_with_preferences,
    invalidate_user_prefs_cache,
    invalidate_user_profile_cache,
    update_user as db_update_user,
    upsert_user_preferences,
)
from src.server.services.account_providers import kept_email_providers
from src.server.services.llm.config import BACKGROUND_FOLLOWS
from src.server.services.llm.custom_catalog import (
    refuse_custom_model_endpoints,
    validate_custom_models,
    validate_custom_providers,
)
from src.server.services.llm.payers import ModelPayer, model_payers
from src.server.services.llm.thread_model import (
    DEFAULT_MODEL_KEYS,
    DEFAULT_MODEL_SCOPES,
    carry_default_change,
)
from src.server.services.llm.user_models import model_preference_of
from src.server.services.claude_code.plan import credits_unknown
from src.server.services.onboarding import maybe_complete_onboarding
from src.server.models.onboarding import (
    ACCOUNT_SETUP_KEY,
    OnboardingProgressPatch,
    OnboardingProgressResponse,
)
from src.server.models.profile_vocabulary import STRUCTURED_PREFERENCES, check_profile
from src.server.models.user import (
    OrganizationResponse,
    PolicyResponse,
    UserPreferencesResponse,
    UserPreferencesUpdate,
    UserPreferencesUpdateResponse,
    UserProfileFields,
    UserResponse,
    UserUpdate,
    UserWithPreferencesResponse,
)
from src.server.utils.uploads import read_capped
from src.server.utils.api import (
    AnyStateServiceUserId,
    AnyStateUserId,
    CurrentUserId,
    handle_api_exceptions,
    raise_not_found,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Users"])


# ==================== Auth Sync ====================


class AuthSyncRequest(BaseModel):
    # Accepted and ignored: the account's email is the signed token's, since
    # anyone can put any address in a body.
    email: Optional[str] = None
    name: Optional[str] = None
    avatar_url: Optional[str] = None
    # As ``UserProfileFields`` bounds it, the column's width: a longer one is
    # refused here, before the sync writes anything.
    timezone: Optional[str] = Field(None, max_length=100)
    locale: Optional[str] = None


class AuthPrincipalResponse(BaseModel):
    user_id: str
    auth: Literal["session", "service", "oauth", "pat", "computer"]
    client_id: Optional[str] = None
    scopes: list[str]
    # The computer a computer's token belongs to.
    computer_id: Optional[str] = None


@router.get("/auth/principal", response_model=AuthPrincipalResponse)
async def get_auth_principal(principal: CurrentPrincipal):
    """Who is calling and, for a token, what it may do. Every token reaches
    it, whatever its scopes, so a client can show who it signed in as."""
    return AuthPrincipalResponse(
        user_id=principal.user_id,
        auth=principal.auth,
        client_id=principal.client_id,
        scopes=list(principal.scopes),
        computer_id=principal.computer_id,
    )


class CliAuthResponse(BaseModel):
    # False on a server that asks no credential (oss mode).
    auth_required: bool
    # Where `la login` signs in, the issuer's discovery document beside it;
    # null when this server takes no sign-in from the CLI.
    issuer: Optional[str] = None
    client_id: Optional[str] = None
    # What `la login` asks the issuer for besides who the user is: the API
    # scopes where this server reads them from the token itself, none where
    # the platform grants them from the user's consent and plan.
    scopes: list[str]
    personal_access_tokens: bool


@router.get("/auth/cli", response_model=CliAuthResponse)
async def get_cli_auth():
    """How the ``la`` CLI signs in to this server. Public: the CLI asks before
    it holds any credential."""
    from src.config.env import PLATFORM_SERVICE_URL, OAUTH_CLI_CLIENT_ID, OAUTH_RESOURCE_ISSUER
    from src.config.settings import HOST_MODE
    from src.server.auth.oauth_resource import oauth_resource_enabled
    from src.server.services.cli_tokens import SCOPES

    signs_in = oauth_resource_enabled() and bool(OAUTH_CLI_CLIENT_ID)
    return CliAuthResponse(
        auth_required=HOST_MODE != "oss",
        issuer=OAUTH_RESOURCE_ISSUER if signs_in else None,
        client_id=OAUTH_CLI_CLIENT_ID if signs_in else None,
        scopes=[] if PLATFORM_SERVICE_URL else list(SCOPES),
        personal_access_tokens=bool(PLATFORM_SERVICE_URL),
    )


def _note_replaced_email(
    user_id: str,
    auth_provider: Optional[str],
    existing: Dict[str, Any],
    written: Optional[Dict[str, Any]],
    kept: frozenset[str],
) -> None:
    """Say so when a sign-in replaced the address of an account recorded
    under another provider than the sign-in's, one no pack on disk declares.
    An operator sees it for an account whose pack was removed from disk,
    which goes back to taking its sign-in's address, and for an account
    whose recorded provider differs from its sign-in's for any other reason.
    The write stands."""
    provider = existing.get("auth_provider")
    old = existing.get("email")
    if (
        written is None
        or not provider
        or provider == auth_provider
        or provider in kept
        or not (old and old.strip())
        or written.get("email") == old
    ):
        return
    refused(
        logger,
        "users.email_replaced",
        "A sign-in replaced the address of account %s, recorded under another "
        "sign-in provider, %r",
        user_id,
        provider,
        key=user_id,
    )


def _sign_in_name(name: str | None) -> str | None:
    """The name a sign-in brings, or None for a blank one."""
    return (name or "").strip()[:255] or None


async def _fill_missing_name(user_id: str, stored: str | None, sign_in: str | None) -> None:
    """Give an account with no name (one a sign-in that carried none made)
    the name this sign-in brings, such as a linked Google identity's.
    Settings never saves a blank name, so a blank one is never a choice."""
    if (name := _sign_in_name(sign_in)) and not (stored or "").strip():
        if await db_backfill_user_name(user_id, name, replacing=stored):
            await invalidate_user_profile_cache(user_id)


@router.post("/auth/sync", response_model=UserWithPreferencesResponse)
@handle_api_exceptions("sync user", logger)
async def sync_user(
    body: AuthSyncRequest,
    auth_info: AuthInfo = Depends(get_current_auth_info),
):
    """
    Sync Supabase user to backend after OAuth/email login.

    Three cases: existing UUID match (backfill auth_provider/timezone, refresh
    email), a pre-sign-in row registered under the token's email (re-keyed to
    the UUID, ``claim_legacy_user``), or new user (create with auth_provider).
    The email is the signed token's, never the body's; an account a pack
    wrote under a provider it declares keeps the email the pack gave it
    (``src.server.services.account_providers``).
    ``locale`` is never backfilled here — NULL means "no explicit preference".
    """
    user_id = auth_info.user_id
    auth_provider = auth_info.auth_provider
    email = auth_info.email
    if body.email and body.email.strip().lower() != (email or "").lower():
        refused(
            logger,
            "users.body_email",
            "Ignored the email in user %s's sign-in sync: the account's email is the "
            "signed token's, %s",
            user_id,
            "which differs" if email else "which carries none or marks it unconfirmed",
            key=user_id,
        )

    # 1. Already exists by UUID?
    existing = await db_get_user(user_id)
    if existing:
        updates = {}

        # Lazy-backfill NULL fields. Deliberately skip `locale` — that column
        # encodes the user's explicit Settings preference. A NULL row means
        # "no preference; use browser locale via the frontend detector".
        if body.timezone and not existing.get("timezone"):
            updates["timezone"] = body.timezone
        await _fill_missing_name(user_id, existing.get("name"), body.name)
        # The sign-in server owns the address of an account it signed up, so
        # a change made there arrives here; the provider is backfilled where
        # the row has none. An account a pack wrote under a provider it
        # declares got its address from the pack, and keeps it. The read
        # above only skips a write that would change nothing: the write
        # decides on the row as it stands, so a pack's write that lands
        # in between is never overwritten.
        kept = kept_email_providers()
        if (auth_provider and not existing.get("auth_provider")) or (
            email
            and email != existing.get("email")
            and existing.get("auth_provider") not in kept
        ):
            written = await db_refresh_sign_in(
                user_id,
                email=email or None,
                auth_provider=auth_provider or None,
                email_kept_for=kept,
            )
            _note_replaced_email(user_id, auth_provider, existing, written, kept)

        # Throttle last_login_at writes — only update if stale (>1 hour)
        last_login = existing.get("last_login_at")
        now = datetime.now(tz=last_login.tzinfo if last_login else None)
        if not last_login or (now - last_login).total_seconds() > 3600:
            updates["last_login_at"] = now

        if updates:
            await db_update_user(user_id=user_id, **updates)

        result = await get_user_with_preferences(user_id)
        if not result:
            raise_not_found("User")
        user_resp = UserResponse.model_validate(result["user"])
        pref_resp = None
        if result.get("preferences"):
            pref_resp = UserPreferencesResponse.model_validate(result["preferences"])
        return UserWithPreferencesResponse(user=user_resp, preferences=pref_resp)

    # 2. A pre-sign-in account registered under the token's email?
    if email and (claimed := await claim_legacy_user(email, user_id, auth_provider)):
        await _fill_missing_name(user_id, claimed.get("name"), body.name)
        result = await get_user_with_preferences(user_id)
        if not result:
            raise_not_found("User")
        user_resp = UserResponse.model_validate(result["user"])
        pref_resp = None
        if result.get("preferences"):
            pref_resp = UserPreferencesResponse.model_validate(result["preferences"])
        return UserWithPreferencesResponse(user=user_resp, preferences=pref_resp)

    # 3. Brand-new user. `locale` is left NULL — only set when the user
    # explicitly picks a language in Settings. The frontend detector handles
    # browser-locale and English-fallback at render time.
    user = await create_user_from_auth(
        user_id=user_id,
        email=email,
        name=_sign_in_name(body.name),
        avatar_url=body.avatar_url,
        auth_provider=auth_provider,
        timezone=body.timezone,
        locale=None,
        # A row a pack wrote since the read above keeps its address.
        email_kept_for=kept_email_providers(),
    )
    user_resp = UserResponse.model_validate(user)
    return UserWithPreferencesResponse(user=user_resp, preferences=None)


# ==================== User CRUD ====================


@router.post("/users", response_model=UserResponse, status_code=201)
@handle_api_exceptions("create user", logger, conflict_on_value_error=True)
async def create_user(
    request: UserProfileFields,
    user_id: CurrentUserId,
):
    """Create a new user. Raises 409 if user_id already exists.

    The row has no email until ``/auth/sync`` copies the signed token's.
    """
    user = await db_create_user(
        user_id=user_id,
        name=request.name,
        avatar_url=request.avatar_url,
        timezone=request.timezone,
        locale=request.locale,
    )

    logger.info(f"Created user {user_id}")
    return UserResponse.model_validate(user)


@router.get("/users/me", response_model=UserWithPreferencesResponse)
@handle_api_exceptions("get user", logger)
async def get_current_user(
    user_id: AnyStateUserId,
    refresh_tier: bool = Query(False, description="Bust cached platform tier (use after invitation redemption)"),
):
    """Get current user profile and preferences.

    Set ``refresh_tier=true`` to bust the cached platform tier (e.g. after
    invitation redemption). Access tier and plan display name are cached 5 min.
    While the platform is unreachable they are its last answer, and 503 when
    it has given none, unless the account is known to be suspended, which is
    answered with no access. A suspended account still gets its answer, which
    is how a client learns it is suspended (``organization.suspended``).
    """
    result = await get_user_with_preferences(user_id)

    if not result:
        raise_not_found("User")

    user_response = UserResponse.model_validate(result["user"])

    # Populate platform membership: access tier + plan display name.
    # Both fields share a single Redis cache entry (5 min TTL) so this never
    # costs more than one platform-service round-trip per user per 5 minutes.
    from src.server.services.platform_client import quota_service_unavailable
    from src.server.services.membership import read_membership, plan_unknown
    membership = await read_membership(user_id, refresh=refresh_tier)
    # Read after the membership, so a refresh above is what it sees.
    from src.server.services.account import read_standing

    standing = await read_standing(user_id)
    if plan_unknown(membership):
        # A tier written here is one the web acts on, so with nothing on
        # record a 503 leaves a client on what it already holds. A suspended
        # account is answered all the same, with no access (-1): the web's
        # setup gate then asks the routes the suspension refuses, and sends
        # no one to setup on a refused read.
        if not standing.suspended:
            raise quota_service_unavailable()
    else:
        user_response.access_tier = int(membership.get("access_tier", -1))
        user_response.plan_display_name = membership.get("plan_display_name")
    account = standing.account
    if account is not None and account.org is not None:
        user_response.organization = OrganizationResponse(
            id=account.org.id, name=account.org.name, suspended=account.org.suspended,
            teams=[{"id": t.id, "name": t.name, "role": t.role} for t in account.teams],
        )
    elif standing.suspended:
        # Only the hint is known: the organization is not, its suspension is.
        user_response.organization = OrganizationResponse(suspended=True)
    if standing.policy is not None:
        user_response.policy = PolicyResponse.model_validate(standing.policy.for_client())
    from src.server.services.llm.config import deployment_serves_default

    user_response.deployment_serves = deployment_serves_default()

    preferences_response = None
    if result["preferences"]:
        preferences_response = UserPreferencesResponse.model_validate(result["preferences"])

    return UserWithPreferencesResponse(
        user=user_response,
        preferences=preferences_response,
    )


@router.post("/users/me/membership-changed", status_code=204)
async def membership_changed(
    user_id: AnyStateServiceUserId, request: Request
) -> None:
    """The auth service's notice that the user's plan or organization changed.

    Service token only. The user's next read asks the auth service again, so
    someone removed from an organization does not keep it for the five
    minutes the membership is cached. Send it once the change is visible to
    ``/api/auth/validate``. An account the change suspended has what it runs
    stopped, after the answer and never failing it, and so does someone the
    change left unable to use a shared workspace, for what they run there.

    The body may be ``{"suspended": true}`` or ``{"suspended": false}``, the
    account's suspension after the change, which holds while the auth service
    cannot be asked again; anything else says nothing about it.
    """
    from src.server.services.account import on_membership_changed
    from src.server.services.membership import teams_door_open

    suspended = await _notice_suspended(request) if teams_door_open() else None
    change = await on_membership_changed(user_id, suspended)
    if change.stop_if_suspended:
        from src.server.services.runs.account_stop import stop_if_suspended_soon

        stop_if_suspended_soon(user_id, change.epoch)
    if change.check_shared:
        from src.server.services.shared_workspaces.feed import publish_reach_changed
        from src.server.services.shared_workspaces.turns import (
            stop_shared_work_if_gone_soon,
        )

        stop_shared_work_if_gone_soon(user_id, change.epoch)
        # A team change moves no workspace's row, so no workspace event
        # tells their open feeds; this one does.
        await publish_reach_changed(user_id)


# The hint is a few bytes; a body past this is not one, and is not read on.
_NOTICE_BODY_LIMIT = 1024


async def _notice_suspended(request: Request) -> Optional[bool]:
    # Nothing about the body may fail the notice: a body that cannot be read
    # or parsed (cut off, too deep for the parser) carries no hint.
    try:
        raw = b""
        async for chunk in request.stream():
            raw += chunk
            if len(raw) > _NOTICE_BODY_LIMIT:
                return None
        body = json.loads(raw or b"null")
    except Exception:
        return None
    if isinstance(body, dict) and isinstance(body.get("suspended"), bool):
        return body["suspended"]
    return None


@router.put("/users/me", response_model=UserWithPreferencesResponse)
@handle_api_exceptions("update user", logger)
async def update_current_user(
    request: UserUpdate,
    user_id: CurrentUserId,
):
    """Update current user profile fields (not preferences). Partial update."""
    existing = await db_get_user(user_id)
    if not existing:
        raise_not_found("User")

    user = await db_update_user(
        user_id=user_id,
        name=request.name,
        avatar_url=request.avatar_url,
        timezone=request.timezone,
        locale=request.locale,
        onboarding_completed=request.onboarding_completed,
        personalization_completed=request.personalization_completed,
        computer_choice=request.computer_choice,
    )
    if request.computer_choice is not None:
        logger.info(f"User {user_id} chose to work on {request.computer_choice}")

    await invalidate_user_profile_cache(user_id)

    if not user:
        raise_not_found("User")

    preferences = await db_get_user_preferences(user_id)

    user_response = UserResponse.model_validate(user)
    preferences_response = None
    if preferences:
        preferences_response = UserPreferencesResponse.model_validate(preferences)

    logger.info(f"Updated user {user_id}")
    return UserWithPreferencesResponse(
        user=user_response,
        preferences=preferences_response,
    )


@router.get("/users/me/preferences", response_model=UserPreferencesResponse)
@handle_api_exceptions("get preferences", logger)
async def get_preferences(user_id: CurrentUserId):
    """Get user preferences. Raises 404 if user or preferences are not found."""
    user = await db_get_user(user_id)
    if not user:
        raise_not_found("User")

    preferences = await db_get_user_preferences(user_id)
    if not preferences:
        raise_not_found("Preferences")

    return UserPreferencesResponse.model_validate(preferences)


# The keys that moved out of ``other_preference``. Read on input only, to
# re-route a stale client's write; drop with the resolver's legacy read.
LEGACY_MODEL_KEYS = frozenset(MOVED_MODEL_KEYS)

#: The Background model's and the speed's preference keys before their rename
#: -> after. No reader looks under the old names, so a write to one is refused
#: rather than stored, and the client that sent it learns to reload.
RENAMED_MODEL_KEYS = {
    "preferred_flash_model": "preferred_background_model",
    "flash_follows": "background_follows",
    "fast_mode": "speed",
}


def _tuning_400(exc: TuningError) -> HTTPException:
    """The 400 for a tuning value the stored shape does not allow.

    ``TuningError`` already leads its message with the offending field, so the
    detail does not repeat ``exc.field``.
    """
    return HTTPException(status_code=400, detail=str(exc))


def _effective_model_preference(stored: dict, patch: dict) -> dict:
    """The column as it will look once this patch lands, one level deep.

    A cross-key invariant has to hold on the merged state: a patch that only
    deletes a provider names no model at all, so checking the request body alone
    lets it through and leaves a dangling reference behind it.
    """
    merged = dict(stored)
    for key, value in patch.items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = value
    return merged


def _validate_model_tuning(model_pref: dict, effective: dict) -> None:
    """Check tuning on both levels — account-wide and per model. Raises 400.

    The account level is checked against the global vocabulary because it is
    chosen with no model in hand and clamped per model at resolve time; a
    profile is checked against its own model's ladder, which is the whole point
    of the per-model layer.
    """
    from src.llms.model_spec import canonical_reasoning_efforts, reasoning_block
    from src.server.services.llm.user_models import model_entry

    try:
        validate_tuning(model_pref, where="model_preference")

        profiles = model_pref.get("profiles")
        if profiles is None:
            return
        if not isinstance(profiles, dict):
            raise HTTPException(
                status_code=400, detail="profiles must be an object keyed by model name"
            )

        for model, profile in profiles.items():
            if profile is None:  # deletes the model's profile
                continue
            if not isinstance(profile, dict):
                raise HTTPException(
                    status_code=400, detail=f"profiles[{model}] must be an object"
                )
            # Anything outside the tuning set is a typo that would sit in the
            # row forever doing nothing, so it is rejected at the boundary.
            unknown = set(profile) - set(PROFILE_FIELDS)
            if unknown:
                raise HTTPException(
                    status_code=400,
                    detail=f"profiles[{model}]: unknown settings {sorted(unknown)}; "
                           f"allowed: {sorted(PROFILE_FIELDS)}",
                )
            # One entry, resolved the way the resolver resolves it: a custom
            # model shadows a built-in of the same name, so reading the
            # manifest first would check a shadowed ladder the turn never runs.
            entry = model_entry(effective, model) or {}
            efforts = list(canonical_reasoning_efforts(reasoning_block(entry).get("efforts")))
            validate_tuning(profile, where=f"profiles[{model}]", reasoning_efforts=efforts)
    except TuningError as exc:
        raise _tuning_400(exc) from exc


def _clear_unhonored_efforts(
    model_pref: dict, effective: dict, stored_profiles: dict | None
) -> None:
    """Drop stored efforts the changed catalog no longer offers, in this write.

    ``custom_models`` is the one thing that can narrow a ladder under a profile
    the patch never mentions, and nothing else revisits those, so the level
    would sit in Settings naming a step no turn runs.
    """
    from src.llms.model_spec import canonical_reasoning_efforts, reasoning_block
    from src.server.services.llm.user_models import model_entry

    # Merged by hand: ``_effective_model_preference`` replaces ``profiles``
    # wholesale, so a patch carrying its own would hide the stored ones this
    # exists to reach.
    merged = {**(stored_profiles or {}), **(model_pref.get("profiles") or {})}
    for model, profile in merged.items():
        if not isinstance(profile, dict):
            continue  # already a delete
        effort = profile.get("reasoning_effort")
        if effort is None:
            continue
        entry = model_entry(effective, model) or {}
        if effort in canonical_reasoning_efforts(reasoning_block(entry).get("efforts")):
            continue
        patch = model_pref.setdefault("profiles", {})
        patch[model] = {**(patch.get(model) or {}), "reasoning_effort": None}


def _refuse_renamed_model_keys(*bags: dict | None) -> None:
    """Refuse a key in ``RENAMED_MODEL_KEYS``, in either bag it was once read
    from or a model's profile, naming the key that replaced it."""
    profiles = [
        each for bag in bags if isinstance(found := (bag or {}).get("profiles"), dict)
        for each in found.values() if isinstance(each, dict)
    ]
    for bag in (*bags, *profiles):
        for old, new in RENAMED_MODEL_KEYS.items():
            if bag and old in bag:
                raise HTTPException(
                    status_code=400, detail=f"{old} was renamed to {new}"
                )


def _refuse_server_owned_keys(other_pref: dict | None, model_pref: dict | None) -> None:
    """Refuse ``feature_overrides``, which only the server writes: a user sets
    a feature through PUT /features, which refuses the gates they may not set
    (a ``grant`` among them). Refuse the account setup stamp
    (``ACCOUNT_SETUP_KEY``) too, set or cleared: /users/me/onboarding reads it
    as the time the hosted onboarding finished, which a user's write could fake
    or erase."""
    if any(bag and "feature_overrides" in bag for bag in (other_pref, model_pref)):
        raise HTTPException(status_code=422, detail="feature_overrides is set through /api/v1/features.")
    if other_pref and ACCOUNT_SETUP_KEY in other_pref:
        raise HTTPException(status_code=422, detail=f"{ACCOUNT_SETUP_KEY} is not a user preference.")


def _validate_default_model_choices(model_pref: dict) -> None:
    """Refuse a ``default_model_scope`` or ``background_follows`` no reader
    acts on. None = key deletion."""
    for key, allowed in (
        ("default_model_scope", DEFAULT_MODEL_SCOPES),
        ("background_follows", BACKGROUND_FOLLOWS),
    ):
        value = model_pref.get(key)
        if value is not None and (not isinstance(value, str) or value not in allowed):
            raise HTTPException(
                status_code=400, detail=f"{key} must be one of {sorted(allowed)}"
            )


def _validate_subagents_default(other_pref: dict) -> None:
    """Refuse a non-boolean ``subagents_default``, which the gate would read as on."""
    value = other_pref.get("subagents_default")
    if value is not None and not isinstance(value, bool):
        raise HTTPException(
            status_code=400, detail="subagents_default must be true, false, or null"
        )


async def _refuse_new_own_models(user_id: str, model_pref: dict, stored: dict) -> None:
    """Refuse adding a custom model or custom provider the user's policy does
    not allow. Removing one, or changing one already saved, stays open."""
    def added(key: str) -> bool:
        before = {e.get("name") for e in stored.get(key) or () if isinstance(e, dict)}
        return any(
            isinstance(e, dict) and e.get("name") not in before
            for e in model_pref.get(key) or ()
        )

    if not (added("custom_models") or added("custom_providers")):
        return
    from src.server.services.policy import OWN_API_KEYS
    from src.server.services.account import require_policy

    (await require_policy(user_id)).require(OWN_API_KEYS, "Connecting a custom model or provider")


def _sets_structured_key(patches: dict[str, dict | None]) -> bool:
    return any(
        (patch or {}).get(key) is not None
        for column, patch in patches.items()
        for key in STRUCTURED_PREFERENCES[column]
    )


@router.put("/users/me/preferences", response_model=UserPreferencesUpdateResponse)
@handle_api_exceptions("update preferences", logger)
async def update_preferences(
    request: UserPreferencesUpdate,
    user_id: CurrentUserId,
):
    """Update user preferences (partial, JSONB merge). Raises 404 if user not found.

    A write that changes the default model also moves the threads still on the
    old one when ``apply_default_to`` (or, without it, the saved
    ``default_model_scope``) says ``existing_threads``; the response counts them.

    ``expect_other_preference`` makes the write conditional on the values its
    client read, for a key written whole: a 409 ``preference_changed`` tells
    the client to read again rather than overwrite another device's change.
    """
    user = await db_get_user(user_id)
    if not user:
        raise_not_found("User")

    # Convert Pydantic models to dicts for JSONB storage.
    # Use exclude_unset=True (not exclude_none=True) so explicitly-sent null
    # values are preserved — the DB layer reads None as a key deletion.
    risk_pref = request.risk_preference.model_dump(exclude_unset=True) if request.risk_preference else None
    investment_pref = request.investment_preference.model_dump(exclude_unset=True) if request.investment_preference else None
    agent_pref = request.agent_preference.model_dump(exclude_unset=True) if request.agent_preference else None
    other_pref = request.other_preference.model_dump(exclude_unset=True) if request.other_preference else None
    model_pref = request.model_preference.model_dump(exclude_unset=True) if request.model_preference else None

    _refuse_renamed_model_keys(model_pref, other_pref)
    _refuse_server_owned_keys(other_pref, model_pref)

    # The model keys live in their own column now. A client still
    # sending them under other_preference is honored for one release so an old
    # tab does not silently drop the user's settings on the floor.
    if other_pref:
        legacy = {k: other_pref.pop(k) for k in list(other_pref) if k in LEGACY_MODEL_KEYS}
        if legacy:
            model_pref = {**legacy, **(model_pref or {})}

    profile = {
        "risk_preference": risk_pref,
        "investment_preference": investment_pref,
        "agent_preference": agent_pref,
    }
    sets_structured = _sets_structured_key(profile)

    stored = await db_get_user_preferences(user_id) if model_pref else None

    if model_pref:
        stored_model_pref = (stored or {}).get("model_preference") or {}
        effective = _effective_model_preference(stored_model_pref, model_pref)

        # Providers before models: a model names the provider it runs on.
        if model_pref.get("custom_providers") is not None:
            validate_custom_providers(model_pref["custom_providers"], stored_model_pref)

        # Checked against the merged catalog rather than the request, because a
        # patch that only drops a provider names no model and would otherwise
        # skip this. ``effective`` holds the request's own list by reference, so
        # the normalization this does still reaches the row.
        if "custom_models" in model_pref or "custom_providers" in model_pref:
            validate_custom_models(
                effective.get("custom_models") or [],
                effective.get("custom_providers") or [],
                stored_model_pref,
            )

        await _refuse_new_own_models(user_id, model_pref, stored_model_pref)

        if model_pref.get("custom_models"):
            await refuse_custom_model_endpoints(
                model_pref["custom_models"], stored_model_pref.get("custom_models")
            )

        _validate_model_tuning(model_pref, effective)
        _validate_default_model_choices(model_pref)

        # After validation, so a bad level in the patch still gets its 400 and
        # only levels already in the row are cleared.
        if "custom_models" in model_pref:
            _clear_unhonored_efforts(
                model_pref, effective, stored_model_pref.get("profiles")
            )

    # Validate search_provider / search_depth if present (None = key deletion,
    # allowed). Shape validation only — tier gating happens at resolve time.
    if other_pref and (
        other_pref.get("search_provider") is not None
        or other_pref.get("search_depth") is not None
    ):
        from src.tools.web.manifest import (
            CAPABILITY_SEARCH,
            providers_with_capability,
            search_levels,
        )

        providers = providers_with_capability(CAPABILITY_SEARCH)

        sp = other_pref.get("search_provider")
        if sp is not None and (not isinstance(sp, str) or sp not in providers):
            raise HTTPException(
                status_code=400,
                detail=f"search_provider must be one of {sorted(providers)}",
            )

        sd = other_pref.get("search_depth")
        if sd is not None:
            # Depth names are provider-scoped: validate against the provider
            # in this payload, or any provider when none is being set (the
            # effective provider isn't known at write time).
            valid_depths = search_levels(sp)
            if not isinstance(sd, str) or sd not in valid_depths:
                raise HTTPException(
                    status_code=400,
                    detail=f"search_depth must be one of {sorted(valid_depths)}",
                )

    if other_pref:
        _validate_subagents_default(other_pref)

    # Only a write naming a default key can move threads off the old default.
    changes_default = bool(model_pref) and any(
        key in model_pref for key in DEFAULT_MODEL_KEYS
    )

    # One transaction under the profile lock: the default a write replaces is
    # read where no other write can move it, and the threads move with the
    # write or not at all, so a failed move leaves nothing a retry cannot redo.
    threads_reassigned = 0
    try:
        async with get_db_connection() as conn, conn.transaction():
            # One read under the lock serves the default move and the profile
            # check. A structured key is checked against the row the write
            # replaces as well as its vocabulary, because a value the row
            # already holds passes whatever it is. That exemption only holds
            # against the row read here: a read before the lock can be
            # overtaken by another write, and the old value would then be
            # written back over a newer valid one.
            locked = (
                await db_lock_user_preferences(user_id, conn=conn)
                if changes_default or sets_structured
                else None
            )
            before = locked if changes_default else None
            if sets_structured:
                # Every value outside its vocabulary, in any column, in one
                # 422, so a form can mark them all at once. Raising here rolls
                # the transaction back with nothing written.
                profile, problems = check_profile(profile, locked)
                if problems:
                    raise HTTPException(
                        status_code=422,
                        detail="; ".join(f"{path}: {message}" for path, message in problems),
                    )
                risk_pref, investment_pref, agent_pref = (
                    profile["risk_preference"],
                    profile["investment_preference"],
                    profile["agent_preference"],
                )
            preferences = await upsert_user_preferences(
                user_id=user_id,
                risk_preference=risk_pref,
                investment_preference=investment_pref,
                agent_preference=agent_pref,
                other_preference=other_pref,
                model_preference=model_pref,
                conn=conn,
                expect_other_preference=request.expect_other_preference,
            )
            if (other_pref or {}).get("claude_code_plan_out") == "credits":
                await credits_unknown(user_id, conn=conn)
            if changes_default:
                threads_reassigned = await carry_default_change(
                    user_id,
                    before=model_preference_of(before),
                    after=model_preference_of(preferences),
                    apply_to=request.apply_default_to,
                    conn=conn,
                )
    except TuningError as exc:
        raise _tuning_400(exc) from exc
    except PreferenceChanged as exc:
        # The client reads the row again and rebuilds its write on it.
        raise HTTPException(
            status_code=409,
            detail={
                "code": "preference_changed",
                "message": "Preferences changed since they were read",
                "keys": exc.keys,
            },
        ) from None

    await invalidate_user_prefs_cache(user_id)
    await invalidate_user_profile_cache(user_id)

    await maybe_complete_onboarding(user_id)

    logger.info(f"Updated preferences for user {user_id}")
    return UserPreferencesUpdateResponse.model_validate(
        {**preferences, "threads_reassigned": threads_reassigned}
    )

@router.delete("/users/me/preferences", status_code=200)
@handle_api_exceptions("delete preferences", logger)
async def delete_preferences(user_id: CurrentUserId):
    """Clear the user's investing answers and agent settings, and reset
    onboarding_completed to false. Keep their model settings, feature
    switches, server grants and account setup stamp."""
    user = await db_get_user(user_id)
    if not user:
        raise_not_found("User")

    await db_delete_user_preferences(user_id)
    await invalidate_user_prefs_cache(user_id)
    await invalidate_user_profile_cache(user_id)
    await db_update_user(user_id=user_id, onboarding_completed=False)

    logger.info(f"Cleared preferences and reset onboarding for user {user_id}")
    return {"success": True, "message": "Preferences cleared"}


@router.get("/users/me/onboarding", response_model=OnboardingProgressResponse)
@handle_api_exceptions("get onboarding progress", logger)
async def get_onboarding(user_id: CurrentUserId):
    """Every field null for a user who has not started: no row is written until one is."""
    return await _onboarding_response(user_id, await get_onboarding_progress(user_id))


@router.patch("/users/me/onboarding", response_model=OnboardingProgressResponse)
@handle_api_exceptions("update onboarding progress", logger)
async def patch_onboarding(request: OnboardingProgressPatch, user_id: CurrentUserId):
    """Write only the keys sent; an explicit null clears one. Each onboarding
    surface writes its own keys of one record, so none may overwrite what
    another left out."""
    row = await patch_onboarding_progress(
        user_id, {key: getattr(request, key) for key in request.model_fields_set}
    )
    if row is None:
        raise_not_found("User")
    return await _onboarding_response(user_id, row)


async def _onboarding_response(
    user_id: str, row: Optional[Dict[str, Any]]
) -> OnboardingProgressResponse:
    """The record beside the stamp set when the account's hosted onboarding
    finished, read from preferences without the cache, which could hide a
    fresh stamp for a day from a gate that waits on it."""
    preferences = await db_get_user_preferences(user_id, cached=False) or {}
    stamp = (preferences.get("other_preference") or {}).get(ACCOUNT_SETUP_KEY)
    try:
        at = datetime.fromisoformat(stamp) if isinstance(stamp, str) else None
    except ValueError:
        at = None
    if at is not None and at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return OnboardingProgressResponse.model_validate(
        {**(row or {}), "account_setup_completed_at": at}
    )


class UserModelsResponse(BaseModel):
    models: list[ModelPayer]


@router.get(
    "/users/me/models",
    response_model=UserModelsResponse,
    response_model_exclude_unset=True,
)
async def list_my_models(user_id: ReadUserId):
    """The models this user can pick and who pays for each, for the ``la``
    CLI's model list. ``/api/v1/models`` is the deployment's catalog, the same
    for everyone, and cannot say whose key or plan a model runs on. A row
    leaves out what it has no answer for (``plan``, ``signed_in``, ``needs``)."""
    return UserModelsResponse(models=await model_payers(user_id))


@router.post("/users/me/avatar", response_model=dict)
@handle_api_exceptions("upload avatar", logger)
async def upload_avatar(
    user_id: CurrentUserId,
    file: UploadFile = File(...),
):
    """Upload user avatar to R2 storage and update avatar_url. Returns ``{"avatar_url": "..."}``."""
    user = await db_get_user(user_id)
    if not user:
        raise_not_found("User")

    # Validate file type
    allowed_types = {"image/jpeg", "image/png", "image/gif", "image/webp"}
    if file.content_type not in allowed_types:
        from fastapi import HTTPException
        raise HTTPException(status_code=400, detail=f"Invalid file type: {file.content_type}")

    content = await read_capped(file, MAX_UPLOAD_SIZE)

    # Generate R2 key: avatars/{user_id}.{ext}
    ext = file.filename.split(".")[-1] if file.filename and "." in file.filename else "png"
    key = f"avatars/{user_id}.{ext}"

    # upload_bytes is a synchronous boto3 call; offload it so it doesn't block
    # the event loop during the network round-trip to object storage.
    success = await asyncio.to_thread(upload_bytes, key, content, content_type=file.content_type)
    if not success:
        from fastapi import HTTPException
        raise HTTPException(status_code=500, detail="Failed to upload avatar")

    avatar_url = get_public_url(key)
    await db_update_user(user_id=user_id, avatar_url=avatar_url)

    logger.info(f"Uploaded avatar for user {user_id}: {avatar_url}")
    return {"avatar_url": avatar_url}