"""
API utilities for FastAPI routers.

Provides common patterns for exception handling and authentication.
"""

import functools
import hmac
import inspect
import logging
import os
import re
from dataclasses import dataclass
from typing import Annotated, Callable, Optional, TypeVar
from urllib.parse import parse_qs

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from src.config.settings import HOST_MODE, LOCAL_DEV_USER_ID
from src.observability.private_errors import failure
from src.server.auth import owner_requests
from src.server.auth.jwt_bearer import _decode_token
from src.utils.refusals import refused

# Type variable for generic return type preservation
T = TypeVar("T")
# Named apart from the ``logger`` that callers pass to the helpers below.
_logger = logging.getLogger(__name__)

_optional_bearer = HTTPBearer(auto_error=False)
_SERVICE_TOKEN = os.getenv("INTERNAL_SERVICE_TOKEN", "")
_SERVICE_ROLLOVER_TOKEN = os.getenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", "")


def service_token_matches(
    candidate: str, secret: str, rollover: str = "", *, request: Request | None = None
) -> bool:
    """Constant-time check that a client-supplied service token equals ``secret``
    or ``rollover`` (``INTERNAL_SERVICE_ROLLOVER_TOKEN``), a second value
    accepted but never sent, so the token can be changed one service at a time.

    Compares as UTF-8 bytes: ``hmac.compare_digest`` raises ``TypeError`` on
    non-ASCII ``str`` and header values arrive latin-1-decoded, so a non-ASCII
    token must not 500. An empty ``candidate`` or ``secret`` (service auth
    unconfigured, or no header sent) is never a match; a ``secret`` or
    ``rollover`` that is blank after stripping is unset and matches nothing.
    A match on ``rollover`` alone logs the route of ``request``, so an
    operator sees what still sends that value.
    """
    if not (secret.strip() and candidate):
        return False
    given = candidate.encode("utf-8")
    # Both compares run whichever value was sent, so the time taken does not
    # tell which one matched.
    on_secret = hmac.compare_digest(given, secret.encode("utf-8"))
    on_rollover = hmac.compare_digest(given, rollover.encode("utf-8"))
    on_rollover &= bool(rollover.strip())
    if on_rollover and not on_secret:
        route = _route_of(request)
        refused(
            _logger,
            "auth.service_token_rollover",
            "Accepted INTERNAL_SERVICE_ROLLOVER_TOKEN rather than "
            "INTERNAL_SERVICE_TOKEN on %s: its caller still sends that value, so "
            "keep the rollover until these lines stop",
            route,
            key=route,
        )
    return on_secret or on_rollover


def is_server_request(request: Request | None) -> bool:
    """Whether the server sent *request* itself: it carries the service token,
    or oss mode has no token configured to check, which trusts the
    self-dispatch, from anything the owner fallback would answer
    (``owner_requests``). No request is an in-process call, which is the
    server's own only on that oss path. Both read at call time."""
    from src.config import settings

    token = os.getenv("INTERNAL_SERVICE_TOKEN", "")
    rollover = os.getenv("INTERNAL_SERVICE_ROLLOVER_TOKEN", "")
    sent = request.headers.get("X-Service-Token", "") if request else ""
    trusted = (
        settings.HOST_MODE == "oss"
        and not token.strip()
        and (request is None or owner_requests.is_owner(request.scope))
    )
    return service_token_matches(sent, token, rollover, request=request) or trusted


def _service_token_user_id(request: Request) -> tuple[bool, Optional[str]]:
    """Resolve a service-to-service caller from the request headers.

    Returns ``(matched, user_id)``:
      - ``matched`` is ``True`` only when a valid ``X-Service-Token`` is present
        (a present-but-wrong token raises 401). ``user_id`` is then the
        ``X-User-Id`` header, which MAY be ``None`` (a token-only privileged
        caller).
      - ``matched`` is ``False`` when service auth is not in play (no
        ``INTERNAL_SERVICE_TOKEN`` configured, or no ``X-Service-Token`` header);
        the caller falls through to the normal auth path.

    Shared by ``get_current_user_id`` (which then requires ``X-User-Id``) and
    ``get_stamp_auth`` (which tolerates its absence).
    """
    if not _SERVICE_TOKEN.strip():
        return False, None
    token = request.headers.get("X-Service-Token")
    if not token:
        return False, None
    if not service_token_matches(
        token, _SERVICE_TOKEN, _SERVICE_ROLLOVER_TOKEN, request=request
    ):
        raise HTTPException(status_code=401, detail="Invalid service token")
    user_id = request.headers.get("X-User-Id")
    refuse_holder_credential(user_id)
    return True, user_id


def refuse_holder_credential(user_id: Optional[str]) -> None:
    """Refuse (401) a credential that names a shared workspace's holder: an
    account that is not a person, which nobody may act as."""
    # Late: the database package's pool imports this module's package.
    from src.server.database.shared_workspaces import is_holder

    if is_holder(user_id):
        raise HTTPException(status_code=401, detail="Invalid credential")


_CALLER = "caller"


@dataclass(frozen=True)
class Caller:
    """Who the request's credential named and how, kept on the request so a
    record made deeper down, or by an exception handler, can say who acted
    without each route passing it along."""

    user_id: str
    auth: str
    client_id: Optional[str] = None


def note_caller(
    request: Request, user_id: str, auth: str, client_id: Optional[str] = None
) -> None:
    request.scope.setdefault("state", {})[_CALLER] = Caller(user_id, auth, client_id)


def caller_of(scope) -> Optional[Caller]:
    """The caller ``note_caller`` kept for this request, or None."""
    caller = (scope.get("state") or {}).get(_CALLER)
    return caller if isinstance(caller, Caller) else None


_ADMITTED = "admitted_user"


async def admit_caller(request: Request, user_id: str) -> None:
    """Refuse a suspended account's request (403) once its user is known.

    Every resolver of a user's credential calls this, so no route serving
    what an account holds can be reached by a suspended one; the few a
    client needs to learn that state resolve through ``*_any_state``
    instead. Once a request, however many resolvers it runs.
    """
    from src.server.services.account import admit
    from src.server.services.membership import teams_door_open

    if not teams_door_open():
        return
    state = request.scope.setdefault("state", {})
    if state.get(_ADMITTED) == user_id:
        return
    await admit(user_id)
    state[_ADMITTED] = user_id


async def get_current_user_id(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
) -> str:
    """
    FastAPI dependency to extract user ID.

    When Supabase auth is disabled (``SUPABASE_URL`` unset), returns the
    configured local user ID (``AUTH_USER_ID`` env var, default ``local-dev-user``).

    When auth is enabled, requires a valid Bearer JWT (Supabase). A
    suspended account is refused (``admit_caller``).
    """
    user_id = await get_user_id_any_state(request, credentials)
    await admit_caller(request, user_id)
    return user_id


async def get_user_id_any_state(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
) -> str:
    """:func:`get_current_user_id` for a suspended account too: only for the
    routes a client needs to learn the account's state."""
    # Service-to-service auth (only active if INTERNAL_SERVICE_TOKEN is set)
    matched, user_id = _service_token_user_id(request)
    if matched:
        if not user_id:
            raise HTTPException(status_code=401, detail="Missing X-User-Id")
        note_caller(request, user_id, "service")
        return user_id

    if HOST_MODE == "oss":
        owner_requests.refuse_unless_owner(request.scope)
        note_caller(request, LOCAL_DEV_USER_ID, "session")
        return LOCAL_DEV_USER_ID

    if credentials is None:
        raise HTTPException(status_code=401, detail="Missing authentication")

    user_id = (await _decode_token(credentials.credentials)).user_id
    refuse_holder_credential(user_id)
    note_caller(request, user_id, "session")
    return user_id


# Annotated type for cleaner endpoint signatures
CurrentUserId = Annotated[str, Depends(get_current_user_id)]
AnyStateUserId = Annotated[str, Depends(get_user_id_any_state)]


async def get_service_user_id(request: Request) -> str:
    """The ``X-User-Id`` of a service-to-service call, for routes no user's
    own credential may reach (401 for any other caller)."""
    user_id = await get_service_user_id_any_state(request)
    await admit_caller(request, user_id)
    return user_id


async def get_service_user_id_any_state(request: Request) -> str:
    """:func:`get_service_user_id` for a suspended account too: for the
    notice that tells this server an account's state changed."""
    matched, user_id = _service_token_user_id(request)
    if not matched:
        raise HTTPException(status_code=401, detail="Service authentication required")
    if not user_id:
        raise HTTPException(status_code=401, detail="Missing X-User-Id")
    note_caller(request, user_id, "service")
    return user_id


ServiceUserId = Annotated[str, Depends(get_service_user_id)]
AnyStateServiceUserId = Annotated[str, Depends(get_service_user_id_any_state)]


async def require_service_caller(request: Request) -> None:
    """For routes only another service calls on no user's behalf: a valid
    service token with no ``X-User-Id``, refused (401) for any other caller,
    a service acting for a user included, since such a route answers for
    every user at once."""
    matched, user_id = _service_token_user_id(request)
    if not matched:
        raise HTTPException(status_code=401, detail="Service authentication required")
    if user_id:
        raise HTTPException(status_code=401, detail="This route takes no X-User-Id")


ServiceCaller = Depends(require_service_caller)


def _route_of(request: Request) -> str:
    """The matched route's path template, for a log line: never the raw path,
    whose ids and codes are the caller's."""
    scope = getattr(request, "scope", None) or {}
    return getattr(scope.get("route"), "path", None) or "an unmatched route"


async def refuse_service_token(request: Request) -> None:
    """For the vault's routes, a person's own surface: 403 for a request
    carrying the service token (a wrong one is the resolver's 401), so a
    leaked token cannot read every user's secrets."""
    # Late: the principal module imports this one.
    from src.server.dependencies.principal import forbidden

    matched, user_id = _service_token_user_id(request)
    if matched:
        route = _route_of(request)
        refused(
            _logger,
            "vault.service_token",
            "Refused the service token on %s (X-User-Id %s): vault secrets are "
            "reached only by the signed-in user",
            route,
            user_id,
            key=(user_id, route),
        )
        raise forbidden("Vault secrets are reached only by the signed-in user")


async def get_optional_user_id(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
) -> Optional[str]:
    """Like ``get_current_user_id`` but resolves to ``None`` when no credential
    is presented, instead of 401.

    For endpoints that serve an anonymous baseline and a richer per-user view
    (e.g. the skills list). A *present but invalid* credential still 401s —
    only genuine absence is anonymous.
    """
    matched, user_id = _service_token_user_id(request)
    if not matched:
        if HOST_MODE == "oss" and owner_requests.is_owner(request.scope):
            user_id = LOCAL_DEV_USER_ID
        elif credentials is None:
            return None
        else:
            user_id = (await _decode_token(credentials.credentials)).user_id
            refuse_holder_credential(user_id)
    if user_id:
        await admit_caller(request, user_id)
    return user_id


# The resolved user id, or None for an anonymous caller.
OptionalUserId = Annotated[Optional[str], Depends(get_optional_user_id)]


@dataclass(frozen=True)
class Viewer:
    """Who is looking at a public page, as far as their credential could say.

    ``unconfirmed`` holds the 503 from a credential that arrived while the
    signing keys could not be fetched. That viewer may be the owner, so a page
    must not tell them a link does not exist.
    """

    user_id: Optional[str]
    unconfirmed: Optional[HTTPException] = None
    #: The credential named a suspended account, read as anonymous: a page
    #: that would ask an anonymous visitor to sign in tells it not found.
    suspended: bool = False


async def get_viewer(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
) -> Viewer:
    """Like ``get_optional_user_id``, but a credential it cannot confirm reads as anonymous.

    For public pages that also have an owner's view: a visitor whose session
    expired, or who arrives while the signing keys cannot be fetched, must
    still get the public answer.
    """
    from src.server.services.account import AccountSuspended

    try:
        return Viewer(await get_optional_user_id(request, credentials))
    except AccountSuspended:
        # The owner's view is out of reach; the public one is anyone's.
        return Viewer(None, suspended=True)
    except HTTPException as e:
        if e.status_code == 401:
            return Viewer(None)
        if e.status_code == 503:
            return Viewer(None, unconfirmed=e)
        raise


PageViewer = Annotated[Viewer, Depends(get_viewer)]


async def get_stamp_auth(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
) -> Optional[str]:
    """Auth resolver for the external-id stamp route (PUT /threads/{id}/external-id).

    Returns the user id to enforce thread ownership against, or ``None`` for a
    privileged service caller — a valid ``X-Service-Token`` with no ``X-User-Id``
    (the one-time external-id backfill, which cannot know each thread's owner).
    Such a caller may stamp any thread; the service token already permits
    impersonating any user via ``X-User-Id``, so omitting the ownership check for
    a token-only call is not an escalation. A service token WITH ``X-User-Id``
    resolves to that user (ownership enforced). Every other caller resolves to a
    concrete id via the normal ``get_current_user_id`` path, and is then refused
    (403) unless the server sent the request: only a channel gateway stamps one.
    """
    matched, user_id = _service_token_user_id(request)
    if matched:
        # X-User-Id optional here (unlike get_current_user_id): a token-only
        # caller is a privileged service acting without a specific owner.
        if user_id:
            await admit_caller(request, user_id)
    else:
        user_id = await get_current_user_id(request, credentials)
    if not is_server_request(request):
        route = _route_of(request)
        refused(
            _logger,
            "threads.external_id_stamp",
            "Refused user %s stamping a thread's external id on %s: only a channel "
            "gateway sending X-Service-Token (INTERNAL_SERVICE_TOKEN) may",
            user_id,
            route,
            key=(user_id, route),
        )
        raise HTTPException(
            status_code=403,
            detail="Only a channel integration may stamp a thread's external id.",
        )
    return user_id


# Annotated type for the stamp route's auth dependency: the resolved owner id, or
# None for a privileged service caller.
StampThreadAuth = Annotated[Optional[str], Depends(get_stamp_auth)]


def database_unavailable(
    action: str, logger: logging.Logger, error: Exception
) -> HTTPException:
    """The 503 a route answers for a database that is busy or unreachable
    (``pool.DATABASE_UNAVAILABLE``), which a retry can clear.

    The driver's text names the database host, so it stays in the log, and
    the log keeps of a server's error what ``failure`` allows.
    """
    fields, trace = failure(error)
    if trace is None:
        logger.warning(
            f"Database unavailable {action}: {fields['error_type']} "
            f"(sqlstate {fields['sqlstate']})"
        )
    else:
        logger.warning(f"Database unavailable {action}: {error}")
    return HTTPException(
        status_code=503,
        detail="Database unavailable, please retry",
        headers={"Retry-After": "2"},
    )


def upstream_failure(what: str) -> HTTPException:
    """The 500 a route answers when a read from a data provider fails. The
    upstream error's text can name the provider's URL and key, so it stays in
    the log, which the caller writes."""
    return HTTPException(status_code=500, detail=f"Failed to fetch {what}")


def handle_api_exceptions(
    action: str,
    logger: logging.Logger,
    *,
    conflict_on_value_error: bool = False,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """
    Decorator to handle common API exception patterns.

    Catches exceptions and converts them to appropriate HTTP responses:
    - HTTPException: Re-raised as-is
    - ValueError: 409 Conflict (if conflict_on_value_error=True) or re-raised
    - Exception: Logged and converted to 500 Internal Server Error

    Args:
        action: Description of the action for error messages (e.g., "create user")
        logger: Logger instance for exception logging
        conflict_on_value_error: If True, ValueError becomes 409 Conflict

    Usage:
        @router.post("/users")
        @handle_api_exceptions("create user", logger, conflict_on_value_error=True)
        async def create_user(...):
            ...
    """

    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(func)
        async def wrapper(*args, **kwargs) -> T:
            try:
                return await func(*args, **kwargs)
            except HTTPException:
                raise
            except ValueError as e:
                if conflict_on_value_error:
                    raise HTTPException(status_code=409, detail=str(e))
                raise
            except Exception as e:
                fields, trace = failure(e)
                if trace is None:
                    logger.error(f"Error {action}: {fields['error_type']} (sqlstate {fields['sqlstate']})")
                else:
                    logger.exception(f"Error {action}: {e}")
                raise HTTPException(
                    status_code=500,
                    detail=f"Failed to {action}",
                )

        # Preserve function signature for FastAPI dependency injection
        wrapper.__signature__ = inspect.signature(func)
        return wrapper

    return decorator


async def require_thread_owner(thread_id: str, user_id: str, *, conn=None) -> None:
    """Verify the user owns the thread (via workspace). Raises 404 or 403.

    A shared workspace's thread the caller does not reach answers 404, as no
    thread would: a 403 there would tell them a private thread exists.
    """
    from src.server.database.conversation import get_thread_owner_id

    owner_id = await get_thread_owner_id(thread_id, conn=conn)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    if owner_id != user_id:
        from src.server.database.shared_workspaces import is_holder

        if is_holder(owner_id):
            from src.server.services.shared_workspaces.access import thread_access

            # Raises the 404 itself when the caller does not reach the thread.
            await thread_access(thread_id, user_id)
        raise HTTPException(status_code=403, detail="Forbidden")


def require_workspace_owner(workspace: dict | None, *, user_id: str) -> None:
    """Verify workspace exists and belongs to user. Raises 404 or 403."""
    if not workspace:
        raise HTTPException(status_code=404, detail="Workspace not found")
    if workspace.get("user_id") != user_id:
        raise HTTPException(status_code=403, detail="Forbidden")


def raise_not_found(resource: str, resource_id: Optional[str] = None) -> None:
    """
    Raise a 404 Not Found HTTPException.

    Args:
        resource: Name of the resource (e.g., "User", "Portfolio holding")
        resource_id: Optional ID to include in the message

    Raises:
        HTTPException: 404 Not Found
    """
    detail = f"{resource} not found"
    raise HTTPException(status_code=404, detail=detail)


# TEMP diagnostic (malformed-id-diag): a file/dir name from the SPA file tree sometimes
# lands in a workspace_id or thread_id slot (e.g. /workspaces/<file>.md,
# /threads/results), which the backend now short-circuits to a clean 404. This
# pure helper lets MalformedIdDiagnosticMiddleware log such ids + Referer so the
# next real prod occurrence names the SPA route. Remove with the middleware once
# the frontend writer is identified.
_ROUTE_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE
)
# Literal (non-UUID) path segments that are valid endpoints, not ids.
_ROUTE_ID_ALLOWLIST = frozenset({"messages", "home", "reorder", "dispatches", "by-handle"})
_WS_PATH_RE = re.compile(r"^/api/v1/workspaces/([^/]+)")
_THREAD_PATH_RE = re.compile(r"^/api/v1/threads/([^/]+)")


def find_malformed_route_ids(
    path: str, query_string: bytes = b""
) -> list[tuple[str, str]]:
    """Return (slot, value) pairs where a workspace/thread id isn't a UUID.

    Inspects the workspaces/threads path segment and the ``workspace_id`` query
    param; allowlisted literal segments (messages/home/reorder/dispatches/by-handle) are ignored.
    """
    findings: list[tuple[str, str]] = []

    def _flag(slot: str, value: str) -> None:
        if (
            value
            and value not in _ROUTE_ID_ALLOWLIST
            and not _ROUTE_UUID_RE.match(value)
        ):
            findings.append((slot, value))

    # scope["path"] arrives already percent-decoded per the ASGI spec, so the
    # segment is used verbatim — a second unquote() here would double-decode a
    # literal %XX in the id.
    ws = _WS_PATH_RE.match(path)
    if ws:
        _flag("workspace_path_id", ws.group(1))
    th = _THREAD_PATH_RE.match(path)
    if th:
        _flag("thread_path_id", th.group(1))
    if query_string:
        try:
            params = parse_qs(query_string.decode("latin-1"))
        except (UnicodeDecodeError, ValueError):
            params = {}
        for value in params.get("workspace_id", []):
            _flag("workspace_id_param", value)

    return findings
