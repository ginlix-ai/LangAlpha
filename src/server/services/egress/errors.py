"""What the relay refuses a request with, and how far a relayed request got."""

from collections.abc import Mapping
from enum import StrEnum


class RelayError(StrEnum):
    """Every value the relay can put in ``X-Relay-Error``.

    The sandbox-side client keys its user-facing hints off these codes but
    cannot import this module (it runs inside the sandbox, with none of the
    server package available), so the vocabulary is duplicated there by
    necessity. ``tests/unit/core/test_relay_error_hints.py`` is what keeps the
    two in step — extend that hint table whenever a member is added here.
    """

    # prepare_relay
    RELAY_DISABLED = "relay_disabled"
    RELAY_AUTH = "relay_auth"
    BAD_REQUEST = "bad_request"
    NOT_FOUND = "not_found"
    NEEDS_REAUTH = "needs_reauth"
    METHOD_BLOCKED = "method_blocked"
    TOOL_BLOCKED = "tool_blocked"
    # Sent by the version before; this one derives the policy on every call.
    POLICY_MISSING = "policy_missing"
    EXECUTION_REQUIRED = "execution_required"
    REFRESH_IN_PROGRESS = "refresh_in_progress"
    ORG_CONNECTOR_UNAVAILABLE = "org_connector_unavailable"
    ORG_UNREACHABLE = "org_unreachable"
    ORG_SIGN_IN_REQUIRED = "org_sign_in_required"
    POLICY_WITHHELD = "policy_withheld"
    ACCOUNT_SUSPENDED = "account_suspended"
    CREDENTIAL_UNAVAILABLE = "credential_unavailable"
    CREDENTIAL_MISSING = "credential_missing"
    SERVER_UNCONFIGURED = "server_unconfigured"
    CALLER_UNRESOLVED = "caller_unresolved"
    TERMS_REQUIRED = "terms_required"
    # metering.admit
    CREDITS_EXHAUSTED = "credits_exhausted"
    CHARGES_PENDING = "charges_pending"
    COST_EXCEEDS_BALANCE = "cost_exceeds_balance"
    LIMIT_REQUIRED = "limit_required"
    PAGE_LIMIT = "page_limit"
    CREDIT_CHECK_UNAVAILABLE = "credit_check_unavailable"
    # open_upstream
    DESTINATION_BLOCKED = "destination_blocked"
    UPSTREAM_UNREACHABLE = "upstream_unreachable"
    VENDOR_REDIRECT = "vendor_redirect"
    CALL_REFUSED = "call_refused"
    # the route's own budgets
    LIMITED_RATE = "limited_rate"
    LIMITED_CONCURRENCY = "limited_concurrency"
    WALL_CLOCK = "wall_clock"
    # A tool list the relay rewrites and could not read.
    REPLY_UNREADABLE = "reply_unreadable"


class AccountUnavailable(Exception):
    """No key can be had for the user on a platform account right now.

    Raised by a ``PlatformAccount.key_for`` or ``provision``; ``code`` says why
    for the log, and ``retryable`` decides whether the sandbox, or the app's
    accept, is told to come back.
    """

    def __init__(self, code: str, message: str, *, retryable: bool = False):
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class RelayRejection(Exception):
    """Terminal per-request outcome, mapped by the router to an HTTP answer.

    ``code`` is machine-readable and surfaced as an X-Relay-Error header so
    the generated client (and the agent) can distinguish relay-auth failures
    from vendor-auth failures without parsing bodies. Every rejection the
    pipeline can raise is one of these, so the route needs exactly one arm.
    """

    def __init__(
        self,
        status: int,
        code: RelayError,
        detail: str = "",
        *,
        retry_after: int | None = None,
    ):
        self.status = status
        self.code = RelayError(code)
        self.detail = detail or str(self.code)
        self.retry_after = retry_after
        super().__init__(self.detail)


class Dispatch:
    """How far one relayed request got toward the vendor.

    A paid call that ends without a reply is free only if it provably never
    left: a vendor bills a call it received whether or not its answer made it
    back. ``sent`` turns on as the request's headers start out (httpcore's
    ``trace`` extension), so a refused pin, a failed connect and a wait for a
    pooled connection all leave it off, while a timeout or a cancellation
    after that leaves it on. ``status`` is the vendor's answer, once one came.
    """

    __slots__ = ("sent", "status")

    def __init__(self) -> None:
        self.sent = False
        self.status: int | None = None

    async def trace(self, event: str, info: Mapping[str, object]) -> None:
        if event.endswith(".send_request_headers.started"):
            self.sent = True
