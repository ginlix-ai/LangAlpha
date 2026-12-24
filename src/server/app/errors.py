"""The app's answers to the exceptions a route lets through."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.contracts.computer_errors import NeedsComputer
from harness.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from src.server.services import activity
from src.server.services.policy import PolicyDenied
from src.server.utils.api import caller_of
from src.server.utils.pg_sanitize import drop_non_finite
from src.utils.error_text import single_line
from src.server.utils.error_sanitization import sandbox_failure_http

if TYPE_CHECKING:
    from src.server.app.oauth import OAuthRefusal

logger = logging.getLogger("src.server.app.setup")


async def _sandbox_failure_handler(request: Request, exc: Exception) -> JSONResponse:
    """Answer a sandbox failure once, for every route, as the computer routes do.

    ``sandbox_failure_http`` decides, so one failure gets one status whichever
    route met it: 422 with the owner's own sentence when their SSH machine
    answered and refused, which a retry cannot fix, and 503 otherwise. The 503
    detail is a wire contract, not a message: the file panel categorizes the
    error by matching it, and it never quotes the raw exception, which carries
    provider URLs and SDK response bodies that must not leave the server.
    """
    # The exception is the live carrier: it quotes provider response bodies, so
    # it can hold a newline and a forged entry. Starlette's path is already
    # CR/LF-free (urlsplit drops them); it is escaped to keep the rule uniform.
    logger.warning(
        f"Sandbox unreachable for {single_line(request.url.path)}: {single_line(str(exc))}"
    )
    answer = sandbox_failure_http(exc)
    return JSONResponse(
        status_code=answer.status_code,
        content={"detail": answer.detail},
        headers=answer.headers,
    )


# The most of one refused text a 422 quotes back.
_QUOTED_BACK_CHARS = 2000

#: ``openapi_extra`` for a route whose body carries secret values: its 422
#: names what it refused but never quotes it back.
SECRET_BODY: dict[str, Any] = {"x-secret-body": True}


def _carries_secrets(request: Request) -> bool:
    extra = getattr(request.scope.get("route"), "openapi_extra", None) or {}
    return bool(extra.get("x-secret-body"))


def _quoted_back(value: Any) -> Any:
    """What a 422 says of a refused request, each long text in it cut short."""
    if isinstance(value, bytes):
        # Read as text here: the encoder decodes bytes strictly, so a cut that
        # splits a character, or a body that is no UTF-8, would end as a 500.
        return value[:_QUOTED_BACK_CHARS].decode(errors="replace")
    if isinstance(value, str) and len(value) > _QUOTED_BACK_CHARS:
        return value[:_QUOTED_BACK_CHARS]
    if isinstance(value, dict):
        return {k: _quoted_back(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_quoted_back(v) for v in value]
    return value


async def _request_validation_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """FastAPI's own 422, with any non-finite number it quotes back as null
    and any long text it quotes back cut short, and nothing quoted back from
    a body that carries secrets (``SECRET_BODY``).

    A body is read by Python's JSON, which takes a raw ``NaN`` or
    ``Infinity``, and an error that quotes the value it refused cannot be
    written as JSON with one in it: the 422 would end as a 500. A body may
    also carry megabytes in one field (a picture as base64), and an error
    quotes the field it refused, or the whole body: sent back whole, a
    refused request would cost its size again to answer."""
    errors = exc.errors()
    if _carries_secrets(request):
        errors = [{k: v for k, v in error.items() if k != "input"} for error in errors]
    # Cut before it is encoded: a body that is no JSON is quoted as its bytes.
    detail = jsonable_encoder(_quoted_back(errors))
    return JSONResponse(status_code=422, content={"detail": drop_non_finite(detail)})


async def _policy_denied_handler(request: Request, exc: PolicyDenied):
    """Answer a refusal by policy exactly as any ``HTTPException`` is answered,
    recording it first in the organization's activity log: every route's
    refusal passes here, so no route records its own."""
    caller = caller_of(request.scope)
    activity.record_refusal(exc, caller.user_id if caller is not None else None)
    return await http_exception_handler(request, exc)


async def _needs_computer_handler(request: Request, exc: NeedsComputer) -> JSONResponse:
    """The one answer to a user with no computer Home can live on: every
    route lets the refusal through to here, and the client offers a way out."""
    return JSONResponse(status_code=409, content={"detail": exc.detail})


# OAuth refusals carry a structured ``error`` beside the plain ``detail``.
async def _oauth_refusal_handler(request: Request, exc: OAuthRefusal) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "error": exc.error},
        headers=exc.headers,
    )


def install_exception_handlers(app: FastAPI) -> None:
    """Every handler but the OAuth refusal's, which the routes add beside the
    OAuth routes, whose module defines it."""
    app.add_exception_handler(PolicyDenied, _policy_denied_handler)
    app.add_exception_handler(RequestValidationError, _request_validation_handler)
    app.add_exception_handler(SandboxGoneError, _sandbox_failure_handler)
    app.add_exception_handler(SandboxTransientError, _sandbox_failure_handler)
    # A refusal a caller let through unwrapped, which would otherwise answer 500.
    app.add_exception_handler(SSHConnectError, _sandbox_failure_handler)
    app.add_exception_handler(NeedsComputer, _needs_computer_handler)


def install_oauth_refusal_handler(app: FastAPI) -> None:
    """Beside the OAuth routes, whose module defines the refusal."""
    from src.server.app.oauth import OAuthRefusal

    app.add_exception_handler(OAuthRefusal, _oauth_refusal_handler)
