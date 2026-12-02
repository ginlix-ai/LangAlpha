"""Error text a client is shown: a refused request's fields, and why a
sandbox did not answer."""

from fastapi import HTTPException
from pydantic import ValidationError

from ptc_agent.core.sandbox.providers.ssh_errors import connect_failure


def validation_error_text(e: ValidationError) -> str:
    """Each refusal as its field and the validator's own sentence.

    Never the input it rejected, which can carry a credential, nor the framing
    and link that a ValidationError's str() adds.
    """
    parts = []
    for err in e.errors(include_url=False):
        msg = err["msg"].removeprefix("Value error, ")
        field = ".".join(str(p) for p in err["loc"])
        parts.append(f"{field}: {msg}" if field else msg)
    return "; ".join(parts) or "validation error"


# The file panel categorizes a 503 by matching this prefix, so every producer
# must spell it identically or the same condition renders a different card.
SANDBOX_UNREACHABLE_PREFIX = "Sandbox is not reachable: "
# The connect-failure code of an owner's SSH machine that did not answer, on
# that 503, so a client tells the owner's own machine being away apart from a
# cloud sandbox without reading the English detail, which stays as it was for
# older clients.
COMPUTER_UNREACHABLE_HEADER = "X-Computer-Unreachable"


def sandbox_unreachable_detail(exc: BaseException) -> str:
    """Client-safe 503 detail for an unreachable sandbox.

    Provider exceptions quote request URLs, sandbox ids and SDK response bodies,
    none of which may cross to a client, so the raw text never reaches this
    string and survives only in the server log. Reading "starting" back out of
    the message is a protocol read rather than the message matching this module
    otherwise avoids: the sandbox layer stamps that word deliberately as the
    carrier for the in-flight case, and it is the one distinction the file panel
    renders differently. An SSH computer's connect failure is the exception:
    the machine is its owner's, so the detail says it is theirs that is not
    answering, in the provider's words naming it, rather than suggest the
    service is down. A tunnel that is down is told in its own words, which say
    whose side it is down on.
    """
    failure = connect_failure(exc)
    if failure is not None:
        owner = failure.for_owner
        lead = "" if owner == str(failure) else "your machine is not answering. "
        return f"{SANDBOX_UNREACHABLE_PREFIX}{lead}{owner}"
    if "starting" in str(exc).lower():
        return f"{SANDBOX_UNREACHABLE_PREFIX}the sandbox is still starting"
    return f"{SANDBOX_UNREACHABLE_PREFIX}please retry in a moment"


def sandbox_failure_http(exc: BaseException) -> HTTPException:
    """422 when an owner's SSH machine answered and refused, 503 otherwise.

    A refusal (a key it does not take, a different host key, an address or a
    platform this server does not serve, a root folder the login user cannot
    have) is the owner's to fix, and the provider's sentence says how; a
    machine that did not answer may on retry. One function for every route
    that starts a machine, so a computer and a workspace on it answer alike.
    """
    failure = connect_failure(exc)
    if failure is not None and failure.answered:
        return HTTPException(status_code=422, detail=str(failure))
    headers = (
        {COMPUTER_UNREACHABLE_HEADER: failure.code} if failure is not None else None
    )
    return HTTPException(
        status_code=503, detail=sandbox_unreachable_detail(exc), headers=headers
    )
