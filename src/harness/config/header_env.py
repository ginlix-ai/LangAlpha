"""``${VAR}`` in an operator-declared MCP server's headers, read from this
process's environment where the header is sent.

A header is kept as written through config load, so no config object holds
the value, and expanded by one of two grammars:

- :func:`expand_headers`, strictly, for a server that opted into the relay
  (``relay: true``) and for every header the egress relay sends. A variable
  left unexpanded, or expanded to nothing, would reach the server as a wrong
  credential, which reads as the server's refusal rather than the deployment's
  missing setting; so either is an error, raised before anything is dialled.
- :func:`legacy_expand_headers`, for discovery of every other built-in: the
  grammar config load applied before headers were kept, so a deployment that
  did not opt in sends what it always sent.

Only a server the operator declared may be expanded at all: the environment
holds the deployment's own keys, and a header a user wrote must never be able
to name one. Errors name the header and the variable, never a value.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping

__all__ = ["HeaderExpansionError", "expand_headers", "legacy_expand_headers"]

_REFERENCE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
# The other spelling the config files take for a whole value; left alone here
# it would go out as the literal text.
_BARE_REFERENCE = re.compile(r"\$[A-Za-z_][A-Za-z0-9_]*")

# A field value HTTP/1.1 frames (h11's rule, kept to ASCII, which is what the
# client encodes): visible characters, with spaces or tabs only between them.
# h11 refuses anything else by quoting the value in its error, and an error
# reaches the logs.
_FIELD_VALUE = re.compile(r"(?:[\x21-\x7e](?:[\x20\x09\x21-\x7e]*[\x21-\x7e])?)?")


class HeaderExpansionError(ValueError):
    """A header of an operator-declared server cannot be sent as configured.

    ``variable`` is the environment variable at fault, when one is."""

    def __init__(self, server: str, header: str, why: str, variable: str | None = None):
        super().__init__(f"MCP server {server!r}: header {header!r} {why}")
        self.server = server
        self.header = header
        self.variable = variable


def expand_headers(
    server: str,
    headers: Mapping[str, str],
    environ: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """``headers`` with every ``${NAME}`` replaced by its value in ``environ``
    (this process's environment when None), or ``HeaderExpansionError``.

    Refused: a variable that is unset or empty, a ``${`` that is not a
    reference, a whole value written ``$NAME``, and a result HTTP cannot
    carry as a field value (leading or trailing whitespace, a control
    character, anything outside ASCII). There is no escape: a literal the
    grammar refuses goes in a variable.
    """
    env = os.environ if environ is None else environ
    expanded: dict[str, str] = {}
    for header, value in headers.items():
        def _value(match: re.Match[str], header: str = header) -> str:
            name = match.group(1)
            found = env.get(name)
            if found is None:
                raise HeaderExpansionError(
                    server, header, f"names ${{{name}}}, which is not set", variable=name
                )
            if found == "":
                raise HeaderExpansionError(
                    server, header, f"names ${{{name}}}, which is set but empty", variable=name
                )
            return found

        names = _REFERENCE.findall(value)
        if _BARE_REFERENCE.fullmatch(value):
            raise HeaderExpansionError(
                server, header, f"is written {value}; a variable is written ${{{value[1:]}}}"
            )
        if "${" in _REFERENCE.sub("", value):
            raise HeaderExpansionError(
                server, header, "holds '${' that is not a ${NAME} reference"
            )
        result = _REFERENCE.sub(_value, value)
        if not _FIELD_VALUE.fullmatch(result):
            unframeable = (
                "leading or trailing whitespace, a control character or a "
                "character outside ASCII, which an HTTP header cannot carry"
            )
            if names:
                why = f"expands (from {', '.join(f'${{{n}}}' for n in names)}) to a value with {unframeable}"
            else:
                why = f"holds a value with {unframeable}"
            raise HeaderExpansionError(
                server, header, why, variable=names[0] if names else None
            )
        expanded[header] = result
    return expanded


def legacy_expand_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """``headers`` as discovery sent them before they were kept unexpanded:
    config load's substitution, then ``os.path.expandvars``. An unset
    ``${VAR}`` goes out as its own text, and a whole value ``$VAR`` as the
    variable's value (or its bare name when unset)."""
    from harness.config.file_utils import substitute_env_vars

    return {k: os.path.expandvars(substitute_env_vars(v)) for k, v in headers.items()}
