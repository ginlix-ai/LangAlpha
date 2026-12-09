"""A .env file read as secrets, one per variable.

Both doors (the Secrets page and a computer's ``la vault import``) plan here,
so a file reads the same from either, and save through ``vault_writes``.
"""

from __future__ import annotations

import hashlib
import hmac
import io
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any

from dotenv.parser import Binding, parse_stream

from src.config.encryption import get_encryption_key
from src.server.database.user_vault_secrets import VaultRefusal
from src.server.models.vault import EnvImport, secret_value_problem, validate_secret_name


@dataclass(frozen=True)
class EnvPlan:
    #: What would be saved, name to value, in file order.
    secrets: dict[str, str]
    #: What the file names but would not be saved, and why (a code such as
    #: ``no_value``, which reads as words with its underscores as spaces).
    skipped: list[dict[str, str]]


class NothingToImport(VaultRefusal):
    status = 400
    kind = "nothing_to_import"

    def __init__(self, skipped: list[dict[str, str]]) -> None:
        self.skipped = skipped
        listed = ", ".join(f"{s['name']} ({s['reason'].replace('_', ' ')})" for s in skipped)
        super().__init__("Nothing to import" + (f": {listed}" if listed else ""))

    def detail(self) -> dict[str, Any]:
        return {"message": str(self), "skipped": self.skipped}


#: How many skipped entries a plan keeps; the rest are counted in one entry.
MAX_SKIPPED = 50

#: Names that steer a process rather than hold a credential: ``vault.load_env``
#: on every computer would set them, so a file the agent wrote could run code
#: or reroute traffic there.
_RESERVED = frozenset({
    "PATH", "HOME", "SHELL", "ENV", "BASH_ENV", "IFS", "PS4", "PROMPT_COMMAND",
    "NODE_OPTIONS", "NODE_PATH", "NODE_EXTRA_CA_CERTS",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
    "EDITOR", "VISUAL", "PAGER", "BROWSER", "LESSOPEN", "LESSCLOSE",
    "PERL5OPT", "PERL5LIB", "PERLLIB", "RUBYOPT", "RUBYLIB",
    "JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS", "SSH_ASKPASS",
    # Each names a program git runs, or where it finds them.
    "GIT_SSH", "GIT_SSH_COMMAND", "GIT_ASKPASS", "GIT_EXEC_PATH", "GIT_PROXY_COMMAND",
    "GIT_EDITOR", "GIT_SEQUENCE_EDITOR", "GIT_PAGER", "GIT_EXTERNAL_DIFF",
    "GIT_TEMPLATE_DIR", "GIT_DIR", "GIT_WORK_TREE",
})
#: ``GIT_CONFIG`` takes in ``GIT_CONFIG_COUNT``/``_KEY_n``/``_VALUE_n``, which
#: set any config, ``core.sshCommand`` included.
_RESERVED_PREFIXES = ("LD_", "DYLD_", "PYTHON", "LANGALPHA_", "GIT_CONFIG", "BASH_FUNC_")


def plan_import(body: EnvImport, *, keep_out: Collection[str] = ()) -> EnvPlan:
    """What ``body``'s file would save. ``keep_out`` names are skipped as
    ``already_saved``. Raises ``NothingToImport`` when no variable can be saved.

    A line is named in ``skipped`` only when it is a valid name followed by
    ``=``; any other line is named by its number, since its text may be a
    value (a bare token, a line of a key).
    """
    # The parser, not ``dotenv_values``: it marks a line it could not read,
    # which must count as skipped, and it never expands ``${VAR}``, which
    # would fill a value from this server's own environment.
    parsed: dict[str, tuple[str, int]] = {}
    skipped: list[dict[str, str]] = []
    # A BOM is how some editors start a file; the browser drops it on read.
    for binding in parse_stream(io.StringIO(body.content.removeprefix("\ufeff"))):
        if binding.error or (binding.key is not None and binding.value is None):
            skipped.append({"name": f"line {_line(binding)}", "reason": "unparsed"})
        elif binding.key is not None:
            parsed[binding.key] = (binding.value, _line(binding))
    skip = set(body.skip)
    only = None if body.only is None else set(body.only)
    secrets: dict[str, str] = {}
    for name, (value, line) in parsed.items():
        if name in skip or (only is not None and name not in only):
            continue
        reason = _refused(name, value, keep_out)
        if reason == "invalid_name":
            skipped.append({"name": f"line {line}", "reason": reason})
        elif reason:
            skipped.append({"name": name, "reason": reason})
        else:
            secrets[name] = value
    for name in sorted((only or set()) - parsed.keys() - skip):
        skipped.append({"name": name, "reason": "not_in_file"})
    if len(skipped) > MAX_SKIPPED:
        rest = len(skipped) - MAX_SKIPPED + 1
        skipped = [*skipped[: MAX_SKIPPED - 1], {"name": f"{rest} more", "reason": "omitted"}]
    if not secrets:
        raise NothingToImport(skipped)
    return EnvPlan(secrets, skipped)


def _line(binding: Binding) -> int:
    """The line a binding starts on; the parser counts the blank lines before
    a statement it could not read as part of it."""
    text = binding.original.string
    return binding.original.line + text[: len(text) - len(text.lstrip())].count("\n")


def _refused(name: str, value: str, keep_out: Collection[str]) -> str | None:
    try:
        validate_secret_name(name)
    except ValueError:
        return "invalid_name"
    if name.upper() in _RESERVED or name.upper().startswith(_RESERVED_PREFIXES):
        return "reserved_name"
    if name in keep_out:
        return "already_saved"
    if not value:
        return "no_value"
    return secret_value_problem(value)


def preview(held: Collection[str], plan: EnvPlan) -> list[dict[str, Any]]:
    return [{"name": name, "exists": name in held} for name in sorted(plan.secrets)]


def fingerprints(secrets: dict[str, str]) -> dict[str, str]:
    """Each value keyed under the server's vault key. The approval store keeps
    a hash of what a request is for, and a plain hash of a short value could
    be guessed back."""
    key = hashlib.sha256(b"vault-import:" + get_encryption_key().encode()).digest()
    return {
        name: hmac.new(key, value.encode(), hashlib.sha256).hexdigest()
        for name, value in sorted(secrets.items())
    }
