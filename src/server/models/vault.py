"""Request models for the vault routers.

Both tiers accept the identical body, so the models live here rather than in
one router that the other imports sideways. The ``la vault`` routes and the
app's answer to a computer's request for a secret hold names and values to
the same rules.
"""

from __future__ import annotations

import re
import unicodedata

from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, Field, StrictBool, field_validator

_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}\Z")
_NAME_MESSAGE = (
    "Name must be 1-64 characters: letters, digits, underscores; "
    "must start with a letter or underscore"
)

_NUL_MESSAGE = "Value must not contain a null byte"

MAX_SECRET_VALUE_LENGTH = 4096
_LENGTH_MESSAGE = (
    f"Value must be at most {MAX_SECRET_VALUE_LENGTH} characters"
)


def validate_secret_name(name: str) -> str:
    if not _NAME_RE.match(name):
        raise ValueError(_NAME_MESSAGE)
    return name


#: A secret's name where a path carries one, refused as a body's would be.
SecretName = Annotated[str, AfterValidator(validate_secret_name)]


def validate_secret_value(value: str | None) -> str | None:
    """What storage refuses, wherever a value arrives: a null byte, and length.

    One value fans out to sinks with different control-character rules (relay
    and probe headers, a stdio server's env and argv, the sandbox vault file,
    ``vault.get()`` in agent code), so each sink enforces its own where it
    builds its value, and storage refuses only what none of them can hold. A
    null byte is that: ``os.environ`` and argv both raise on one. It lives here
    rather than in the two models alone because an import builds its secrets
    straight from a pasted blob.
    """
    if value is None:
        return value
    problem = secret_value_problem(value)
    if problem:
        raise ValueError(_LENGTH_MESSAGE if problem == "too_long" else _NUL_MESSAGE)
    return value


def secret_value_problem(value: str) -> Literal["too_long", "null_byte"] | None:
    """Why storage refuses ``value`` (``validate_secret_value``), as a code."""
    if len(value) > MAX_SECRET_VALUE_LENGTH:
        return "too_long"
    if "\x00" in value:
        return "null_byte"
    return None


class CreateSecretRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=64)
    value: str = Field(..., min_length=1, max_length=MAX_SECRET_VALUE_LENGTH)
    description: str = Field("", max_length=256)

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        return validate_secret_name(v)

    @field_validator("value")
    @classmethod
    def validate_value(cls, v: str) -> str:
        return validate_secret_value(v)


class UpdateSecretRequest(BaseModel):
    value: str | None = Field(None, min_length=1, max_length=MAX_SECRET_VALUE_LENGTH)
    description: str | None = Field(None, max_length=256)

    @field_validator("value")
    @classmethod
    def validate_value(cls, v: str | None) -> str | None:
        return validate_secret_value(v)


def _shown_text(text: str) -> str:
    """An agent's words as the app shows them: no control or format
    characters, which could break a line to pass for the app's own text or
    reorder what the user reads (bidi overrides, zero-width marks)."""
    return "".join(ch for ch in text if unicodedata.category(ch) not in ("Cc", "Cf"))


#: Free text a computer's agent writes for the app to show the user.
ShownText = Annotated[str, AfterValidator(_shown_text)]


class SecretAsk(BaseModel):
    """What a computer's agent sends when it asks the user for a secret: what
    the app shows, never a value, which only the user types."""

    description: ShownText = Field("", max_length=256)
    reason: ShownText = Field("", max_length=280)


class SecretAnswer(BaseModel):
    value: str = Field(..., min_length=1, max_length=MAX_SECRET_VALUE_LENGTH)
    #: The dialog said this value replaces a saved one. Without it, a secret
    #: saved under the name since the request began is refused, not replaced.
    replacing: StrictBool = False

    @field_validator("value")
    @classmethod
    def validate_value(cls, v: str) -> str:
        return validate_secret_value(v)


#: A .env file's text, at most: room for a full vault of the longest values.
MAX_IMPORT_CHARS = 256 * 1024


class EnvImport(BaseModel):
    """A .env file's text to save as secrets, one per variable. ``only`` and
    ``skip`` narrow it by name."""

    content: str = Field(..., max_length=MAX_IMPORT_CHARS)
    only: list[SecretName] | None = Field(None, max_length=200)
    skip: list[SecretName] = Field(default_factory=list, max_length=200)


class AppEnvImport(EnvImport):
    #: Answer with what would be saved, saving nothing.
    dry_run: bool = False
    #: The saved names the preview showed this import replacing. A name saved
    #: since then is refused rather than replaced unseen; absent, any is replaced.
    replacing: list[SecretName] | None = Field(None, max_length=200)


class CliEnvImport(EnvImport):
    """What a computer's agent sends: the file it read, and what the app shows."""

    source: ShownText = Field("", max_length=512)
    reason: ShownText = Field("", max_length=280)
