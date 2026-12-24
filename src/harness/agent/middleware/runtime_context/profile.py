"""The profile tier: the snapshot the epoch freezes, and how a change reads.

The profile moves underneath a thread from the platform side, so it follows the
same rule as a file: the block keeps the epoch's snapshot and a row carries the
delta. The hash is taken over the rendered fields rather than the raw profile,
so a field the block never shows cannot move the block.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from functools import lru_cache
from typing import Any

from harness.agent.middleware.runtime_context.agent_preferences import (
    prompt_preferences,
    upgraded_agent_preference,
)
from harness.agent.middleware.runtime_context.changes import sha256_text
from harness.agent.middleware.runtime_context.state import as_dict
from harness.agent.middleware.runtime_context.templates import render_template
from harness.agent.parts import AgentPart, ProfilePart, installed, merge_by_part

_PROFILE_LABELS = {
    "name": "Name",
    "timezone": "Timezone",
    "locale": "Locale",
}


@lru_cache(maxsize=8)
def _profiles_of(parts: tuple[AgentPart, ...]) -> tuple[tuple[str, ProfilePart], ...]:
    return tuple((part.name, part.profile()) for part in parts if part.profile is not None)


def _profiles() -> tuple[tuple[str, ProfilePart], ...]:
    """The installed parts' profiles, by part name, in part order."""
    return _profiles_of(installed())


def turn_keys() -> tuple[str, ...]:
    """The profile keys the turn runner adds for the installed parts, in part
    order, rather than the profile read."""
    return _turn_keys_of(installed())


@lru_cache(maxsize=8)
def _turn_keys_of(parts: tuple[AgentPart, ...]) -> tuple[str, ...]:
    keys = (key for _, profile in _profiles_of(parts) for key in profile.turn_keys)
    return tuple(dict.fromkeys(keys))


def profile_at_build(user_profile: Mapping[str, Any], skills: Iterable[str]) -> dict[str, Any]:
    """The keys the installed parts add to the profile from what a build
    bound, which replace any the profile already holds."""
    names = frozenset(skills)
    return merge_by_part(
        "profile key",
        ((name, profile.at_build(user_profile, names)) for name, profile in _profiles()),
    )


def line_text(value: Any) -> str | None:
    """A profile value as the block prints it on its line, or None when the
    key holds nothing (null, "", [] or {}) and has no line. A list reads
    joined in words; false and 0 are values, and print."""
    if not value and not isinstance(value, (int, float)):
        return None
    return ", ".join(map(str, value)) if isinstance(value, (list, tuple)) else str(value)


@dataclass(frozen=True, slots=True)
class AnswerPreferences:
    """A person's ``agent_preference`` as ``components/agent_preferences.md.j2``
    reads it: the keys printed as they wrote them, each holding a value
    (``lines``), and the structured keys whose value selects guidance instead
    (``steering``)."""

    lines: list[tuple[str, str]]
    steering: dict[str, Any]

    @property
    def formats(self) -> list[str]:
        """The ``output_format`` ranking, most preferred first."""
        return self.steering.get("output_format") or []

    @property
    def empty(self) -> bool:
        """Whether there is nothing to show: no line and no guidance."""
        return not (
            self.lines
            or self.steering.get("research_depth")
            or self.formats
            or self.steering.get("proactivity")
        )


def answer_preferences(
    agent_preference: Any,
    *,
    steering: bool = True,
    proactivity: bool = True,
    escape: Callable[[str], str] | None = None,
) -> AnswerPreferences:
    """``agent_preference`` shaped for the prompt (``prompt_preferences``).

    ``steering`` False drops the guidance, for an agent whose answer goes back
    to another agent rather than to the person. ``proactivity`` False drops
    that one guidance, which steers toward automations, for a build that has
    none. ``escape`` is applied to each printed key and text, for a block the
    person's words must not close.
    """
    printed, guidance = prompt_preferences(as_dict(agent_preference))
    if not steering:
        guidance = {}
    elif not proactivity:
        guidance = {k: v for k, v in guidance.items() if k != "proactivity"}
    lines = [
        (key, text) for key, value in printed.items() if (text := line_text(value)) is not None
    ]
    if escape is not None:
        lines = [(escape(str(key)), escape(text)) for key, text in lines]
    return AnswerPreferences(lines, guidance)


@dataclass(frozen=True, slots=True)
class ProfileSwitches:
    """What the build has that the profile block's steering points to: the
    chat-app settings folder (``channels``, None for a build whose block says
    nothing of it) and ``schedule_wakeup`` (``wakeups``)."""

    channels: bool | None = None
    wakeups: bool = False


def render_user_profile(
    user_profile: dict[str, Any],
    user_data_counts: dict[str, Any] | None = None,
    *,
    main_agent_steering: bool,
    switches: ProfileSwitches = ProfileSwitches(),
    role: str = "analyst",
) -> str:
    """The ``components/user_profile.md.j2`` block for one profile.

    The profile is shaped here, at render time, so the template only prints:
    ``agent_preference`` splits into the keys printed as the user wrote them
    and the structured keys whose value selects guidance
    (:func:`answer_preferences`), and each installed part shapes what its
    slot reads. A snapshot keeps the profile as it was
    read, so an epoch frozen before any of this renders the same way.
    """
    own = {
        "user_profile": user_profile,
        # Only the main agent gets the guidance: a subagent's result goes back
        # to the main agent, which decides how it reaches the user.
        "preferences": answer_preferences(
            user_profile.get("agent_preference"), steering=main_agent_steering
        ),
        "user_data_counts": user_data_counts,
        "main_agent_steering": main_agent_steering,
        "channels_enabled": bool(switches.channels),
        "wakeups_enabled": switches.wakeups,
        "role": role,
    }
    added = merge_by_part(
        "profile template variable",
        (
            (name, profile.template_vars(user_profile, user_data_counts))
            for name, profile in _profiles()
        ),
        taken=dict.fromkeys(own, "the profile renderer"),
    )
    return render_template("components/user_profile.md.j2", **own, **added)


def profile_read_answered(user_profile: dict[str, Any] | None) -> bool:
    """Whether the platform read behind ``user_profile`` answered.

    The turn's own keys are added either way, so a profile holding nothing
    else is a read that did not answer rather than a profile the user cleared.
    """
    added = turn_keys()
    return any(key not in added for key in user_profile or {})


@dataclass(frozen=True, slots=True)
class ProfileSnapshot:
    """The user's profile and data counts as one turn saw them."""

    user_profile: dict[str, Any] = field(default_factory=dict)
    user_data_counts: dict[str, Any] = field(default_factory=dict)
    # Resolved by the builder from the profile and the watchlist, and stated
    # in <user_identity>; carried here so a move in either input is a row.
    preferred_market: str = ""

    @classmethod
    def from_state(cls, value: Any) -> ProfileSnapshot | None:
        data = as_dict(value)
        if not data:
            return None
        return cls(
            user_profile=as_dict(data.get("user_profile")),
            user_data_counts=as_dict(data.get("user_data_counts")),
            preferred_market=str(data.get("preferred_market") or ""),
        )

    def to_state(self) -> dict[str, Any]:
        return {
            "user_profile": dict(self.user_profile),
            "user_data_counts": dict(self.user_data_counts),
            "preferred_market": self.preferred_market,
        }

    def fields(self) -> dict[str, str]:
        """Label to rendered value, one entry per line the block shows.

        Each agent preference is its own field so one changed key names only
        itself, and each installed part adds its own lines.
        """
        rendered: dict[str, str] = {}
        profile = self.user_profile
        for key in ("name", "timezone", "locale"):
            if profile.get(key):
                rendered[_PROFILE_LABELS[key]] = str(profile[key])
        agent_preference = upgraded_agent_preference(as_dict(profile.get("agent_preference")))
        for key, value in sorted(agent_preference.items()):
            # Every key, the ones that select guidance among them: a move in
            # one moves the block. A key holding nothing has no line there,
            # so it is no field here either.
            text = line_text(value)
            if text is not None:
                rendered[f"Preference {key}"] = text
        rendered.update(
            merge_by_part(
                "profile field",
                ((name, part.fields(self)) for name, part in _profiles()),
                taken=dict.fromkeys(rendered, "the profile"),
            )
        )
        return rendered

    def sha(self) -> str:
        """Hash of what the block renders, so a field it never shows cannot move it."""
        return sha256_text(json.dumps(self.fields(), sort_keys=True, default=str))

    def with_turn_keys_of(self, other: ProfileSnapshot) -> ProfileSnapshot:
        """This snapshot with ``other``'s values of the turn's own keys in
        place of its own."""
        keys = turn_keys()
        profile = {k: v for k, v in self.user_profile.items() if k not in keys}
        profile.update((k, other.user_profile[k]) for k in keys if k in other.user_profile)
        return replace(self, user_profile=profile)


def profile_return_lines(
    seen: ProfileSnapshot, frozen: ProfileSnapshot
) -> list[str]:
    """The fields an earlier row moved that are back to the frozen block's
    values, each stated again: a bare "back to the block" leaves the model
    to find which of the block's lines an older row had overridden."""
    before = seen.fields()
    after = frozen.fields()
    lines: list[str] = []
    for label in sorted(before.keys() | after.keys()):
        was, now = before.get(label), after.get(label)
        if was == now:
            continue
        if now is None:
            lines.append(f"{label}: no longer set, as in the frozen block")
        else:
            lines.append(f"{label}: {now} (as the frozen block says)")
    return lines


def profile_diff_lines(
    frozen: ProfileSnapshot, current: ProfileSnapshot
) -> list[str]:
    before = frozen.fields()
    after = current.fields()
    lines: list[str] = []
    for label in sorted(before.keys() | after.keys()):
        was, now = before.get(label), after.get(label)
        if was == now:
            continue
        if was is None:
            lines.append(f"{label}: {now} (not in the frozen block)")
        elif now is None:
            lines.append(f"{label}: no longer set (the frozen block says {was})")
        else:
            lines.append(f"{label}: {now} (the frozen block says {was})")
    return lines

