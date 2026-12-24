"""How the user wants the agent to work with them: the structured keys of
``agent_preference``, the values each may hold, and how the prompt reads them.

The application stores these beside the user's other preferences and checks
every write against the same vocabularies; the agent reads them to pick its
guidance, so they are defined where the agent stands.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

# How the user wants the agent to work with them by default: how much
# research a question gets, how an answer with substance is handed back, and
# when the agent reaches out.
RESEARCH_DEPTHS = ("light", "adaptive", "thorough")
PROACTIVITY_LEVELS = ("proactive", "when_needed", "on_request")
# Ranked, most preferred first. A report is the visual answer's long form, so
# the agent picks between it and a widget by the answer rather than the rank.
OUTPUT_FORMATS = ("visual", "markdown", "text")


@dataclass(frozen=True, slots=True)
class _Vocabulary:
    # None: a short slug of the user's own rather than a listed value.
    choices: tuple[str, ...] | None
    many: bool = False
    # What the key means and the values it takes, in markdown: the agent's
    # profile README lists it beside the key, and the API schema describes
    # the field with it.
    doc: str = ""


def _ticks(values: Iterable[str]) -> str:
    return ", ".join(f"`{value}`" for value in values)


#: The structured keys of ``agent_preference``, in the order they are listed.
AGENT_PREFERENCE: dict[str, _Vocabulary] = {
    "research_depth": _Vocabulary(
        RESEARCH_DEPTHS,
        doc=(
            "How much research a question gets by default: `light` (a quick answer, "
            "with the full research offered rather than done unasked), `adaptive` "
            "(as much as the question needs), `thorough` (research before every answer)"
        ),
    ),
    "proactivity": _Vocabulary(
        PROACTIVITY_LEVELS,
        doc=(
            "When to reach out: `proactive` (keep them posted), `when_needed` (only "
            "when something needs their attention), `on_request` (only when they ask)"
        ),
    ),
    "output_format": _Vocabulary(
        OUTPUT_FORMATS,
        many=True,
        doc=(
            "How the user prefers an answer with substance handed back, most preferred "
            "first: `visual` (an interactive chart or dashboard in the chat for a short "
            "result or a quick look, a styled HTML report for a long one or one to keep "
            "or share), `markdown` (the full findings in a Markdown file, with a short "
            "reply), `text` (text in the chat). A simple question is answered in the "
            "chat whatever the order"
        ),
    ),
}


# Until migration 096 the answer's form was two keys: ``deliverable`` (``text``
# or ``visual``) and ``output_format`` (``html`` for a report, ``markdown`` for
# none chosen). Each old value maps to the ranking 096 wrote for it.
_LEGACY_FORMS = ("html", "markdown")
_LEGACY_DELIVERABLES = ("text", "visual")
_LEGACY_RANKINGS = {
    "html": ["visual", "markdown", "text"],
    "visual": ["visual", "markdown", "text"],
    "text": ["text", "markdown", "visual"],
}


def _is_ranking(value: Any) -> bool:
    return isinstance(value, list) and bool(value) and all(item in OUTPUT_FORMATS for item in value)


def upgraded_agent_preference(agent_preference: Mapping[str, Any] | None) -> dict[str, Any]:
    """``agent_preference`` with the answer's form in its current shape.

    A profile frozen in a thread before migration 096, a cached read, or a tab
    still running the old build can hold the two keys the ranking replaced.
    Read as the ranking 096 wrote for them, such a profile renders and compares
    the same as the migrated row, and ``deliverable`` never reaches the prompt
    as an instruction in the user's words. A value outside the old vocabularies
    is the user's own words, and is left as it is.
    """
    prefs = dict(agent_preference) if isinstance(agent_preference, Mapping) else {}
    form = prefs.get("output_format")
    deliverable = prefs.get("deliverable")
    if deliverable not in _LEGACY_DELIVERABLES:
        deliverable = None
    if _is_ranking(form) and deliverable is not None:
        del prefs["deliverable"]
    if form is not None and form not in _LEGACY_FORMS:
        return prefs
    if form is None and deliverable is None:
        return prefs
    prefs.pop("output_format", None)
    if deliverable is not None:
        del prefs["deliverable"]
    ranking = _LEGACY_RANKINGS.get(form or "") or _LEGACY_RANKINGS.get(deliverable or "")
    if ranking:
        prefs["output_format"] = list(ranking)
    return prefs


def prompt_preferences(
    agent_preference: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """``agent_preference`` split the way the prompt reads it: the keys it
    prints as the user wrote them, and the structured keys whose value
    selects guidance instead (the ``output_format`` ranking among them).

    A structured key holding a value outside its vocabulary, such as free text
    written before the key had one, stays with the printed keys, so the user's
    words still reach the model.
    """
    printed = upgraded_agent_preference(agent_preference)
    steering: dict[str, Any] = {}
    for key, vocab in AGENT_PREFERENCE.items():
        value = printed.get(key)
        choices = vocab.choices or ()
        if vocab.many:
            if isinstance(value, list) and value and all(item in choices for item in value):
                steering[key] = list(dict.fromkeys(printed.pop(key)))
        elif value in choices:
            steering[key] = printed.pop(key)
    return printed, steering
