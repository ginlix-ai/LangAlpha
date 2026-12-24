"""The Monid channels this deployment runs, read from their cards.

A channel is one reviewed Monid endpoint under a stable id of ours
(``reddit.search``), in two files of the ``alternative_data`` bundle:

- its card, ``skills/alt-data/channels/<id>.md``, which the agent reads: the
  inputs it may send and the ``fields`` every record holds, then notes, an
  example and a sample record;
- its wiring, ``wiring/<id>.yaml``, which only the server reads: the Monid
  endpoint, the price cap, where each input goes, and where the records and
  each field sit in the provider's reply.

The wiring stays off the agent's computer (only a bundle's ``skills/`` is
synced) so the agent sees one description of a record, the one the adapter
returns. The cards are the allowlist: a channel without both files is
refused, so what the agent can find and what the server will run never
drift apart.

Card rules a test holds: ``fields`` names a record's keys in order; the
``Sample:`` line is one record as the adapter returns it, valid JSON with
exactly those keys; an operator typed inside a text input is described as
going inside that input.
"""

from __future__ import annotations

import functools
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import yaml

from harness.config.plugins import BUNDLES_DIR

logger = logging.getLogger(__name__)

CHANNELS_DIR = BUNDLES_DIR / "alternative_data" / "skills" / "alt-data" / "channels"
WIRING_DIR = BUNDLES_DIR / "alternative_data" / "wiring"

_ID = re.compile(r"^[a-z0-9]+(?:[-_][a-z0-9]+)*(?:\.[a-z0-9]+(?:[-_][a-z0-9]+)*)+$")
_FRONT = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
_TYPES = frozenset({"string", "integer", "number", "boolean", "array", "object"})
_PLACES = {"body": "body", "query": "queryParams", "path": "pathParams"}
_FIELD = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CARD_KEYS = frozenset({"channel", "summary", "aliases", "inputs", "fields"})
_INPUT_KEYS = frozenset({"type", "required", "enum", "minimum", "maximum"})
_WIRING_KEYS = frozenset(
    {
        "provider",
        "endpoint",
        "max_cost_usd",
        "fixed",
        "places",
        "records",
        "single",
        "next",
        "total",
        "from",
        "drop",
    }
)

Place = Literal["body", "query", "path"]


class CardError(ValueError):
    """A card that cannot be run as written."""


@dataclass(frozen=True)
class Input:
    """One input the agent may send, as the card declares it."""

    name: str
    type: str
    place: Place = "body"
    required: bool = False
    enum: tuple[Any, ...] | None = None
    #: Bounds of a number; a per-result price is held at its maximum.
    minimum: float | None = None
    maximum: float | None = None


@dataclass(frozen=True)
class Channel:
    id: str
    provider: str
    endpoint: str
    #: The most one run may cost: the relay holds it, and Monid refuses a
    #: run it prices above it (``maxCost``).
    max_cost_usd: float
    inputs: Mapping[str, Input]
    #: Inputs sent on every run that the agent may not set, such as a
    #: vendor's own spending cap, by place.
    fixed: Mapping[Place, Mapping[str, Any]] = field(default_factory=dict)
    #: Dotted path from the run's ``output`` to the records; empty for the
    #: whole output.
    records: str = ""
    #: The records path holds one object, returned as a list of one.
    single: bool = False
    #: Dotted path from ``output`` to the next page's cursor, if any.
    next: str = ""
    #: Dotted path from ``output`` to a count of everything that matched
    #: (open roles, results), when the provider reports one beside the page.
    total: str = ""
    #: Every record's keys, in order: the adapter returns exactly these,
    #: null where the provider sent none.
    fields: tuple[str, ...] = ()
    #: Where a field sits in a provider record when not under its own name,
    #: a dotted path (``note_card.title``); a leading ``/`` reads it from
    #: the top of ``output`` instead, the same for every record.
    sources: Mapping[str, str] = field(default_factory=dict)
    #: Paths taken out of a record's nested values (people's names and
    #: handles, bulky media), each dotted from a field
    #: (``quotedPost.authorName``); a list on the way is walked item by item.
    drop_fields: frozenset[str] = frozenset()
    summary: str = ""

    @property
    def max_cost_micro_usd(self) -> int:
        return round(self.max_cost_usd * 1_000_000)

    def monid_input(self, values: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
        """``values`` checked against the card and split by place, with the
        fixed inputs laid over them, as ``POST /v1/run`` takes ``input``.
        A required input given as null counts as missing. Raises
        ``CardError`` naming what the agent got wrong."""
        unknown = sorted(set(values) - set(self.inputs))
        if unknown:
            raise CardError(
                f"{self.id} takes no input {', '.join(unknown)}; "
                f"it takes {', '.join(sorted(self.inputs)) or 'none'}"
            )
        missing = sorted(
            n for n, i in self.inputs.items() if i.required and values.get(n) is None
        )
        if missing:
            raise CardError(f"{self.id} needs {', '.join(missing)}")
        out: dict[str, dict[str, Any]] = {}
        for name, value in values.items():
            spec = self.inputs[name]
            if value is None:
                continue
            # Ids and timestamps come back from other channels as integers
            # where these take strings; the digits are the same either way.
            if spec.type == "string" and type(value) is int:
                value = str(value)
            if not _is_type(value, spec.type):
                raise CardError(
                    f"{self.id}: {name} must be a {spec.type}, not {value!r}"
                )
            if spec.enum is not None and value not in spec.enum:
                raise CardError(
                    f"{self.id}: {name} must be one of {', '.join(map(str, spec.enum))}"
                )
            if spec.minimum is not None and value < spec.minimum:
                raise CardError(f"{self.id}: {name} must be at least {spec.minimum:g}")
            if spec.maximum is not None and value > spec.maximum:
                raise CardError(f"{self.id}: {name} must be at most {spec.maximum:g}")
            out.setdefault(_PLACES[spec.place], {})[name] = value
        for place, fixed in self.fixed.items():
            out.setdefault(_PLACES[place], {}).update(fixed)
        return out


def _is_type(value: Any, kind: str) -> bool:
    if kind == "string":
        return isinstance(value, str)
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if kind == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if kind == "array":
        return isinstance(value, list)
    return isinstance(value, dict)


def _front(text: str, stem: str) -> dict[str, Any]:
    match = _FRONT.match(text)
    if not match:
        raise CardError(f"{stem}: no front matter")
    meta = yaml.safe_load(match.group(1))
    if not isinstance(meta, dict):
        raise CardError(f"{stem}: front matter is not a mapping")
    return meta


def parse_card(text: str, *, stem: str, wiring: str) -> Channel:
    """The channel a card and its wiring declare. ``stem`` is the card's
    file name without ``.md``, which must be its id; ``wiring`` is the text
    of its ``wiring/<id>.yaml``."""
    meta = _front(text, stem)
    cid = meta.get("channel")
    if cid != stem or not isinstance(cid, str) or not _ID.match(cid):
        raise CardError(
            f"{stem}: channel must be the file name, a dotted id like reddit.search"
        )
    extra = sorted(set(meta) - _CARD_KEYS)
    if extra:
        raise CardError(f"{cid}: the card cannot set {', '.join(extra)}")
    wire = yaml.safe_load(wiring)
    if not isinstance(wire, dict):
        raise CardError(f"{cid}: wiring is not a mapping")
    extra = sorted(set(wire) - _WIRING_KEYS)
    if extra:
        raise CardError(f"{cid}: the wiring cannot set {', '.join(extra)}")
    for key in ("provider", "endpoint"):
        if not isinstance(wire.get(key), str) or not wire[key]:
            raise CardError(f"{cid}: {key} is required")
    cap = wire.get("max_cost_usd")
    if isinstance(cap, bool) or not isinstance(cap, (int, float)) or not 0 < cap <= 1:
        raise CardError(f"{cid}: max_cost_usd must be a price above 0 and at most 1")

    places = wire.get("places") or {}
    if not isinstance(places, dict):
        raise CardError(f"{cid}: places is not a mapping")
    declared = meta.get("inputs") or {}
    if not isinstance(declared, dict):
        raise CardError(f"{cid}: inputs maps each input's name to its spec")
    inputs: dict[str, Input] = {}
    for name, spec in declared.items():
        if not isinstance(name, str):
            raise CardError(f"{cid}: input {name!r} is not a name")
        if not isinstance(spec, dict):
            raise CardError(f"{cid}: input {name} is not a mapping")
        extra = sorted(set(spec) - _INPUT_KEYS)
        if extra:
            raise CardError(f"{cid}: input {name} cannot set {', '.join(extra)}")
        kind = spec.get("type", "string")
        place = places.get(name, "body")
        if not isinstance(kind, str) or kind not in _TYPES:
            raise CardError(f"{cid}: input {name} has type {kind!r}")
        if not isinstance(place, str) or place not in _PLACES:
            raise CardError(
                f"{cid}: input {name} is in {place!r}, not body, query or path"
            )
        enum = spec.get("enum")
        if enum is not None and not isinstance(enum, list):
            raise CardError(f"{cid}: input {name} has an enum that is not a list")
        bounds = {k: spec.get(k) for k in ("minimum", "maximum")}
        for k, v in bounds.items():
            if v is not None and (
                kind not in ("integer", "number")
                or isinstance(v, bool)
                or not isinstance(v, (int, float))
            ):
                raise CardError(f"{cid}: input {name} has {k} but is not a number")
        inputs[name] = Input(
            name=name,
            type=kind,
            place=place,
            required=bool(spec.get("required")),
            enum=tuple(enum) if enum is not None else None,
            minimum=bounds["minimum"],
            maximum=bounds["maximum"],
        )
    stray = sorted(set(places) - set(inputs))
    if stray:
        raise CardError(f"{cid}: places names {', '.join(stray)}, not an input")

    fixed_places = wire.get("fixed") or {}
    if not isinstance(fixed_places, dict):
        raise CardError(f"{cid}: fixed takes body, query or path mappings")
    fixed: dict[str, dict[str, Any]] = {}
    for place, values in fixed_places.items():
        if (
            not isinstance(place, str)
            or place not in _PLACES
            or not isinstance(values, dict)
        ):
            raise CardError(f"{cid}: fixed takes body, query or path mappings")
        clash = set(values) & set(inputs)
        if clash:
            raise CardError(
                f"{cid}: {', '.join(sorted(clash))} is both fixed and an input"
            )
        fixed[place] = dict(values)

    fields = meta.get("fields")
    if (
        not isinstance(fields, list)
        or not fields
        or not all(isinstance(f, str) and _FIELD.match(f) for f in fields)
        or len(set(fields)) != len(fields)
    ):
        raise CardError(f"{cid}: fields must list a record's keys, each once")
    sources = wire.get("from") or {}
    if not isinstance(sources, dict) or not all(
        isinstance(v, str) and v for v in sources.values()
    ):
        raise CardError(f"{cid}: from maps a field to a dotted path")
    stray = sorted(set(sources) - set(fields))
    if stray:
        raise CardError(f"{cid}: from names {', '.join(stray)}, not a field")
    dropped = wire.get("drop") or []
    if not isinstance(dropped, list):
        raise CardError(f"{cid}: drop lists dotted paths")
    drop = [str(d) for d in dropped]
    for path in drop:
        head, dot, _ = path.partition(".")
        if not dot or head not in fields:
            raise CardError(
                f"{cid}: drop path {path} must go inside a field; "
                "a field not listed is never returned"
            )
    return Channel(
        id=cid,
        provider=wire["provider"],
        endpoint=wire["endpoint"],
        max_cost_usd=float(cap),
        inputs=inputs,
        fixed=fixed,
        records=str(wire.get("records") or ""),
        single=wire.get("single") is True,
        next=str(wire.get("next") or ""),
        total=str(wire.get("total") or ""),
        fields=tuple(fields),
        sources={str(k): v for k, v in sources.items()},
        drop_fields=frozenset(drop),
        summary=str(meta.get("summary") or ""),
    )


@functools.cache
def _load(directory: Path, wiring: Path) -> Mapping[str, Channel]:
    channels: dict[str, Channel] = {}
    if not directory.is_dir():
        return channels
    for path in sorted(directory.glob("*.md")):
        try:
            channel = parse_card(
                path.read_text(encoding="utf-8"),
                stem=path.stem,
                wiring=(wiring / f"{path.stem}.yaml").read_text(encoding="utf-8"),
            )
        except (ValueError, yaml.YAMLError, OSError) as e:
            # One bad card takes out its channel, not the rest. ValueError
            # covers CardError and a file that is not UTF-8.
            logger.error("[monid] channel card %s is not run: %s", path.name, e)
            continue
        except Exception:
            # A shape ``parse_card`` missed: it too takes out only this card.
            logger.exception("[monid] channel card %s is not run", path.name)
            continue
        channels[channel.id] = channel
    return channels


def channels(
    directory: Path = CHANNELS_DIR, wiring: Path = WIRING_DIR
) -> Mapping[str, Channel]:
    """Every channel whose card and wiring parse, by id. Read once per
    process: both ship with the image."""
    return _load(directory, wiring)


def channel(channel_id: Any) -> Channel | None:
    return channels().get(channel_id) if isinstance(channel_id, str) else None
