#!/usr/bin/env python3
"""What this checkout boots with its configuration, as JSON with sorted keys.

A variant keeps the dump from its last base in its own tree and diffs it after
a bump, to see what its packs and the base's parts now add: the packs, the
server's own parts, every route, what each part sets, the hook executors, and
what each agent part gives. Names only, and the same bytes on every run of one
checkout with one configuration; the configuration is part of what boots (a
channel gateway or a market-data feed in ``.env`` adds routes and tool sets),
so compare dumps taken with the same configuration. It imports the app as the
server does and opens no database.

``--out <file>`` writes the dump; ``--diff <old.json>`` prints what was added,
removed and changed in each section against it and exits 1 if anything was.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import inspect
import json
import sys
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]

SECTIONS = ("packs", "builtin_parts", "routes", "server_parts", "hook_executors", "agent_parts")


def _name(value: Any) -> Any:
    """A function as ``module.qualname``; a tuple as a list of names; a
    string as it is."""
    if isinstance(value, str):
        return value
    if isinstance(value, (tuple, list)):
        return [_name(item) for item in value]
    if isinstance(value, (frozenset, set)):
        return sorted(_name(item) for item in value)
    target = getattr(value, "func", value)  # a functools.partial names its function
    module = getattr(target, "__module__", None)
    qualname = getattr(target, "__qualname__", None)
    if module and qualname:
        return f"{module}.{qualname}{_closed_over(target)}"
    return f"{type(value).__module__}.{type(value).__qualname__}"


def _closed_over(fn: Any) -> str:
    """What a function a factory made holds, so two made by one factory
    (a service per singleton) read apart: the strings and names it closes
    over."""
    inner = inspect.unwrap(fn) if callable(fn) else fn
    code = getattr(inner, "__code__", None)
    cells = getattr(inner, "__closure__", None)
    if code is None or not cells:
        return ""
    held = []
    for name, cell in zip(code.co_freevars, cells):
        try:
            content = cell.cell_contents
        except ValueError:
            continue
        if isinstance(content, (str, int)) and not isinstance(content, bool):
            held.append(f"{name}={content!r}")
    return f"[{', '.join(sorted(held))}]" if held else ""


def _routes(app: Any) -> dict[str, str]:
    routes: dict[str, str] = {}

    def put(key: str, value: str) -> None:
        # A second route on one method and path never answers, but it is
        # still wired, so it is listed rather than dropped.
        seen = 1
        while (shown := key if seen == 1 else f"{key} #{seen}") in routes:
            seen += 1
        routes[shown] = value

    for route in app.router.routes:
        path = getattr(route, "path", "")
        endpoint = getattr(route, "endpoint", None)
        methods = getattr(route, "methods", None)
        if endpoint is not None and methods:
            for method in sorted(methods):
                put(f"{method} {path}", _name(endpoint))
        elif endpoint is not None:
            put(f"WS {path}", _name(endpoint))
        else:
            put(f"MOUNT {path}", _name(getattr(route, "app", route)))
    return routes


def _server_part(part: Any) -> dict[str, Any]:
    shown: dict[str, Any] = {}
    for field in dataclasses.fields(part):
        value = getattr(part, field.name)
        if value is None or value == ():
            continue
        shown[field.name] = _name(value)
    return shown


def _executors(parts: Iterable[Any]) -> dict[str, str]:
    from src.server.ports import outbox

    for part in parts:
        for register in part.outbox_executors:
            register()
    return {hook_type: _name(fn) for hook_type, fn in outbox._EXECUTORS.items()}


class _StandIn:
    """Whatever a part reads off the computer or the task registry while it
    makes a tool: the dump reads the tools' names and never calls them."""

    def __getattr__(self, name: str) -> _StandIn:
        return _StandIn()

    def __call__(self, *args: Any, **kwargs: Any) -> _StandIn:
        return _StandIn()

    def __iter__(self) -> Any:
        return iter(())


def _tool_build(role: str) -> Any:
    """The widest build a role has: every feature on, a thread, the user's
    own data and wakeups, so every set a part can give is given."""
    from harness.agent.parts import ToolBuild

    return ToolBuild(
        feature_enabled=lambda _key: True,
        filesystem_backend=_StandIn(),
        role=role,
        own_data=True,
        thread_id="thread",
        user_id="user",
        computers=None,
        tasks=_StandIn(),
        wakeups=True,
        sandbox=_StandIn(),
        workspace_id="workspace",
        on_signed_url=None,
    )


def _called(make: Callable[[], Any]) -> Any:
    try:
        return make()
    except Exception as exc:  # noqa: BLE001 - one part that cannot be read leaves the rest
        return {"unreadable": type(exc).__name__}


def _tool_sets(part: Any) -> Any:
    from harness.agent.roles import ALL_ROLES

    by_role: dict[str, Any] = {}
    for role in sorted(ALL_ROLES):
        sets = _called(lambda: part.tool_sets(_tool_build(role)))
        if isinstance(sets, dict):
            by_role[role] = sets
            continue
        by_role[role] = {
            tool_set.name: sorted(getattr(tool, "name", _name(tool)) for tool in tool_set.tools)
            for tool_set in sets
        }
    return by_role


def _prompt_slots(part: Any) -> list[str]:
    folder = part.prompt_templates()
    slots = folder / "slots"
    if not slots.is_dir():
        return []
    return sorted(path.parent.name for path in slots.glob(f"*/{part.name}.md.j2"))


def _agent_part(part: Any) -> dict[str, Any]:
    shown: dict[str, Any] = {
        "fields": sorted(
            field.name
            for field in dataclasses.fields(part)
            if field.name != "name" and getattr(part, field.name) is not None
        )
    }
    if part.tool_sets is not None:
        shown["tool_sets"] = _tool_sets(part)
    if part.subagents is not None:
        shown["subagents"] = _called(lambda: sorted(d.name for d in part.subagents()))
    if part.skills is not None:
        shown["skills"] = _called(lambda: sorted(placed.skill.name for placed in part.skills()))
    if part.bundles is not None:
        shown["bundles"] = _called(lambda: sorted(part.bundles()))
    if part.prompt_templates is not None:
        shown["prompt_slots"] = _called(lambda: _prompt_slots(part))
    if part.tool_words is not None:
        shown["tool_words"] = _called(lambda: dict(part.tool_words()))
    if part.features is not None:
        shown["features"] = _called(lambda: sorted(placed.spec.key for placed in part.features()))
    return shown


def composition() -> dict[str, Any]:
    import src.packs as packs
    from harness.agent import parts
    from src.server.app.setup import _builtin_parts, _pack_parts, app
    from src.server.builtin import BUILTIN

    running = packs.load_packs()
    server_parts = {
        pack.name: _server_part(pack.server)
        for pack in (*BUILTIN, *running)
        if pack.server is not None
    }
    return {
        "packs": {
            "running": [pack.name for pack in running],
            "on_disk": sorted(packs.available_packs()),
        },
        "builtin_parts": [pack.name for pack in BUILTIN],
        "routes": _routes(app),
        "server_parts": server_parts,
        "hook_executors": _executors((*_builtin_parts, *_pack_parts)),
        "agent_parts": {part.name: _agent_part(part) for part in parts.installed()},
    }


def dumps(value: Mapping[str, Any]) -> str:
    return json.dumps(value, indent=1, sort_keys=True, ensure_ascii=False) + "\n"


def _flat(value: Any, prefix: str = "") -> dict[str, Any]:
    """A section as one entry per leaf, keyed by its path, so a change deep in
    a part reads as that one entry."""
    if isinstance(value, Mapping) and value:
        flat: dict[str, Any] = {}
        for key, item in value.items():
            flat.update(_flat(item, f"{prefix}/{key}" if prefix else str(key)))
        return flat
    return {prefix: value}


def diff(old: Mapping[str, Any], new: Mapping[str, Any]) -> list[str]:
    """What changed from ``old`` to ``new``, section by section."""
    lines: list[str] = []
    for section in sorted({*old, *new}):
        before, after = _flat(old.get(section, {})), _flat(new.get(section, {}))
        found: list[str] = []
        for key in sorted({*before, *after}):
            if key not in before:
                found.append(f"  added {key}: {json.dumps(after[key], sort_keys=True)}")
            elif key not in after:
                found.append(f"  removed {key}: {json.dumps(before[key], sort_keys=True)}")
            elif before[key] != after[key]:
                found.append(
                    f"  changed {key}: {json.dumps(before[key], sort_keys=True)}"
                    f" -> {json.dumps(after[key], sort_keys=True)}"
                )
        if found:
            lines.append(f"[{section}]")
            lines.extend(found)
    return lines


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--out", metavar="FILE", help="write the dump to FILE")
    parser.add_argument("--diff", metavar="OLD", help="compare with an earlier dump")
    args = parser.parse_args(list(argv) if argv is not None else None)
    # What the app logs as it loads goes to stderr, so stdout is the dump.
    with contextlib.redirect_stdout(sys.stderr):
        now = composition()
    text = dumps(now)
    if args.out:
        Path(args.out).write_text(text)
    if args.diff:
        changes = diff(json.loads(Path(args.diff).read_text()), json.loads(text))
        print("\n".join(changes) if changes else "no change")
        return 1 if changes else 0
    if not args.out:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(REPO))
    sys.exit(main())
