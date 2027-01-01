#!/usr/bin/env python3
"""How the xlsx scripts read their arguments and report a refusal."""

from __future__ import annotations

import json
import sys


def fail(message: str, **extra) -> None:
    print(json.dumps({"status": "error", "message": message, **extra}))
    sys.exit(1)


def parse_args(
    argv: list[str], takes_value: dict[str, bool], usage: str
) -> tuple[list[str], dict[str, str | bool]]:
    """Positional arguments and flags, refusing any token `takes_value` does not name.

    A flag read past unnoticed makes the run report success over something nobody
    asked for: a misspelt --out writes to the default place, and a value read off
    another option eats that option. So an unknown, repeated or valueless option
    stops the script before any work starts.
    """
    args: list[str] = []
    flags: dict[str, str | bool] = {}
    i = 0
    while i < len(argv):
        token = argv[i]
        if not token.startswith("--"):
            args.append(token)
            i += 1
        elif token not in takes_value:
            fail(f"unknown option: {token}; {usage}")
        elif token in flags:
            fail(f"repeated option: {token}; {usage}")
        elif not takes_value[token]:
            flags[token] = True
            i += 1
        elif i + 1 >= len(argv) or argv[i + 1].startswith("--"):
            fail(f"{token} requires a value; {usage}")
        else:
            flags[token] = argv[i + 1]
            i += 2
    return args, flags
