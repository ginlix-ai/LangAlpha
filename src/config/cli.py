"""Names shipped with the CLI, independent of the agent's product identity."""

import json
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from langchain_core.messages import AIMessage

_cli = Path(__file__).resolve().parents[2] / "cli"
try:
    _identity = json.loads((_cli / "sandbox/identity.json").read_text(encoding="utf-8"))
except FileNotFoundError:
    # A standalone harness may ship without the CLI. Never guess the
    # credential namespace for a bundle that is actually present.
    if (_cli / "dist/la.mjs").is_file():
        raise
    _identity = {"command": "langalpha", "aliases": ["la"], "namespace": "langalpha"}


_aliases = _identity.get("aliases", [])
if not isinstance(_aliases, list):
    raise ValueError("CLI aliases must be a list")
CLI_NAMES = (_identity["command"], *_aliases)
if any(not re.fullmatch("[a-z][a-z0-9-]*", name) for name in CLI_NAMES):
    raise ValueError("Invalid CLI executable name")
CLI_COMMAND = "la" if "la" in CLI_NAMES else CLI_NAMES[0]
# Stored runs and public shares can predate a switch from the stock CLI.
# Only CLI_NAMES belongs on the computer's PATH.
RECORDED_CLI_NAMES = tuple(dict.fromkeys((*CLI_NAMES, "langalpha", "la")))
CLI_NAMESPACE = _identity["namespace"]
# The npm package this build's CLI is published as.
CLI_PACKAGE = _identity.get("packageName", "langalpha")
if not re.fullmatch("[a-z][a-z0-9]*", CLI_NAMESPACE):
    raise ValueError("Invalid CLI credential namespace")
CLI_TOKEN_ENV = (
    "LANGALPHA_TOKEN_FILE" if CLI_NAMESPACE == "langalpha" else CLI_NAMESPACE.upper() + "_CLI_TOKEN_FILE"
)


def check_cli_bundle(bundle: Path) -> None:
    """A mismatched CLI could miss its computer token and use a personal login."""
    with bundle.open("rb") as stream:
        stream.readline()
        line = stream.readline()
    prefix = b"// cli-identity "
    try:
        built = json.loads(line.removeprefix(prefix))
    except ValueError:
        built = None
    if (
        not line.startswith(prefix)
        or not isinstance(built, dict)
        or built.get("command") != CLI_NAMES[0]
        or built.get("aliases") != _aliases
        or built.get("namespace") != CLI_NAMESPACE
    ):
        raise ValueError("Missing or mismatched CLI identity. Rebuild the CLI with pnpm build.")


# A command or code run that calls `la` answers with the rows the retired
# account tools did, and its own text names the same ids. The match is loose
# on purpose: a configured CLI name, bare, escaped past an alias
# (`\la`) or ending a path, wherever a shell or a string literal could start a
# program, and ending at a redirection (`la</dev/null`) or at an escaped quote,
# as in arguments the stream could not parse (`[\"la\", ...]`). A command that
# only mentions the word loses its text on a share; a real call left out would
# publish another thread's output.
_COMMAND_ARG = {"Bash": "command", "ExecuteCode": "code"}
_PROGRAM = "|".join(map(re.escape, RECORDED_CLI_NAMES))
_RUNS_CLI = re.compile(
    rf"""(?:^|[\s;&|(`$"'=])(?:[^\s;&|()`$"'=]*/)?\\?({_PROGRAM})(?=$|[\s;&|()`"'<>\\])"""
)


def cli_program(name: Any, args: Any) -> str | None:
    """The first CLI name a Bash or ExecuteCode call may run.

    Arguments the stream could not parse arrive as text, which still says
    what ran.
    """
    arg = _COMMAND_ARG.get(name) if isinstance(name, str) else None
    if arg is None:
        return None
    text = args.get(arg) if isinstance(args, dict) else args
    match = _RUNS_CLI.search(text) if isinstance(text, str) else None
    return match[1] if match else None


CLI_CALLS_KEY = "cli_program_by_call"


def stamp_cli_calls(message: "AIMessage") -> None:
    """Keep custom commands recognizable after a rename or rollback.

    Both agent runtimes save this on the reply before its tools run. Stock
    names are always recognized, including on checkpoints without a stamp.
    """
    if CLI_NAMESPACE == "langalpha":
        return
    programs = {
        call["id"]: program
        for call in message.tool_calls
        if call.get("id") and (program := cli_program(call.get("name"), call.get("args")))
    }
    if programs:
        message.response_metadata[CLI_CALLS_KEY] = programs
