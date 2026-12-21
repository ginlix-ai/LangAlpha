"""Names shipped with the CLI, independent of the agent's product identity."""

import json
import re
from pathlib import Path, PurePosixPath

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
_recorded_names = dict.fromkeys((*CLI_NAMES, "langalpha", "la"))
RECORDED_CLI_PROGRAM = "(?:" + "|".join(map(re.escape, _recorded_names)) + ")"
CLI_NAMESPACE = _identity["namespace"]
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


def protected_config_dirs(app_dir: str) -> tuple[str, ...]:
    """Keep the app's tokens and the CLI's sign-ins out of agent file calls."""
    cli_dir = str(PurePosixPath(app_dir).with_name(CLI_NAMESPACE))
    return (app_dir,) if cli_dir == app_dir else (app_dir, cli_dir)
