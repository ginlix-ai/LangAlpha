"""Why a runtime install did not finish, in words its owner can act on.

The install script says what it knows in ``WHY_MARK`` lines, one per package
that could not go along, and a full disk is recognized in whatever a tool
printed of it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

from .ssh_errors import SSHConnectError

WHY_MARK = "__why "
ShortfallKind = Literal["packages", "space", "other"]

# Reads what uv printed and says it in one line. Run by the new venv's Python.
REASON = r"""import re, sys
# A package's own build may print more than colors.
text = re.sub(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)?)", "", sys.stdin.buffer.read().decode("utf-8", "replace"))
text = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", " ", text.replace("\r\n", "\n"))
out = re.findall(r"^ - ([^\s=]+)==(\S+)", text, re.M)
new = dict(re.findall(r"^ \+ ([^\s=]+)==(\S+)", text, re.M))
if re.search(r"no space left|quota exceeded|os error (?:28|122)\b", text, re.I):
    say = "no space left on the disk"
elif out:
    name, had = out[0]
    say = f"needs {name} {new[name]}, and {had} is already installed" if name in new else f"would remove {name} {had}"
else:
    # Without the bars and arrows uv draws, which are its only non-ASCII.
    say = " ".join(re.sub(r"[^\x00-\x7f]", " ", l) for l in text.splitlines() if not l.startswith(("Using Python", "warning:")))
    # uv reasons aloud. Its first step names the conflict, and the pins are ours.
    if because := re.search(r"\bBecause (.+?)(?:,? we can conclude|\. And |$)", " ".join(say.split())):
        say = re.sub(r" and (?:you require )?(\S+==\S+)$", r", but this update installs \1", because[1])
say = " ".join(say.split())
sys.stdout.buffer.write((say if len(say) <= 300 else say[:300].rpartition(" ")[0] + " ...").encode())
"""

_NO_SPACE = re.compile(
    r"no space left|disk quota exceeded|os error (?:28|122)\b|wrote only \d+ of",
    re.IGNORECASE,
)


def redacted(text: str) -> str:
    """*text* with every URL cut to its host, since a private index or a signed
    download carries its credentials in the rest."""
    return re.sub(r"\b([a-z][a-z0-9+.-]*://)(?:[^\s/@]*@)?([^\s/?#`'\"]+)[^\s`'\"]*", r"\1\2", text, flags=re.I)


@dataclass(frozen=True)
class Shortfall:
    """``packages`` are the owner's own that could not go along, ``reason``
    what stood in the way."""

    kind: ShortfallKind
    reason: str = ""
    packages: tuple[str, ...] = ()

    @classmethod
    def read(cls, output: str) -> Shortfall:
        """What a failed install's output says of why."""
        output = redacted(output)
        if _NO_SPACE.search(output):
            return cls("space")
        whys = [
            line.removeprefix(WHY_MARK).partition("\t")
            for line in output.splitlines()
            if line.startswith(WHY_MARK)
        ]
        if not whys:
            return cls("other")
        return cls(
            "packages",
            "; ".join(
                why if why.startswith(name) else f"{name}: {why}" for name, _, why in whys if why
            )[:1000],
            tuple(name for name, _, _ in whys),
        )

    @classmethod
    def of(cls, error: RuntimeError) -> Shortfall:
        """Why an install that raised did not finish."""
        if isinstance(error, InstallShort):
            return error.shortfall
        read = cls.read(str(error))
        if read.kind == "other" and isinstance(error, SSHConnectError):
            return cls("other", redacted(str(error)))  # worded for the owner
        return read

    @property
    def for_owner(self) -> str:
        """What a start with no working runtime to stay on fails with."""
        if self.kind == "space":
            return self.reason or "There is not enough free space on the disk to set up Python."
        names = ", ".join(self.packages)
        return f"These packages could not move to the new Python environment: {names}. {self.reason}".strip()


class InstallShort(SSHConnectError):
    """An install that did not finish, with a reason its owner can act on."""

    def __init__(self, shortfall: Shortfall) -> None:
        self.shortfall = shortfall
        super().__init__("runtime_unavailable", shortfall.for_owner)
