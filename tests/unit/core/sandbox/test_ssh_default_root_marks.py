"""The probe's look at the default folders' marks, run in a real bash.

The marks are on the machine alone: a computer of another account, or of
another server, is in no database the suggestion reads, and a default folder
it holds was suggested anyway, refused at create and only offered to be
taken over.
"""

from __future__ import annotations

import subprocess

from harness.core.sandbox.providers._ssh_root import (
    DEFAULT_ROOT_MARKS_SH,
    ROOT_MARKER,
    default_root_marks,
)

LIVE = "a" * 32
GONE = "b" * 32


def _marks(home) -> dict[str, str]:
    out = subprocess.run(
        ["bash", "-c", f'h="$1"\n{DEFAULT_ROOT_MARKS_SH}', "probe", str(home)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    facts = dict(line.partition("=")[::2] for line in out.splitlines())
    return default_root_marks(str(home), facts)


def test_only_marks_naming_a_computer_still_on_the_login_hold_a_folder(tmp_path):
    (tmp_path / ".langalpha" / "computers" / LIVE).mkdir(parents=True)
    for name, owner in (("langalpha", LIVE), ("langalpha-2", GONE), ("langalpha-4", LIVE)):
        (tmp_path / name).mkdir()
        # As a start writes it, and as a take-over's claim writes it.
        (tmp_path / name / ROOT_MARKER).write_text(owner + ("\n" if name == "langalpha" else ""))
    (tmp_path / "langalpha-3").mkdir()
    # A link is refused by the claim on its own grounds, not as marked.
    (tmp_path / "langalpha-5").symlink_to(tmp_path / "langalpha")

    assert _marks(tmp_path) == {
        f"{tmp_path}/langalpha": LIVE,
        f"{tmp_path}/langalpha-4": LIVE,
    }


def test_a_home_with_no_default_folders_holds_none(tmp_path):
    assert _marks(tmp_path) == {}
