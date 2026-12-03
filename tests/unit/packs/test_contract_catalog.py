"""The pack contract's catalog: committed as the code says it, versioned, and
compared across versions by what each line describes."""

from __future__ import annotations

import abc
import dataclasses
import datetime
import enum
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import ClassVar, NamedTuple, Protocol

import pydantic
import pytest

import src.packs as packs

ROOT = Path(__file__).resolve().parents[3]

_SPEC = importlib.util.spec_from_file_location("variant_contract", ROOT / "scripts/variant/contract.py")
contract = importlib.util.module_from_spec(_SPEC)
# A dataclass reads its module from sys.modules as it is made.
sys.modules[_SPEC.name] = contract
_SPEC.loader.exec_module(contract)

REGENERATE = "uv run python scripts/variant/contract.py --write"


def test_the_committed_catalog_is_what_the_code_says():
    """Generated in a fresh interpreter: this session's own setup replaces
    module functions (the pack list), which the catalog would describe."""
    run = subprocess.run(
        [sys.executable, "scripts/variant/contract.py", "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert run.returncode == 0, (
        f"{contract.CATALOG} differs from the code; run `{REGENERATE}` and review "
        f"`git diff {contract.CATALOG}`: a removed or changed line needs CONTRACT_VERSION "
        f"raised and a section in {contract.UPGRADING}\n{run.stdout[-2000:]}{run.stderr[-2000:]}"
    )


def test_the_catalog_carries_the_contract_version():
    version, _ = contract.parse((ROOT / contract.CATALOG).read_text())
    assert version == packs.CONTRACT_VERSION, f"run `{REGENERATE}`"


def test_every_version_after_the_first_has_upgrade_notes():
    notes = contract.upgrade_notes((ROOT / contract.UPGRADING).read_text())
    missing = [v for v in range(2, packs.CONTRACT_VERSION + 1) if not notes.get(v)]
    assert not missing, f"{contract.UPGRADING} has no `## <version>` section with words in it for {missing}"


OLD = """\
# header
[version]
version: 1

[a]
m.f: def (x: int) -> str
m.g: def () -> None
m.C: dataclass frozen
m.C.x: required field #1 int
"""


def _catalog(version: int, *lines: str) -> str:
    return "\n".join(["[version]", f"version: {version}", "", "[a]", *lines]) + "\n"


def test_an_added_line_is_additive_and_needs_no_new_version():
    new = OLD + "m.h: def () -> None\n"
    report, code = contract.since(OLD, new, "")
    assert code == 0
    assert "additive added [a] m.h: def () -> None" in report


def test_a_removed_or_changed_line_is_breaking_and_fails_without_a_new_version():
    new = _catalog(1, "m.f: def (x: int, y: int) -> str", "m.C: dataclass frozen", "m.C.x: required field #1 int")
    report, code = contract.since(OLD, new, "")
    assert code == 1
    assert "breaking changed [a] m.f: def (x: int) -> str  =>  m.f: def (x: int, y: int) -> str" in report
    assert "breaking removed [a] m.g: def () -> None" in report
    assert any(line.startswith("breaking lines and the version did not rise") for line in report)


@pytest.mark.parametrize(
    ("section", "before", "added", "breaks"),
    [
        # A field a constructor must now be given, on a class packs already build.
        ("a", ["m.C: dataclass frozen"], "m.C.y: required field #2 str", True),
        ("a", ["m.T: namedtuple"], "m.T.y: required field #2 str", True),
        ("a", ["m.M: model"], "m.M.y: required field str", True),
        ("a", ["m.C: dataclass frozen"], "m.C.y: field #2 str = ''", False),
        # The same field on a class that is new with it asks nothing of a pack.
        ("a", [], "m.C.y: required field #1 str", False),
        # A member every implementation of a protocol or abstract class must define.
        ("a", ["m.P: protocol"], "m.P.go: implement method def (self) -> None", True),
        ("a", ["m.P: protocol"], "m.P.name: implement attribute str", True),
        ("a", ["m.K: class"], "m.K.go: method def (self) -> None", False),
        # A name a pack may already have taken.
        ("reserved", [], "reserved.pack_name.mine", True),
        # A required member of a web part a pack fills; an optional one is not.
        ("web", ["web.slot.chat: ChatPart from slots/chat.ts"], "web.slot.chat.decks: required field", True),
        ("web", ["web.slot.chat: ChatPart from slots/chat.ts"], "web.slot.chat.decks: required method", True),
        ("web", ["web.slot.chat: ChatPart from slots/chat.ts"], "web.slot.chat.decks: optional field", False),
    ],
)
def test_an_added_line_that_asks_something_of_an_existing_pack_is_breaking(section, before, added, breaks):
    def catalog(*lines: str) -> str:
        return "\n".join(["[version]", "version: 1", "", f"[{section}: s]", *lines]) + "\n"

    report, code = contract.since(catalog(*before), catalog(*before, added), "")
    mark = "breaking" if breaks else "additive"
    assert any(line.startswith(f"{mark} added [{section}] {added}") for line in report), report
    assert code == (1 if breaks else 0)


def test_a_new_version_needs_its_notes_and_prints_them():
    new = _catalog(2, "m.f: def (x: int) -> str", "m.C: dataclass frozen", "m.C.x: required field #1 int")
    report, code = contract.since(OLD, new, "# Upgrading\n")
    assert code == 1
    assert f"{contract.UPGRADING} has no section for version 2" in report

    report, code = contract.since(OLD, new, "# Upgrading\n\n## 2\n\n## 3\nm.h is new.\n")
    assert code == 1
    assert f"{contract.UPGRADING} has an empty section for version 2" in report

    report, code = contract.since(OLD, new, "# Upgrading\n\n## 2\nm.g is gone.\nCall m.f.\n")
    assert code == 0
    assert report[report.index("## 2") + 1] == "m.g is gone.\nCall m.f."


def test_lines_match_by_section_and_name():
    """One name may be listed in two sections (in full, and by name only), and
    the version line is never a change of its own."""
    old = "[version]\nversion: 1\n[a]\nm.f: def ()\n[b]\nm.f\n"
    new = "[version]\nversion: 1\n[a]\nm.f: def ()\n[b]\nm.f\n[c]\nm.f\n"
    changes = contract.compare(old, new)
    assert [(c.section, c.kind) for c in changes] == [("c", "added")]


def test_each_line_names_what_it_describes_once():
    """Lines are matched by name, so two lines of one section never share it."""
    text = (ROOT / contract.CATALOG).read_text()
    _, sections = contract.parse(text)
    for title, _ in contract.SECTIONS[1:]:
        body = text.split(f"[{title}]\n", 1)[1].split("\n\n", 1)[0].splitlines()
        assert len(body) == len(sections[title.split(":", 1)[0]]), title
    assert not re.search(r" at 0x[0-9a-f]+|/Users/|/home/", text)


# --- the lines the generator writes -------------------------------------------


@dataclasses.dataclass(frozen=True)
class _Record:
    name: str
    size: int = 0
    tags: tuple[str, ...] = dataclasses.field(default=(), kw_only=True)
    who: str = dataclasses.field(kw_only=True)


class _Pair(NamedTuple):
    left: str
    right: int = 1


class _Model(pydantic.BaseModel):
    b: int = 2
    a: str


class _Implemented(Protocol):
    name: str

    def go(self) -> None: ...


class _Abstract(abc.ABC):
    @abc.abstractmethod
    def must(self) -> None: ...

    def given(self) -> None: ...


class _Colour(enum.Enum):
    RED = "red"


def _lines(cls: type) -> list[str]:
    return list(contract._class_lines("m.X", cls))


def test_fields_say_whether_a_constructor_needs_them_and_where_it_takes_them():
    """A dataclass's and a namedtuple's positional fields carry their place;
    a keyword-only field and a model's fields have none."""
    assert _lines(_Record)[1:] == [
        "m.X.name: required field #1 str",
        "m.X.size: field #2 int = 0",
        "m.X.tags: field tuple[str, ...] = ()",
        "m.X.who: required field str",
    ]
    assert _lines(_Pair)[1:3] == ["m.X.left: required field #1 str", "m.X.right: field #2 int = 1"]
    assert _lines(_Model)[1:3] == ["m.X.b: field int = 2", "m.X.a: required field str"]


def test_members_a_pack_must_define_are_marked_implement():
    assert _lines(_Implemented) == [
        "m.X: protocol",
        "m.X.go: implement method def (self) -> None",
        "m.X.name: implement attribute str",
    ]
    assert _lines(_Abstract) == [
        "m.X: class",
        "m.X.must: implement method def (self) -> None",
        "m.X.given: method def (self) -> None",
    ]


class _Constants:
    codes: ClassVar[frozenset[str]] = frozenset({"b", "a"})
    limit = 3
    when: ClassVar[datetime.timedelta] = datetime.timedelta(days=1)
    _hidden: ClassVar[int] = 1

    class Nested: ...

    def go(self) -> None: ...

    @property
    def size(self) -> int:
        return 0


class _Configured(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)
    a: int = 0


class _Encoder(json.JSONEncoder):
    item_separator = ","


def test_a_class_constant_is_listed_with_its_type_and_literal_value():
    assert _lines(_Constants) == [
        "m.X: class",
        "m.X.codes: class constant frozenset[str] = frozenset({'a', 'b'})",
        "m.X.limit: class constant int = 3",
        "m.X.when: class constant datetime.timedelta",
        "m.X.go: method def (self) -> None",
        "m.X.size: property int",
    ]


def test_a_library_base_s_and_a_private_class_attribute_are_not_listed():
    """Setting a name a library base defines answers that library, and what a
    library base holds is the library's."""
    assert _lines(_Configured) == ["m.X: model", "m.X.a: field int = 0"]
    assert _lines(_Encoder) == ["m.X: class"]


def test_a_removed_class_constant_is_breaking_and_an_added_one_additive():
    old = _catalog(1, "m.C: dataclass frozen", "m.C.codes: class constant frozenset[str] = frozenset({'a'})")
    renamed = _catalog(1, "m.C: dataclass frozen", "m.C.answers: class constant frozenset[str] = frozenset({'a'})")
    report, code = contract.since(old, renamed, "")
    assert code == 1
    assert "breaking removed [a] m.C.codes: class constant frozenset[str] = frozenset({'a'})" in report
    assert "additive added [a] m.C.answers: class constant frozenset[str] = frozenset({'a'})" in report


@pytest.mark.parametrize(
    ("value", "line"),
    [
        ("lead", "m.X: constant str = 'lead'"),
        (20, "m.X: constant int = 20"),
        (1.5, "m.X: constant float = 1.5"),
        (False, "m.X: constant bool = False"),
        (("a", 1, None), "m.X: constant tuple = ('a', 1, None)"),
        (("a",), "m.X: constant tuple = ('a',)"),
        (["b", "a"], "m.X: constant list = ['b', 'a']"),
        ({"b", "a", "c"}, "m.X: constant set = {'a', 'b', 'c'}"),
        (frozenset({2, 10, 1}), "m.X: constant frozenset = frozenset({1, 2, 10})"),
        (frozenset(), "m.X: constant frozenset = frozenset()"),
        ({"b": (1, 2), "a": {"y", "x"}}, "m.X: constant dict = {'a': {'x', 'y'}, 'b': (1, 2)}"),
        (_Colour.RED, "m.X: constant _Colour = _Colour.RED"),
        ({"a": object()}, "m.X: constant dict"),
        (datetime.timedelta(days=1), "m.X: constant timedelta"),
    ],
)
def test_a_constant_shows_its_value_where_it_is_a_literal(value, line):
    assert list(contract._describe("m.X", value)) == [line]


def test_a_literal_is_spelled_the_same_under_any_hash_seed():
    """Set order follows the hash seed; the catalog's does not, a class
    constant's included."""
    code = (
        "import importlib.util, sys\n"
        f"spec = importlib.util.spec_from_file_location('c', {str(ROOT / 'scripts/variant/contract.py')!r})\n"
        "c = importlib.util.module_from_spec(spec); sys.modules['c'] = c; spec.loader.exec_module(c)\n"
        "print(c._literal({'x' + str(i): frozenset({'p', 'q', 'r', str(i)}) for i in range(30)}))\n"
        "K = type('K', (), {'tags': frozenset(str(i) for i in range(30)), 'names': {'b', 'a', 'c'}})\n"
        "print(list(c._class_lines('m.K', K)))\n"
    )
    spelled = {
        subprocess.run(
            [sys.executable, "-c", code],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for seed in ("1", "77", "4242")
    }
    assert len(spelled) == 1
