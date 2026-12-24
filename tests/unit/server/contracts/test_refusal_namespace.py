"""A pack refuses under its own code, ``<pack>.<name>``, and no code of the
base has a dot, so the two namespaces cannot meet with no registry of codes."""

import ast
from pathlib import Path

import pytest

from src.server.contracts import refusals
from src.server.contracts.refusals import Refusal, pack_refusal

_SERVER_SRC = Path(refusals.__file__).parents[1]


def _named_code(target: ast.expr) -> bool:
    """Whether an assignment's target holds a code by its name: ``code``
    (an exception's class attribute, a local a function answers with, or
    ``self.code``) or a constant named ``*_CODE``."""
    name = getattr(target, "id", None) or getattr(target, "attr", None) or ""
    return name == "code" or name.endswith("_CODE")


def _literal_codes() -> list[tuple[str, str]]:
    """Every string literal the server gives as a ``code``: a dict's
    ``"code"`` value, a call's ``code=`` argument, or a value assigned to a
    name that holds a code. A string with white space assigned to such a name
    is prose that happens to share it, not a code, and is left out."""
    found = []
    for path in sorted(_SERVER_SRC.rglob("*.py")):
        rel = str(path.relative_to(_SERVER_SRC))
        for node in ast.walk(ast.parse(path.read_text())):
            values = []
            if isinstance(node, ast.Dict):
                values = [
                    value
                    for key, value in zip(node.keys, node.values)
                    if isinstance(key, ast.Constant) and key.value == "code"
                ]
            elif isinstance(node, ast.Call):
                values = [kw.value for kw in node.keywords if kw.arg == "code"]
            elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                if any(_named_code(target) for target in targets) and not (
                    isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)
                    and any(c.isspace() for c in node.value.value)
                ):
                    values = [node.value]
            found += [
                (f"{rel}:{value.lineno}", value.value)
                for value in values
                if isinstance(value, ast.Constant) and isinstance(value.value, str)
            ]
    return found


def test_no_code_of_the_server_has_a_dot():
    codes = _literal_codes()
    # The scan sees the codes the server writes, not an empty tree, in each
    # form: a class attribute, a function's local, and a ``*_CODE`` constant.
    assert len(codes) > 20, codes
    seen = {code for _, code in codes}
    assert {"ssh_computer_limit", "no_room", "token_refused", "missing_code"} <= seen
    dotted = [(where, code) for where, code in codes if "." in code]
    assert not dotted, f"a server code with a dot could be a pack's: {dotted}"


def test_a_packs_refusal_carries_its_code_message_and_fields():
    refusal = pack_refusal(
        "notes", "too_long", "That note is too long.", limit=500, name="kept"
    )

    assert isinstance(refusal, Refusal)
    assert refusal.status_code == 409
    assert refusal.detail == {
        "code": "notes.too_long",
        "message": "That note is too long.",
        "limit": 500,
        "name": "kept",
    }
    # Read where it is not answered as a response: a tool result.
    assert str(refusal) == "That note is too long."


def test_a_packs_refusal_takes_its_status():
    assert pack_refusal("notes", "gone", "It is gone.", status_code=410).status_code == 410


@pytest.mark.parametrize(
    ("pack", "name", "fields", "words"),
    [
        ("Notes", "too_long", {}, "pack name"),
        ("notes.x", "too_long", {}, "pack name"),
        ("notes", "too.long", {}, "code name"),
        ("notes", "1st", {}, "code name"),
        ("notes", "too_long", {"code": "other"}, "cannot set code"),
        ("notes", "too_long", {"message": "other"}, "cannot set message"),
        ("notes", "too_long", {"type": "other"}, "cannot set type"),
        ("notes", "too_long", {"link": {"to": "/"}}, "cannot set link"),
    ],
)
def test_a_malformed_pack_refusal_is_refused(pack, name, fields, words):
    with pytest.raises(ValueError, match=words):
        pack_refusal(pack, name, "Refused.", **fields)
