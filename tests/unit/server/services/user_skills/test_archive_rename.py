"""What validation and ``renamed_archive`` make of the less common archives:
a path the zip holds twice, and each frontmatter form a SKILL.md may name
itself in."""

import io
import warnings
import zipfile

import pytest
import yaml

from src.server.services.user_skills.validate import (
    archive_entries,
    renamed_archive,
    validate_skill_archive,
    zip_entry,
)

_BODY = "\n# brief\n\nname: brief stays in the body\n"


def _zip(*members: tuple[zipfile.ZipInfo | str, str]) -> bytes:
    buf = io.BytesIO()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # zipfile warns on a duplicate name
        with zipfile.ZipFile(buf, "w") as zf:
            for info, body in members:
                zf.writestr(info, body)
    return buf.getvalue()


def _renamed(frontmatter: str) -> str:
    raw = _zip(("brief/SKILL.md", f"---\n{frontmatter}---\n{_BODY}"))
    archive = renamed_archive(raw, old="brief", new="brief-edited")
    assert validate_skill_archive(archive, upload=True).name == "brief-edited"
    files = {rel: data for rel, data, _ in archive_entries(archive)}
    return files["SKILL.md"].decode()


def test_a_path_held_twice_takes_its_mode_with_its_bytes():
    skill = "---\nname: demo\ndescription: d\n---\n"
    raw = _zip(
        ("demo/SKILL.md", skill),
        (zip_entry("demo/run.sh", executable=True), "first"),
        (zip_entry("demo/./run.sh", executable=False), "second"),
    )
    validated = validate_skill_archive(raw, upload=True)
    assert {rel: (data, x) for rel, data, x in archive_entries(validated.canonical_zip)}[
        "run.sh"
    ] == (b"second", False)


@pytest.mark.parametrize(
    ("frontmatter", "expected"),
    [
        # The single-line forms keep every other byte.
        ("name: brief\ndescription: d\n", "name: brief-edited\ndescription: d\n"),
        ('name: "brief"  # was\ndescription: d\n', "name: brief-edited\ndescription: d\n"),
        # A block scalar and a value on the next line lose their continuation.
        ("name: >-\n  brief\n\ndescription: d\n", "name: brief-edited\n\ndescription: d\n"),
        ("description: d\nname:\n  brief\n", "description: d\nname: brief-edited\n"),
        # A quoted key; a nested `name` is not the skill's.
        (
            '"name": brief\ndescription: d\nmetadata:\n  name: x\n',
            "name: brief-edited\ndescription: d\nmetadata:\n  name: x\n",
        ),
    ],
)
def test_the_name_line_is_rewritten_in_place(frontmatter, expected):
    assert _renamed(frontmatter) == f"---\n{expected}---\n{_BODY}"


@pytest.mark.parametrize(
    "frontmatter",
    [
        "{name: brief, description: d}\n",
        "  name: brief\n  description: d\n",
        "name: x\ndescription: d\nname: brief\n",
        "description: d\n",
    ],
)
def test_a_form_one_line_cannot_rename_is_written_out_again(frontmatter):
    text = _renamed(frontmatter)
    assert text.endswith(f"\n---\n{_BODY}")
    block = text.split("---\n")[1]
    assert yaml.safe_load(block) == {"name": "brief-edited", "description": "d"}


def test_crlf_survives_both_paths():
    for frontmatter in ("name: |-\r\n  brief\r\ndescription: d\r\n", "{name: brief, description: d}\r\n"):
        raw = _zip(("brief/SKILL.md", f"---\r\n{frontmatter}---\r\nbody\r\n"))
        archive = renamed_archive(raw, old="brief", new="brief-edited")
        text = {rel: d for rel, d, _ in archive_entries(archive)}["SKILL.md"].decode()
        assert text.startswith("---\r\nname: brief-edited\r\ndescription: d\r\n---\r\nbody\r\n")


def test_a_name_yaml_reads_as_a_number_is_quoted():
    raw = _zip(("brief/SKILL.md", "---\nname: brief\ndescription: d\n---\n"))
    archive = renamed_archive(raw, old="brief", new="0755")
    assert validate_skill_archive(archive, upload=True).name == "0755"


def test_anchors_are_left_for_validation_to_refuse():
    skill = "---\nname: brief\ndescription: &d d\nother: *d\n---\n"
    raw = _zip(("brief/SKILL.md", skill))
    archive = renamed_archive(raw, old="brief", new="brief-edited")
    assert {rel: d for rel, d, _ in archive_entries(archive)}["SKILL.md"].decode() == skill
