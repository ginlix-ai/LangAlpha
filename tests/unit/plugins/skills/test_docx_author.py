"""The docx scripts sign a comment and a tracked change with the product's
name, which every command on a computer is told, unless --author names someone."""

import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

from lxml import etree
import pytest

SCRIPTS = (
    Path(__file__).resolve().parents[4]
    / "plugins/langalpha_deliverables/skills/docx/scripts"
)
W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
PACKAGE = "http://schemas.openxmlformats.org/package/2006"
PARTS = {
    "[Content_Types].xml": f'<Types xmlns="{PACKAGE}/content-types">'
    '<Default Extension="xml" ContentType="application/xml"/></Types>',
    "word/_rels/document.xml.rels": f'<Relationships xmlns="{PACKAGE}/relationships"/>',
    "word/document.xml": f'<w:document xmlns:w="{W}"><w:body><w:p><w:r>'
    "<w:t>Revenue up 8 percent</w:t></w:r></w:p></w:body></w:document>",
}


@pytest.fixture
def draft(tmp_path) -> Path:
    path = tmp_path / "draft.docx"
    with zipfile.ZipFile(path, "w") as package:
        for name, text in PARTS.items():
            package.writestr(name, text)
    return path


def _run(product: str | None, script: str, *args: str) -> dict:
    env = {k: v for k, v in os.environ.items() if k != "LANGALPHA_PRODUCT_NAME"}
    if product is not None:
        env["LANGALPHA_PRODUCT_NAME"] = product
    done = subprocess.run(
        [sys.executable, str(SCRIPTS / script), *args],
        env=env, capture_output=True, check=True, text=True,
    )
    return json.loads(done.stdout)


def _authors(path: Path, part: str) -> set[str]:
    with zipfile.ZipFile(path) as package:
        root = etree.fromstring(package.read(part))
    return {e.get(f"{{{W}}}author") for e in root.iter() if e.get(f"{{{W}}}author")}


@pytest.mark.parametrize(
    ("product", "author"),
    [("Acme's Lab é", "Acme's Lab é"), (None, "LangAlpha"), (" ", "LangAlpha")],
)
def test_an_edit_is_signed_with_the_products_name(draft, product, author):
    _run(product, "redline.py", "replace", str(draft), "--find", "8", "--with", "9")
    added = _run(product, "comments.py", "add", str(draft), "--paragraph", "0", "--text", "Why?")
    _run(product, "comments.py", "reply", str(draft), "--to", str(added["id"]), "--text", "Q3")
    assert _authors(draft, "word/document.xml") == {author}
    assert _authors(draft, "word/comments.xml") == {author}


def test_a_named_author_wins(draft):
    _run("Acme", "redline.py", "delete", str(draft), "--paragraph", "0", "--author", "Ana")
    assert _authors(draft, "word/document.xml") == {"Ana"}
