"""What the document scripts read out of a file that a plain sample does not show."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import zipfile

from openpyxl import Workbook
from openpyxl.worksheet.formula import ArrayFormula
from pptx import Presentation
from pypdf.generic import (
    ArrayObject,
    ByteStringObject,
    DictionaryObject,
    NameObject,
)
import pytest

SKILLS = Path(__file__).resolve().parents[4] / "plugins/langalpha_deliverables/skills"


@pytest.fixture
def script(monkeypatch):
    """A skill's script as a module, its siblings importable as when it is run."""
    def load(path: str):
        target = SKILLS / path
        monkeypatch.syspath_prepend(str(target.parent))
        spec = importlib.util.spec_from_file_location(f"skill_{target.parts[-3]}_{target.stem}", target)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return load


def test_signed_fields_whose_names_are_not_text_stay_apart(script):
    def signed(name: bytes):
        return DictionaryObject({
            NameObject("/FT"): NameObject("/Sig"),
            NameObject("/T"): ByteStringObject(name),
            NameObject("/V"): DictionaryObject({
                NameObject("/ByteRange"): ArrayObject(), NameObject("/Contents"): ByteStringObject(b"x"),
            }),
        })
    form = DictionaryObject({NameObject("/Fields"): ArrayObject([signed(b"\x9fHi"), signed(b"\xadHi")])})
    names = {name for name, _, _ in script("pdf/scripts/pdf_common.py").populated_signatures(form)}
    assert len(names) == 2


@pytest.mark.parametrize("target", ["../media/our%20logo.png", "/ppt/media/our%20logo.png"])
@pytest.mark.parametrize("member", ["our%20logo.png", "our logo.png"])
def test_a_deck_check_finds_what_a_picture_links_and_survives_a_broken_part(script, tmp_path, target, member):
    deck = tmp_path / "deck.pptx"
    Presentation().save(deck)
    relation = f'<Relationships><Relationship Id="rId9" Type="image" Target="{target}"/></Relationships>'
    with zipfile.ZipFile(deck, "a") as package:
        package.writestr(f"ppt/media/{member}", b"png")
        package.writestr("ppt/media/unused.png", b"png")
        package.writestr("ppt/slides/_rels/slide9.xml.rels", relation)
        package.writestr("ppt/unused/_rels/foo.xml.rels", b"")
    findings = script("pptx/scripts/check.py").check(deck, None, False)["findings"]
    examples = {f["check"]: f["examples"] for f in findings}
    assert examples["package_media"] == ["ppt/media/unused.png"]
    assert examples["package_rels"] == ["ppt/unused/_rels/foo.xml.rels"]


def test_an_audit_reads_an_array_formula(tmp_path):
    book = Workbook()
    book.active["A1"] = ArrayFormula("A1:A1", "=SUM([rates.xlsx]Curve!B2:B3*0.37)")
    book.save(tmp_path / "book.xlsx")
    done = subprocess.run(
        [sys.executable, str(SKILLS / "xlsx/scripts/audit.py"), str(tmp_path / "book.xlsx")],
        capture_output=True, check=True, text=True,
    )
    examples = {f["check"]: f["examples"] for f in json.loads(done.stdout)["findings"]}
    assert examples["references_external"] == ["Sheet!A1 ([rates.xlsx]Curve!B2:B3)"]
    assert examples["formula_hardcode"] == ["Sheet!A1 (0.37)"]


def test_a_docx_render_that_times_out_keeps_the_last_one(script, tmp_path, monkeypatch):
    render = script("docx/scripts/render.py")
    (tmp_path / "a.docx").touch()
    page = tmp_path / "out/page-1.png"
    page.parent.mkdir()
    page.touch()

    def hang(command, *, timeout, **_):
        raise subprocess.TimeoutExpired(command, timeout)

    monkeypatch.setattr(render.subprocess, "run", hang)
    with pytest.raises(SystemExit, match="took longer than 180s .* is kept"):
        render.main([str(tmp_path / "a.docx"), "--out", str(page.parent)])
    assert page.exists()
    assert not list(tmp_path.glob(".render-*"))
