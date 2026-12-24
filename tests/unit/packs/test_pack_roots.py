"""Where packs and their bundles are found: ``config.yaml``'s ``pack_roots``
after ``src/packs``, and a pack's own ``plugins/`` folder, whose bundles are
that pack's."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

import src.packs as packs
from harness.agent import parts
from harness.agent.parts import AgentPart
from harness.config import plugins
from src.config import pack_roots
from src.config.pack_roots import DEFAULT_ROOT, REPOSITORY, PackRootsError, roots_listed
from src.packs import PackError


@pytest.mark.parametrize(
    "named", ["examples/packs", ["examples/packs", 3], ["examples/packs", " "], {"a": 1}]
)
def test_a_pack_roots_that_is_not_a_list_of_folders_is_refused(named):
    with pytest.raises(PackRootsError, match="pack_roots is a list of folders"):
        roots_listed({"pack_roots": named})


def test_roots_follow_src_packs_once_each():
    got = roots_listed(
        {"pack_roots": ["examples/packs", "src/packs", "examples/packs/", "examples/../examples/packs"]}
    )
    assert got == (DEFAULT_ROOT, (REPOSITORY / "examples" / "packs").resolve())
    assert roots_listed({}) == roots_listed({"pack_roots": None}) == (DEFAULT_ROOT,)


def _pack(root: Path, name: str, *bundles: str) -> Path:
    folder = root / name
    folder.mkdir(parents=True)
    (folder / "pack.py").write_text("")
    for bundle in bundles:
        (folder / "plugins" / bundle).mkdir(parents=True)
        (folder / "plugins" / bundle / "plugin.json").write_text(
            json.dumps({"name": bundle.replace("_", "-"), "version": "1.0.0"})
        )
    return folder


@pytest.fixture
def roots(monkeypatch):
    """``roots(*folders)`` makes them this test's pack roots, after
    ``src/packs``."""

    def _roots(*folders: Path) -> None:
        made = (DEFAULT_ROOT, *folders)
        monkeypatch.setattr(pack_roots, "pack_roots", lambda: made)

    return _roots


def test_a_root_that_is_not_a_folder_is_refused(roots, tmp_path):
    roots(tmp_path / "gone")
    with pytest.raises(PackError, match="pack_roots names .*gone, which is not a folder"):
        packs._folders()


def test_one_pack_in_two_roots_is_refused(roots, tmp_path):
    _pack(tmp_path / "a", "twice")
    _pack(tmp_path / "b", "twice")
    roots(tmp_path / "a", tmp_path / "b")
    with pytest.raises(PackError, match="the pack 'twice' is in two roots"):
        packs._folders()


def test_a_pack_with_bundles_and_no_agent_part_is_refused(roots, tmp_path, monkeypatch):
    folder = _pack(tmp_path, "partless", "partless_extra")
    (folder / "pack.py").write_text('from src.packs import Pack\nPACK = Pack(name="partless")\n')
    roots(tmp_path)
    monkeypatch.setattr(packs, "__path__", [*packs.__path__, str(tmp_path)])
    monkeypatch.delitem(sys.modules, "src.packs.partless", raising=False)
    monkeypatch.delitem(sys.modules, "src.packs.partless.pack", raising=False)
    with pytest.raises(PackError, match="has no agent part to ship them"):
        packs._load_pack("partless", folder)


def test_bundle_folders_are_plugins_then_each_packs_own(roots, tmp_path):
    _pack(tmp_path, "b_pack", "b_extra")
    _pack(tmp_path, "a_pack", "a_extra")
    _pack(tmp_path, "bare")
    roots(tmp_path)

    assert plugins.bundle_folders()[0] == plugins.BUNDLES_DIR
    assert plugins.bundle_folders()[-2:] == [
        tmp_path / "a_pack" / "plugins",
        tmp_path / "b_pack" / "plugins",
    ]


def test_two_bundles_of_one_name_stop_the_load(roots, tmp_path):
    taken = next(p.name for p in sorted(plugins.BUNDLES_DIR.iterdir()) if p.is_dir())
    _pack(tmp_path, "clash", taken)
    roots(tmp_path)

    with pytest.raises(plugins.BundleError, match=f"'{taken}' is in two folders: plugins/{taken} and "):
        plugins.bundles_on_disk()


def test_a_packs_own_bundle_loads_only_while_its_pack_runs(roots, tmp_path, installing):
    _pack(tmp_path, "demo", "demo_extra")
    roots(tmp_path)
    session = parts.installed()

    installing(session, absent=(*parts.absent(), AgentPart(name="demo")))
    assert "demo-extra" in {b.package for b in plugins.bundles_on_disk()}
    assert "demo-extra" not in {b.package for b in plugins.bundles()}

    installing((*session, AgentPart(name="demo", bundles=lambda: ("demo-extra",))))
    assert "demo-extra" in {b.package for b in plugins.bundles()}


def test_a_running_pack_ships_every_bundle_in_its_own_folder(roots, tmp_path, installing):
    _pack(tmp_path, "demo", "demo_extra")
    roots(tmp_path)

    with pytest.raises(ValueError, match="its agent part does not ship it: name 'demo-extra'"):
        installing((*parts.installed(), AgentPart(name="demo")))


def test_a_part_ships_no_bundle_in_another_packs_folder(roots, tmp_path, installing):
    _pack(tmp_path, "demo", "demo_extra")
    roots(tmp_path)

    with pytest.raises(ValueError, match="in the 'demo' pack's own folder"):
        installing(
            (*parts.installed(), AgentPart(name="other", bundles=lambda: ("demo-extra",)))
        )
