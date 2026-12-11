"""The toolset table a server ships is ``units.json`` with the wheels its
agent parts give: the same table for the same parts, the file itself for
none, and a refusal at install for a name two claim."""

from __future__ import annotations

import base64
import copy
import json
import posixpath
import shlex
from pathlib import Path

import pytest

from harness.agent.parts import AgentPart, SandboxWheel, WheelRelease
from harness.core.sandbox import toolset_table
from harness.core.sandbox._shared import TOOLSET_SOURCE_DIR, _internal_package_uploads, package_files
from harness.core.sandbox.providers._image_recipe import Copy, Run, toolset_steps, toolset_tag
from harness.core.sandbox.root_package import RootPackage
from harness.core.sandbox.toolset_runtime import units
from tests.unit.core.sandbox.test_toolset_runtime import PLATFORM, Box

_ROOT = Path(__file__).resolve().parents[4]
_SHA = "ab" * 32
_CONVERGE = "python3 -IS /opt/langalpha/toolset_runtime converge"
#: Where the table's own wheel is exposed, which a part's wheel goes beside.
_SITE = posixpath.dirname(next(u for u in units.load().units if u["kind"] == "wheel")["expose"][0])


def _wheel(name: str = "toypkg", version: str = "1.0.0", sha256: str = _SHA, url: str = "") -> SandboxWheel:
    release = WheelRelease(url=url or f"https://example.com/{name}-{version}-py3-none-any.whl", sha256=sha256, size=10)
    return SandboxWheel(name=name, version=version, linux_x64=release, linux_arm64=release)


def _part(name: str, *wheels: SandboxWheel) -> AgentPart:
    return AgentPart(name=name, sandbox_wheels=lambda: wheels)


def _uploads() -> dict[str, Path | bytes]:
    return {str(rel): local for local, rel, _ in _internal_package_uploads(_ROOT / "src")}


@pytest.fixture
def with_parts(installing):
    """Install agent parts for one test; the session's are restored after."""
    return lambda *parts: installing(parts)


def test_with_no_wheel_the_table_is_the_file_and_names_nothing_anew(with_parts):
    """A deployment whose parts give no wheel keeps every image, snapshot and
    template name, and ships the runtime byte for byte as before."""
    with_parts(AgentPart(name="plain"))
    shipped = units.load()
    on_disk = tuple((p.name, p.read_bytes()) for p in package_files(TOOLSET_SOURCE_DIR))

    assert toolset_table.table() == shipped
    assert toolset_tag() == f"{shipped.revision}-{shipped.version[:8]}"
    assert toolset_table.package() == on_disk
    read = RootPackage(TOOLSET_SOURCE_DIR, "/private", files=lambda: on_disk)
    made = RootPackage(TOOLSET_SOURCE_DIR, "/private", files=toolset_table.package)
    assert (made.code, made.manifest) == (read.code, read.manifest)
    assert _uploads()["toolset_runtime/units.json"] == (TOOLSET_SOURCE_DIR / "units.json").read_bytes()
    (_, run) = toolset_steps()
    assert run == Run((f"{_CONVERGE} --strict",))


def test_a_parts_wheels_follow_the_tables_own_units_at_its_revision(with_parts):
    with_parts(_part("probe", _wheel("toypkg"), _wheel("anotherpkg")))
    shipped = units.load()

    table = toolset_table.table()

    assert table.revision == shipped.revision
    assert table.units[: len(shipped.units)] == shipped.units
    added = table.units[len(shipped.units) :]
    assert [unit["name"] for unit in added] == ["anotherpkg", "toypkg"]
    assert added[1] == {
        "name": "toypkg",
        "version": "1.0.0",
        "kind": "wheel",
        "file": "toypkg.pth",
        "expose": [f"{_SITE}/langalpha-toypkg.pth"],
        "platforms": {
            platform: {"url": "https://example.com/toypkg-1.0.0-py3-none-any.whl", "sha256": _SHA, "size": 10}
            for platform in ("linux-x64", "linux-arm64")
        },
    }
    assert table.version != shipped.version
    assert toolset_tag() == f"{shipped.revision}-{table.version[:8]}"


def test_a_parts_wheels_are_asked_once_when_it_is_installed(with_parts):
    """The version a computer is stamped with and the copy root runs are
    named from the table, so it stays put while the process runs."""
    asked = []

    def wheels() -> tuple[SandboxWheel, ...]:
        asked.append(1)
        return (_wheel(version=f"1.0.{len(asked)}"),)

    with_parts(AgentPart(name="probe", sandbox_wheels=wheels))
    first = toolset_table.table()
    toolset_table.package()

    assert toolset_table.table() == first
    assert len(asked) == 1


def test_every_shipping_path_carries_the_one_package(with_parts):
    """The asset sync, root's copy and the image build ship one table, which
    a machine reads back as the version the server stamps."""
    with_parts(_part("probe", _wheel()))
    package = dict(toolset_table.package())
    made = package["units.json"]

    assert units.validate(json.loads(made)).version == toolset_table.table().version
    uploads = _uploads()
    assert {name: uploads[f"toolset_runtime/{name}"] for name in package} == package
    copied, run = toolset_steps()
    assert isinstance(copied, Copy) and set(copied.files) == set(package)
    strict, write, converge = run.commands
    assert base64.b64decode(shlex.split(write)[1]) == made
    assert write.endswith("> /opt/langalpha/toolset_parts.json")
    # The file's own units fail the build; a part's wheel is left to the
    # computer's converge and its retry clock.
    assert strict == f"{_CONVERGE} --strict"
    assert converge == f"{_CONVERGE} --units /opt/langalpha/toolset_parts.json"


def test_an_image_build_fails_on_the_files_units_and_not_on_a_parts_wheel(tmp_path):
    """The build's commands run against a box: a part's wheel whose release
    is gone leaves the build going and the machine short of the table's
    version, which its converge then reaches."""
    box = Box(tmp_path)
    engine, wheel = box.engine("1.0.0"), box.wheel("1.0.0")
    file_table = box.write(engine, revision=3)
    assert box.converge("--strict")[0] == 0

    dead = copy.deepcopy(wheel)
    dead["platforms"][PLATFORM]["sha256"] = "0" * 64
    made = box.write(engine, dead, revision=3)
    code, answer = box.converge()

    assert code == 0
    assert answer["units"] == {"agent-browser": "current", "toypkg": "failed:digest"}
    assert answer["version"] == units.version(file_table) != units.version(made)
    assert box.converge("--strict")[0] == 1


def test_the_same_wheels_make_the_same_table_whatever_order_the_parts_run_in(with_parts):
    with_parts(_part("a", _wheel("toypkg")), _part("b", _wheel("anotherpkg")))
    first = toolset_table.table()
    with_parts(_part("b", _wheel("anotherpkg")), _part("a", _wheel("toypkg")))

    assert toolset_table.table() == first
    assert toolset_table.table().version == first.version


def test_another_wheel_moves_the_version_and_never_the_revision(with_parts):
    with_parts(_part("probe", _wheel(version="1.0.0")))
    first = toolset_table.table()
    with_parts(_part("probe", _wheel(version="2.0.0")))
    second = toolset_table.table()

    assert second.version != first.version
    assert second.revision == first.revision == units.load().revision


@pytest.mark.parametrize("name", [unit["name"] for unit in units.load().units])
def test_a_wheel_named_as_one_of_the_tables_own_units_is_refused(with_parts, name):
    with pytest.raises(ValueError, match=f"the sandbox wheel '{name}', which the toolset table already has"):
        with_parts(_part("probe", _wheel(name)))


def test_a_wheel_two_parts_give_is_refused(with_parts):
    with pytest.raises(ValueError, match="the 'b' agent part gives the sandbox wheel 'toypkg', which the 'a' agent part already has"):
        with_parts(_part("a", _wheel()), _part("b", _wheel()))


def test_a_wheel_one_part_gives_twice_is_refused(with_parts):
    with pytest.raises(ValueError, match="the 'probe' agent part gives the sandbox wheel 'toypkg' twice"):
        with_parts(_part("probe", _wheel(version="1.0.0"), _wheel(version="2.0.0")))


@pytest.mark.parametrize(
    ("wheel", "message"),
    [
        (_wheel(sha256="nothex"), "the sandbox wheel 'toypkg': toypkg linux-x64: sha256 is 64 lowercase hex"),
        (_wheel(name="Toy_Pkg"), "the sandbox wheel 'Toy_Pkg': unit name 'Toy_Pkg' is not a plain lowercase name"),
        (_wheel(name="converging"), "the sandbox wheel 'converging': unit name 'converging' is the runtime's own file"),
        # The runtime takes file:// for its tests and local mirrors.
        (_wheel(url="file:///srv/toypkg-1.0.0-py3-none-any.whl"), "the sandbox wheel 'toypkg': file:///srv/.* is not an https"),
        (_wheel(url="http://example.com/toypkg-1.0.0-py3-none-any.whl"), "the sandbox wheel 'toypkg': http://.* is not an https"),
    ],
)
def test_a_wheel_the_runtime_would_refuse_stops_the_install(with_parts, wheel, message):
    with pytest.raises(ValueError, match=message):
        with_parts(_part("probe", wheel))


def test_a_refused_set_leaves_the_parts_before_it(with_parts):
    with_parts(_part("probe", _wheel()))
    before = toolset_table.table()

    with pytest.raises(ValueError):
        with_parts(_part("a", _wheel()), _part("b", _wheel()))

    assert toolset_table.table() == before


def test_a_machine_takes_another_deployments_wheels_at_the_same_revision(tmp_path):
    """A server running a part with a wheel and one running none ship tables
    of one revision, so a machine moves to either and is never stuck behind
    the other, and the wheel goes when its part does."""
    box = Box(tmp_path)
    engine, wheel = box.engine("1.0.0"), box.wheel("1.0.0")
    box.write(engine, wheel, revision=3)
    assert box.converge()[1]["units"] == {"agent-browser": "installed", "toypkg": "installed"}

    without = box.write(engine, revision=3)
    code, answer = box.converge()

    assert code == 0 and "refused" not in answer
    assert answer["version"] == units.version(without)
    assert not Path(wheel["expose"][0]).exists()

    box.write(engine, wheel, revision=3)
    assert box.converge()[1]["units"] == {"agent-browser": "current", "toypkg": "installed"}
