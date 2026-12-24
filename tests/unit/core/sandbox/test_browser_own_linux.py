"""A Linux machine the person brings over SSH watched as video, as a cloud
computer is: the video's wheel from the toolset's table, and Xvfb, which only
the person can install, named to them by what would install it."""

from __future__ import annotations

import hashlib
import io
import json
import subprocess
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from harness.core.sandbox.browser_runtime import install, protocol, window
from harness.core.sandbox.toolset_runtime import converge, units

_SHIPPED = units.load()
_PYAV = next(u for u in _SHIPPED.units if u["name"] == protocol.VIDEO_UNIT)


# -- Xvfb ---------------------------------------------------------------------


def _machine(monkeypatch, platform: str, *on_path: str) -> None:
    monkeypatch.setattr(window, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(window.shutil, "which", lambda name: f"/usr/bin/{name}" if name in on_path else None)


@pytest.mark.parametrize(
    ("on_path", "installer"),
    [
        (("apt-get",), "apt"),
        # Fedora keeps yum beside dnf.
        (("dnf", "yum"), "dnf"),
        (("yum",), "yum"),
        (("zypper",), "zypper"),
        (("pacman",), "pacman"),
        (("apk",), "apk"),
        ((), "other"),
    ],
)
def test_a_linux_machine_of_the_person_s_own_without_xvfb_names_what_installs_it(monkeypatch, on_path, installer):
    _machine(monkeypatch, "linux", *on_path)
    assert window.missing_xvfb(True) == installer
    assert installer in protocol.XVFB_INSTALLERS


@pytest.mark.parametrize(
    ("platform", "on_path", "own"),
    [
        # It has Xvfb: the browser runs on a screen of its own.
        ("linux", ("Xvfb", "apt-get"), True),
        # A cloud computer's image carries it, and its person cannot install anything.
        ("linux", ("apt-get",), False),
        # A Mac draws on no X screen.
        ("darwin", (), True),
    ],
)
def test_nothing_is_missing_where_xvfb_is_there_or_could_not_help(monkeypatch, platform, on_path, own):
    _machine(monkeypatch, platform, *on_path)
    assert window.missing_xvfb(own) is None


def test_a_status_reads_only_a_package_manager_it_knows():
    assert protocol.Status.read({"installed": True, "no_xvfb": "apt"}).no_xvfb == "apt"
    assert protocol.Status.read({"installed": True, "no_xvfb": "brew"}).no_xvfb is None
    assert protocol.Status.read({"installed": True}).no_xvfb is None


# -- the video's wheel ----------------------------------------------------------


def test_the_shipped_video_wheel_is_one_a_machine_s_python_can_take():
    """The bootstrap's venv is CPython 3.12 on a manylinux machine: the unit
    must stay an abi3 wheel no newer than that, or no machine takes it."""
    for release in _PYAV["platforms"].values():
        name = release["url"].rsplit("/", 1)[1]
        assert "-cp312-abi3-manylinux_2_28_" in name


def _python(monkeypatch, tmp_path: Path, *, platform: str = "linux", venv: bool = True) -> Path:
    """This process's Python as a machine's venv under *tmp_path*, on a C
    library and Python the wheel loads on; its site-packages."""
    prefix = tmp_path / "venv"
    site = prefix / "lib" / "python3.12" / "site-packages"
    site.mkdir(parents=True)
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path / "runtime")
    monkeypatch.setattr(
        install,
        "sys",
        SimpleNamespace(
            platform=platform,
            prefix=str(prefix),
            base_prefix=str(tmp_path / "python") if venv else str(prefix),
        ),
    )
    monkeypatch.setattr(install, "sysconfig", SimpleNamespace(get_paths=lambda: {"purelib": str(site)}))
    # The converge picks the release by the machine it runs on.
    monkeypatch.setattr(converge, "platform_name", lambda: "linux-x64")
    monkeypatch.setattr(converge, "wheel_runs", lambda release: True)
    return site


def test_the_video_wheel_is_the_toolset_s_own_release_exposed_in_the_machine_s_venv(monkeypatch, tmp_path):
    site = _python(monkeypatch, tmp_path)
    root, table = install.video_wheel()
    (unit,) = table.units
    assert root == str(tmp_path / "venv" / "langalpha-toolset")
    assert unit["expose"] == [str(site / "langalpha-pyav.pth")]
    # The same release and digest a cloud computer converges.
    assert unit["platforms"] == _PYAV["platforms"] and unit["version"] == _PYAV["version"]
    assert table.revision == _SHIPPED.revision


@pytest.mark.parametrize(("platform", "venv"), [("darwin", True), ("linux", False)])
def test_no_video_wheel_on_a_mac_or_into_a_python_that_is_not_the_install_s_own(monkeypatch, tmp_path, platform, venv):
    _python(monkeypatch, tmp_path, platform=platform, venv=venv)
    assert install.video_wheel() is None
    # Nothing to fetch, so an install starts nothing for it.
    assert install._video_due() is False
    assert install.get_video() == {"units": {}}


def test_a_wheel_this_python_cannot_load_is_not_fetched(monkeypatch, tmp_path):
    _python(monkeypatch, tmp_path)
    monkeypatch.setattr(converge, "wheel_runs", lambda release: False)
    assert install.video_wheel() is None


def _toy_wheel(tmp_path: Path) -> dict:
    """A wheel of ``toypkg`` standing in for PyAV's, served from a file:// URL."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("toypkg/__init__.py", "VERSION = '19.0.2'\n")
        archive.writestr("toypkg-19.0.2.dist-info/METADATA", "Name: toypkg\nVersion: 19.0.2\n")
    body = buffer.getvalue()
    path = tmp_path / "releases" / "toypkg-19.0.2-cp312-abi3-manylinux_2_28_x86_64.whl"
    path.parent.mkdir()
    path.write_bytes(body)
    return dict(
        _PYAV,
        platforms={"linux-x64": {"url": path.as_uri(), "sha256": hashlib.sha256(body).hexdigest()}},
    )


def test_a_machine_gets_the_video_wheel_on_its_python_s_path_once(monkeypatch, tmp_path):
    site = _python(monkeypatch, tmp_path)
    toy = units.validate({"schema": 1, "revision": _SHIPPED.revision, "units": [_toy_wheel(tmp_path)]})
    monkeypatch.setattr(units, "load", lambda path=None: toy)
    assert install._video_due() is True

    assert install.get_video()["units"] == {protocol.VIDEO_UNIT: "installed"}
    assert install._video_due() is False
    assert install.get_video()["units"] == {protocol.VIDEO_UNIT: "current"}
    # A Python started now, with that site-packages, imports it.
    found = subprocess.run(
        [sys.executable, "-I", "-c", f"import site; site.addsitedir({str(site)!r}); import toypkg; print(toypkg.VERSION)"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert found.stdout.strip() == "19.0.2"
    assert json.loads((tmp_path / "venv" / "langalpha-toolset" / "state.json").read_text())["units"]


def test_a_converge_started_holds_the_next_off_for_an_hour(monkeypatch, tmp_path):
    """A cause that lasts, such as a firewall that blocks the release host,
    would otherwise download tens of MB again at every acquire; so would a
    converge that died without a word, and setups while one is under way would
    each start another."""
    _python(monkeypatch, tmp_path)
    unreachable = dict(_PYAV, platforms={"linux-x64": {"url": (tmp_path / "gone.whl").as_uri(), "sha256": "0" * 64}})
    toy = units.validate({"schema": 1, "revision": _SHIPPED.revision, "units": [unreachable]})
    monkeypatch.setattr(units, "load", lambda path=None: toy)
    now = [1_000_000.0]
    monkeypatch.setattr(install, "time", SimpleNamespace(time=lambda: now[0]))

    started: list[tuple[str, ...]] = []
    monkeypatch.setattr(install.daemon, "detach", lambda *args, log: started.append(args))
    install.start_video()
    install.start_video()
    assert started == [("install", "video")]
    # A log it cannot write is no failure of the setup or the bridge.
    monkeypatch.setattr(install.daemon, "detach", lambda *args, log: (_ for _ in ()).throw(PermissionError(13, "read-only")))
    now[0] += install._VIDEO_RETRY_S
    install.start_video()
    assert install.get_video()["units"] == {protocol.VIDEO_UNIT: "failed:download"}
    assert install._video_due() is False
    now[0] += install._VIDEO_RETRY_S
    assert install._video_due() is True


def test_a_converge_into_another_runtime_holds_nothing_off(monkeypatch, tmp_path):
    """A computer that moved to another runtime has no wheel in its
    venv, so a converge started into the old one within the hour holds it
    off no longer."""
    _python(monkeypatch, tmp_path)
    toy = units.validate({"schema": 1, "revision": _SHIPPED.revision, "units": [_toy_wheel(tmp_path)]})
    monkeypatch.setattr(units, "load", lambda path=None: toy)
    monkeypatch.setattr(install.daemon, "detach", lambda *args, log: None)
    install.start_video()
    assert install._video_due() is False

    moved = tmp_path / "runtime-b" / "venv"
    (moved / "lib" / "python3.12" / "site-packages").mkdir(parents=True)
    monkeypatch.setattr(install.sys, "prefix", str(moved))
    assert install._video_due() is True
