import tarfile
from pathlib import Path

import pytest

from scripts import linux_kit as kit


def executable(path, arch):
    path.write_bytes(
        b"\x7fELF\x02\x01"
        + bytes(12)
        + (62 if arch == "amd64" else 183).to_bytes(2, "little")
    )
    path.chmod(0o755)


@pytest.mark.parametrize(
    "arch, layout", [("amd64", "linux64"), ("arm64", "linux-arm64"), ("arm64", "linux")]
)
def test_only_complete_native_chromium_is_packaged(tmp_path, arch, layout):
    tree = tmp_path / "chromium-1243"
    folder = tree / f"chrome-{layout}"
    folder.mkdir(parents=True)
    executable(folder / "chrome", arch)
    with pytest.raises(ValueError):
        kit.chromium_tree(tree, arch)
    (tree / "INSTALLATION_COMPLETE").touch()
    kit.chromium_tree(tree, arch)
    with pytest.raises(ValueError):
        kit.chromium_tree(tree, "arm64" if arch == "amd64" else "amd64")
    other = tree / ("chrome-linux64" if arch == "arm64" else "chrome-linux-arm64")
    other.mkdir()
    executable(other / "chrome", arch)
    with pytest.raises(ValueError):
        kit.chromium_tree(tree, arch)
    (other / "chrome").unlink()
    marker = tree / ".langalpha-launcher"
    marker.touch()
    with pytest.raises(ValueError):
        kit.chromium_tree(tree, arch)
    marker.unlink()
    (tree / "external").symlink_to(tmp_path)
    with pytest.raises(ValueError):
        kit.chromium_tree(tree, arch)


def test_kit_keeps_only_release_pins_and_requested_browser(tmp_path, monkeypatch):
    deb = tmp_path / "input.deb"
    deb.write_bytes(b"package")
    browser = tmp_path / "chromium-1200"
    browser.mkdir()
    (browser / "INSTALLATION_COMPLETE").touch()
    (browser / "chrome-linux-arm64").mkdir()
    executable(browser / "chrome-linux-arm64/chrome", "arm64")
    (tmp_path / "private").touch()

    def resolve(command, stdin, stdout, check):
        assert "linux/arm64" in command and check and stdin.read() == b"package"
        stdout.write(b"dependencies")

    def pins(arch):
        assert arch == "aarch64"
        return {"browser": {"agent-browser": {}, "pyav": {}}}

    monkeypatch.setattr(kit, "recipe", pins)
    monkeypatch.setattr(
        kit, "package_browser", lambda out, spec: (out / "engine.bin").touch()
    )
    monkeypatch.setattr(kit.subprocess, "run", resolve)
    kit.build("arm64", deb, browser, tmp_path)
    (archive,) = tmp_path.glob("*.tar")
    assert archive.stem.endswith(kit.sha(archive))
    with tarfile.open(archive) as tar:
        assert tar.extractfile("helper.deb").read() == b"package"
        assert tar.extractfile("packages.tar").read() == b"dependencies"
        assert "downloads/engine.bin" in tar.getnames()
        assert {Path(n).parts[0] for n in tar.getnames()} == {
            "helper.deb",
            "packages.tar",
            browser.name,
            "downloads",
        }
