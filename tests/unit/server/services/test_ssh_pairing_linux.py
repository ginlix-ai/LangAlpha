"""The installer and its download must agree on the deployment's release."""

import hashlib
import json
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import computers_ssh as routes
from src.server.services.ssh_pairing import linux_helper as helper


@pytest.fixture
def package(tmp_path, monkeypatch):
    monkeypatch.setenv("SSH_RELEASE_DIR", str(tmp_path))
    monkeypatch.delenv("SSH_RELEASE_MIRROR", raising=False)
    monkeypatch.setattr(helper, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(
        helper, "deployment_tunnel_name", AsyncMock(return_value="tunnel-12345678")
    )
    monkeypatch.setattr(routes, "_ssh_settings", AsyncMock())
    digest = hashlib.sha256(b"release").hexdigest()
    (tmp_path / "linux-x86_64.json").write_text(json.dumps({"helper": digest}))
    (tmp_path / f"{digest}.tar.gz").write_bytes(b"release")
    return digest


def test_unconfigured_or_invalid_release_preserves_ssh(package, monkeypatch, tmp_path):
    assert helper.available()
    monkeypatch.setenv("SSH_RELEASE_MIRROR", "https://user:password@example.com")
    assert not helper.available()
    monkeypatch.delenv("SSH_RELEASE_MIRROR")
    (tmp_path / "linux-x86_64.json").write_text('{"helper": "../other"}')
    assert not helper.available()
    monkeypatch.delenv("SSH_RELEASE_DIR")
    assert not helper.available()


@pytest.mark.asyncio
async def test_download_requires_pairing_and_matching_digest(package, monkeypatch):
    load = AsyncMock(
        return_value=SimpleNamespace(
            base="https://example.com", token="abc", computer_id=None
        )
    )
    monkeypatch.setattr(routes.state, "load", load)
    script = (await routes.linux_helper_script("abc")).body
    subprocess.run(["sh", "-n"], input=script, check=True)
    assert package.encode() in script
    assert b"/pairings/abc/linux-helper/download" in script
    req = SimpleNamespace(headers={"X-Helper-Digest": package})
    response = await routes.linux_helper_download("abc", req)
    assert response.path.read_bytes() == b"release"
    assert response.headers["cache-control"] == "no-store"
    with pytest.raises(HTTPException) as mismatch:
        await routes.linux_helper_download(
            "abc", SimpleNamespace(headers={"X-Helper-Digest": "../../etc"})
        )
    assert mismatch.value.status_code == 404
    load.return_value = None
    with pytest.raises(HTTPException) as expired:
        await routes.linux_helper_download("abc", req)
    assert expired.value.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("record", "reconnect", "expected"),
    [
        ("tunnel_id=old", False, False),
        ("removed=", False, False),
        ("removed=2026-12-08T13:50:02Z", False, True),
        ("tunnel_id=old", True, True),
    ],
)
async def test_installed_helper_pairing(package, tmp_path, record, reconnect, expected):
    script = await helper.render(
        SimpleNamespace(
            base="https://example.com",
            token="abc",
            computer_id="c" if reconnect else None,
        )
    )
    # Run only the request step, with no systemd service or network.
    start = script.index('  if [ -f "$dir/paired" ]')
    stop = script.index('  echo "Waiting for pairing..."', start)
    (tmp_path / "paired").write_text(record + "\n")
    (tmp_path / "tmp").mkdir()
    subprocess.run(
        ["sh", "-ec", "dir=.; tmp=tmp; pair() {\n" + script[start:stop] + "}\npair"],
        cwd=tmp_path,
        check=True,
    )
    assert (tmp_path / "pairing").exists() == expected
