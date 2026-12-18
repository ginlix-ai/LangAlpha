"""Linux capture regression. Run with the browser PyAV wheel, Xvfb and xmessage."""

import asyncio
import shutil
import subprocess
import sys

import pytest

from harness.core.sandbox.browser_runtime import encoder, protocol, screen


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux X11 capture")
async def test_small_capture_delivers_a_single_repaint_after_idle(
    tmp_path, monkeypatch
):
    """The viewer should see a new window even if nothing else ever draws."""
    pytest.importorskip("av")
    if not shutil.which("Xvfb") or not shutil.which("xmessage"):
        pytest.skip("requires Xvfb and xmessage")

    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    monkeypatch.setenv("XAUTHORITY", screen.auth_file())
    frames = asyncio.Queue()
    display = screen.ensure(400, 300)
    assert display
    capture = encoder.Encoder(
        display,
        encoder.Region(0, 0, 320, 240, (320, 240)),
        30,
        2500,
        lambda info: None,
        lambda key, unit: frames.put_nowait(unit),
        lambda: frames.put_nowait(None),
    )
    try:
        capture.start()
        assert await asyncio.wait_for(frames.get(), 3)
        command = [
            "xmessage",
            "-display",
            display,
            "-geometry",
            "200x100+10+10",
            "Repaint",
        ]
        with subprocess.Popen(command) as window:
            try:
                assert await asyncio.wait_for(frames.get(), 3)
            finally:
                window.terminate()
    finally:
        capture.stop()
        capture._thread.join(timeout=2)
        screen.end()
