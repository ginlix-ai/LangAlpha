"""The web image builds with no web/.env in its context (.dockerignore), so a
build setting reaches the app only as a build argument. One the app reads and
deploy/Dockerfile.web does not declare can be set nowhere for an image build,
and the build still succeeds without it."""

import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[3]
_WEB = _ROOT / "web"

# Read by the dev server or a local build only, or needing more than a value.
_NOT_FOR_THE_IMAGE = {
    "VITE_PROXY_BACKEND",  # the dev server's proxy target
    "VITE_DEV_ALLOWED_HOSTS",  # the dev server's Host allowlist
    "VITE_HMR_CLIENT_PORT",  # the dev server's hot-reload port
    "VITE_AUTH_USER_ID",  # the local user of a build with no sign-in
    "VITE_BRAND_ASSETS",  # names a folder, which the build context would also need
}


def _read_by_the_app() -> set[str]:
    sources = [p for ext in ("ts", "tsx") for p in (_WEB / "src").rglob(f"*.{ext}")]
    sources += [_WEB / "vite.config.js", _WEB / "index.html"]
    return {
        name
        for path in sources
        if "__tests__" not in path.parts
        for name in re.findall(r"\benv\.(VITE_[A-Z0-9_]+)", path.read_text())
    }


def _declared_by_the_image() -> set[str]:
    dockerfile = (_ROOT / "deploy" / "Dockerfile.web").read_text()
    return set(re.findall(r"^ARG (VITE_[A-Z0-9_]+)", dockerfile, flags=re.M))


def test_every_build_setting_the_app_reads_can_be_passed_to_the_image():
    read = _read_by_the_app()
    assert len(read) > 10, "the scan found too few settings to be reading the app"
    missing = read - _declared_by_the_image() - _NOT_FOR_THE_IMAGE
    assert not missing, (
        f"deploy/Dockerfile.web declares no ARG for {sorted(missing)}: add one, "
        "or list the name here if an image build never sets it"
    )


def test_the_exceptions_are_still_read_and_still_undeclared():
    stale = _NOT_FOR_THE_IMAGE - _read_by_the_app()
    assert not stale, f"no longer read by the app: {sorted(stale)}"
    both = _NOT_FOR_THE_IMAGE & _declared_by_the_image()
    assert not both, f"declared by the image and listed as an exception: {sorted(both)}"
