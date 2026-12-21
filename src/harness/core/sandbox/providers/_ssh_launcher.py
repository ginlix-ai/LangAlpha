"""Playwright forwarding scripts and their upgrade on existing SSH machines."""

import shlex

# The scrape server rewords a launch that fails with this (_NO_BROWSER there).
NO_OWN_BROWSER = (
    "No Chrome, Chromium, Edge or Brave is installed on this machine, so "
    "Playwright has no browser to run. This is the user's own computer, and "
    "installing a browser downloads about 500 MB onto it, so ask the user "
    "before installing one."
)
# Playwright can ask for a different revision from the one carried at
# cutover. Look at launch time: the cache arrives after launcher setup.
_CACHED_CHROMIUM = r"""case "$(uname -sm)" in
  "Linux aarch64"|"Linux arm64") folders="chrome-linux-arm64 chrome-linux" ;;
  "Linux x86_64"|"Linux amd64") folders="chrome-linux64 chrome-linux" ;;
  *) folders= ;;
esac
if [ -n "$folders" ]; then
  for cache in "$PLAYWRIGHT_BROWSERS_PATH" "$HOME/.cache/ms-playwright"; do
    case "$cache" in /*) ;; *) continue ;; esac
    newest=0
    for d in "$cache"/chromium-*; do
      rev=${d##*/chromium-}
      case "$rev" in ""|*[!0-9]*) continue ;; esac
      [ "$rev" -gt "$newest" ] 2>/dev/null || continue
      [ -f "$d/INSTALLATION_COMPLETE" ] && [ ! -e "$d/.langalpha-launcher" ] || continue
      for folder in $folders; do
        b=$d/$folder/chrome
        [ -f "$b" ] && [ -x "$b" ] && [ ! "$b" -ef "$0" ] || continue
        newest=$rev
        browser=$b
        break
      done
    done
    [ "$newest" != 0 ] || continue
    # A complete download can lack host libraries. Check before handing
    # over Playwright's pipes, while we can still try the next cache.
    if command -v timeout >/dev/null 2>&1; then
      timeout -k 1 3 "$browser" --version </dev/null >/dev/null 2>&1 3>&- 4>&- || continue
    fi
    exec "$browser" "$@"
  done
fi"""

# Stands where Playwright expects its Chromium and runs the machine's own
# browser with Playwright's arguments. Playwright reaches the browser over the
# pipes it opened, which exec keeps, and the browser still gets a profile of
# Playwright's own.
_SYSTEM = """#!/bin/sh
# Written by langalpha in place of Playwright's Chromium.
for b in "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \\
  "/Applications/Chromium.app/Contents/MacOS/Chromium" \\
  "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge" \\
  "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser"; do
  for d in "" "$HOME"; do [ -x "$d$b" ] && exec "$d$b" "$@"; done
done
for n in google-chrome google-chrome-stable chromium chromium-browser microsoft-edge brave-browser; do
  b=$(command -v "$n") && exec "$b" "$@"
done
"""
_MISSING = f"""echo "{NO_OWN_BROWSER}" >&2
exit 127
"""

# The catalog pins the original system-browser contract. Cache discovery
# changes only the forwarding scripts supplied by the backend.
SYSTEM_LAUNCHER = _SYSTEM + _MISSING
LAUNCHER = _SYSTEM + _CACHED_CHROMIUM + "\n" + _MISSING

# Prints the executables Playwright finds missing, by launching each Chromium
# it can choose: the headless shell by default, the full build by channel.
# Asking Playwright keeps the paths right across its versions.
MISSING_BROWSERS = r"""import re
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    for options in ({}, {"channel": "chromium"}):
        try:
            p.chromium.launch(**options).close()
        except Exception as e:
            missing = re.search(r"Executable doesn't exist at ([^\r\n]+)", str(e))
            if missing is None:
                raise
            print(missing.group(1).strip())
"""


def launcher_steps(venv_bin: str, recorded: str, version: str) -> str:
    """Leaves the launcher where Playwright looks for its browser."""
    return f"""  # Left unstamped when it fails, so the next start tries it again, and
  # never failing the install: browsing alone goes without. set -e does not
  # reach into an if's condition, so each write's failure is checked. The
  # mark goes first, so a launcher left half written is cleared as one.
  if missing=$(PLAYWRIGHT_BROWSERS_PATH="$B" "{venv_bin}/python" -I -c {shlex.quote(MISSING_BROWSERS)}) &&
    printf '%s\\n' "$missing" | while IFS= read -r f; do
      case "$f" in "$B"/*) ;; *) continue ;; esac
      rel="${{f#"$B"/}}"
      {{ mkdir -p "$(dirname "$f")" && : > "$B/${{rel%%/*}}/.langalpha-launcher" &&
        printf '%s' {shlex.quote(LAUNCHER)} > "$f" && chmod 755 "$f"; }} || exit 1
    done; then
    record browsers {recorded}
    installed_launcher={version}
  else
    echo "Playwright's browser launcher was not set up." >&2
  fi
"""


def refresh_steps(browsers: str, version: str) -> str:
    """Refresh only our scripts, never delete a directory on a live runtime.

    A Playwright download can replace a build without taking the bootstrap
    lock. Work from inside the executable directory so a rename cannot
    redirect the final write into the replacement build.
    """
    return f"""current browsers {browsers} || return 0
  current launcher {version} && return 0
  [ "$(uname -s)" = Linux ] || return 0
  (
    # A glob silently skips inaccessible directories. Only acknowledge
    # the refresh if we could look for markers and list marked builds.
    cache="$R/ms-playwright"
    [ ! -L "$cache" ] || exit 1
    [ -e "$cache" ] || exit 0
    [ -d "$cache" ] && [ -r "$cache" ] && [ -x "$cache" ] || exit 1
    find "$cache" -mindepth 1 -maxdepth 1 -type d -name 'chromium*' -print0 |
    while IFS= read -r -d '' build; do
      [ -x "$build" ] || exit 1
      [ -f "$build/.langalpha-launcher" ] && [ ! -e "$build/INSTALLATION_COMPLETE" ] || continue
      [ -r "$build" ] || exit 1
      find "$build" -mindepth 1 -maxdepth 1 -type d -print0 |
      while IFS= read -r -d '' dir; do
        (
          cd "$dir" || exit 1
          for file in chrome chrome-headless-shell headless_shell; do
            [ -f "$file" ] && [ ! -L "$file" ] || continue
            # Read at most one byte beyond the original. A NUL or an
            # extra byte makes read succeed and rules out a match.
            [ -r "$file" ] || exit 1
            original=
            if LC_ALL=C IFS= read -r -d '' -n {len(SYSTEM_LAUNCHER.encode()) + 1} original < "$file"; then
              continue
            fi
            [ "$original" = {shlex.quote(SYSTEM_LAUNCHER)} ] || continue
            tmp=$(mktemp .launcher.XXXXXXXX) || exit 1
            trap 'rm -f "$tmp"' EXIT
            printf '%s' {shlex.quote(LAUNCHER)} > "$tmp" && chmod 755 "$tmp" && mv -f "$tmp" "$file" || exit 1
          done
        ) || exit 1
      done || exit 1
    done || exit 1
  ) || {{ echo "Could not update Playwright launchers. Will retry on the next start." >&2; return 0; }}
  record launcher {version} || echo "Could not record the launcher update. Will retry on the next start." >&2"""
