#!/bin/sh
# Run as the account that will own the helper. The last line starts the
# install so a truncated pipe cannot leave a half-written service.
set -eu
umask 077
fail() { echo "$*" >&2; exit 1; }
# What to do next, for the person who ran this. The CLI, which runs it for
# them, sets LANGALPHA_INSTALLER_CALLER and says that itself.
advise() { [ -n "${LANGALPHA_INSTALLER_CALLER:-}" ] || echo "$*"; }

# Install the release and keep it running as a user service.
install_release() {
  case "$(uname -m)" in
    x86_64) digest=AMD_DIGEST ;;
    aarch64|arm64) digest=ARM_DIGEST ;;
    *) fail "Unsupported processor." ;;
  esac
  [ -n "$digest" ] || fail "No helper release for this processor."
  if [ -e "$units/$unit.service" ] && ! grep -qxF "# managed by $unit" "$units/$unit.service"; then
    fail "A different service already uses $unit."
  fi
  archive="$tmp/helper.tar.gz"
  valid() { [ -f "$archive" ] && [ "$(sha256sum < "$archive" | cut -d' ' -f1)" = "$digest" ]; }
  local_file="$HOME/.langalpha/downloads/$digest.tar.gz"
  mirror=MIRROR
  if [ -s "$HOME/.langalpha/mirror" ]; then IFS= read -r mirror < "$HOME/.langalpha/mirror" || :; fi
  if [ -f "$local_file" ]; then
    cp "$local_file" "$archive"
  else
    case "$mirror" in
      https://*) curl -q --proto '=https' --max-time 60 --connect-timeout 5 -fsSL -o "$archive" "${mirror%/}/$digest.tar.gz" || : ;;
    esac
    if ! valid; then
      printf '%s\nheader = "X-Helper-Digest: %s"\n' DOWNLOAD_CONFIG "$digest" | curl -q -fsS --max-time 120 -K - -o "$archive" ||
        fail "Download failed. Place $digest.tar.gz in ~/.langalpha/downloads/ and retry."
    fi
  fi
  valid || fail "Helper checksum mismatch. Check $local_file and retry."
  mkdir "$tmp/bin"
  tar -xzf "$archive" -C "$tmp/bin"
  "$tmp/bin/langalpha-helper" --version
  "$tmp/bin/langalpha-sftp-server" -Q requests >/dev/null ||
    fail "This Linux version cannot run the bundled SFTP server."
  action=start
  if [ -d "$root/$digest" ]; then
    for name in langalpha-helper langalpha-sftp-server; do
      if ! cmp -s "$tmp/bin/$name" "$root/$digest/$name" || [ ! -x "$root/$digest/$name" ]; then
        mv -Tf "$tmp/bin/$name" "$root/$digest/$name"
        action=restart
      fi
    done
  else
    mv "$tmp/bin" "$root/$digest"
    action=restart
  fi
  old=$(readlink "$root/current" || :)
  point() { ln -s "$1" "$tmp/current"; mv -Tf "$tmp/current" "$root/current"; }
  cat >"$tmp/unit" <<UNIT
# managed by $unit
[Unit]
Description=Linux SSH helper ($deployment)
[Service]
Environment=LANGALPHA_BUNDLED_SFTP=1
ExecStart="%h/.langalpha/helpers/$deployment/current/langalpha-helper" run --dir "%h/.langalpha/helpers/$deployment/state"
Restart=always
RestartSec=5
KillMode=process
[Install]
WantedBy=default.target
UNIT
  install -m 600 "$tmp/unit" "$units/$unit.service"
  systemctl --user daemon-reload
  systemctl --user enable "$unit"
  point "$digest"
  if [ "$old" != "$digest" ]; then action=restart; fi
  if ! systemctl --user "$action" "$unit" || ! sleep 1 || ! systemctl --user is-active --quiet "$unit"; then
    if [ -n "$old" ]; then
      point "$old"
      systemctl --user restart "$unit"
    else
      systemctl --user disable --now "$unit" || :
      rm -f "$units/$unit.service" "$root/current"
      systemctl --user daemon-reload
    fi
    fail "Helper startup failed. Check the user service log."
  fi
  cat >"$root/uninstall.sh" <<REMOVE
#!/bin/sh
set -eu
systemctl --user disable --now $unit-update 2>/dev/null || :
systemctl --user disable --now $unit
rm -f "\${XDG_CONFIG_HOME:-\$HOME/.config}/systemd/user/$unit.service" "\${XDG_CONFIG_HOME:-\$HOME/.config}/systemd/user/$unit-update.service"
systemctl --user daemon-reload
rm -rf -- "\$HOME/.langalpha/helpers/$deployment"
REMOVE
  echo "To uninstall: sh \"$root/uninstall.sh\""
  loginctl show-user "$(id -un)" -p Linger 2>/dev/null | grep -qx Linger=yes ||
    echo "To run after logout, enable lingering with: loginctl enable-linger $(id -un)"
}

# Whether this helper has a pairing that this run should leave as it is.
keeps_pairing() {
  [ -f "$dir/paired" ] && [ RECONNECT != yes ] && [ "${LANGALPHA_PAIR_AGAIN:-}" != yes ] &&
    ! grep -Eq '^removed=[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$' "$dir/paired"
}

install_helper() {
  [ "$(uname -s)" = Linux ] || fail "Run this command in Linux or WSL."
  [ "$(id -u)" != 0 ] || fail "Run as your regular Linux user, without sudo."
  systemctl --user show-environment >/dev/null 2>&1 ||
    fail "Start a systemd user session first. On WSL enable systemd and restart the distribution."
  deployment=DEPLOYMENT
  unit=langalpha-helper-$deployment
  root="$HOME/.langalpha/helpers/$deployment"
  dir="$root/state"
  units="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
  mkdir -p "$units" "$dir"
  chmod 700 "$root" "$dir"
  exec 9>"$root/install.lock"
  flock -n 9 || fail "Another installation is running."
  # The CLI reads this status as a connection left as it was, service and all.
  # Someone running it by hand gets the helper updated or repaired first.
  if [ -n "${LANGALPHA_INSTALLER_CALLER:-}" ] && keeps_pairing; then exit 3; fi
  tmp=$(mktemp -d "$root/.install.XXXXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  if [ -e "$root/package-id" ]; then
    # APT installed this helper and updates it, so only the pairing is left.
    unit=langalpha-helper@$deployment
    systemctl --user is-active --quiet "$unit" ||
      fail "The helper from APT is not running. Start it with: systemctl --user start $unit"
  else
    install_release
  fi
  if grep -qi microsoft /proc/sys/kernel/osrelease; then
    echo "WSL must stay running. Keep a WSL terminal open or schedule wsl.exe -e sleep infinity in Windows."
  fi
  if keeps_pairing; then
    echo "The helper is installed and already connected. If its computer is offline, use Reconnect in the app."
    echo "If the app does not list it, run the command again ending in: LANGALPHA_PAIR_AGAIN=yes sh"
    return
  fi
  printf 'url=%s\nid=%s\n' PAIR_URL REQUEST_ID > "$tmp/pairing"
  mv "$tmp/pairing" "$dir/pairing"
  advise "Waiting for pairing..."
  for n in $(seq 1 85); do
    if grep -qsx 'pairing_id=REQUEST_ID' "$dir/state"; then
      if grep -qx 'pairing=done' "$dir/state"; then advise "Connected. Return to the app."; return; fi
      if grep -qx 'pairing=failed' "$dir/state"; then fail "Pairing failed. See $dir/helper.log"; fi
    fi
    sleep 1
  done
  fail "Pairing timed out. See $dir/helper.log"
}
install_helper
