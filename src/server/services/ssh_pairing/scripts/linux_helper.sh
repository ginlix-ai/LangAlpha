#!/bin/sh
# Run as the account that will own the helper. The last line starts the
# install so a truncated pipe cannot leave a half-written service.
set -eu
umask 077
fail() { echo "$*" >&2; exit 1; }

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
OOMPolicy=continue
[Install]
WantedBy=default.target
UNIT
  install -m 600 "$tmp/unit" "$units/$unit.service"
  systemctl --user daemon-reload
  systemctl --user enable --quiet "$unit"
  point "$digest"
  if [ "$old" != "$digest" ]; then action=restart; fi
  if [ "$action" = restart ] || ! running; then retire "$root/current/langalpha-helper"; fi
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
rm -f "\${XDG_CONFIG_HOME:-\$HOME/.config}/systemd/user/$unit.service.d/50-langalpha.conf"
rmdir "\${XDG_CONFIG_HOME:-\$HOME/.config}/systemd/user/$unit.service.d" 2>/dev/null || :
systemctl --user daemon-reload
rm -rf -- "\$HOME/.langalpha/helpers/$deployment"
REMOVE
  # Windows keeps it running, and removes it, from outside.
  if from_windows; then return; fi
  echo "To uninstall: sh \"$root/uninstall.sh\""
  loginctl show-user "$(id -un)" -p Linger 2>/dev/null | grep -qx Linger=yes ||
    echo "To run after logout, enable lingering with: loginctl enable-linger $(id -un)"
}

# What this run does with the saved pairing. `ours`: an earlier run of this
# command made it, so it stays. `keep`: left alone until the person agrees, any
# when adding a computer, one of the owner's other computers when reconnecting.
# `elsewhere`: the same, for one another account made when reconnecting.
# `replace`: anything else, as none or one the server removed.
saved_pairing() {
  keeps=KEEPS
  # One the helper was cut off from moving in, which it does at its next start.
  record="$dir/next/paired"
  [ -f "$record" ] || record="$dir/paired"
  if grep -Eqs '^removed=[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$' "$record"; then echo replace
  elif grep -qsx "tunnel_id=PAIR_TUNNEL" "$record"; then echo ours
  elif [ "${LANGALPHA_PAIR_AGAIN:-}" = yes ]; then echo replace
  elif grep -Eqsx "tunnel_id=($keeps)" "$record"; then echo keep
  elif another_account && ! refused; then echo elsewhere
  else echo replace; fi
}

# The record keeps the key of the account that made it, one for its whole life.
another_account() { grep -qs '^authorized_key=.' "$record" && ! grep -qF OWNER_KEY "$record"; }

# A helper that was away when the server removed its tunnel learns it only so.
# One read of both lines: the state may still be of the tunnel before this one.
refused() {
  [ "$(grep -cxsF -e state=refused -e "$(grep '^tunnel_id=' "$record")" "$dir/state")" = 2 ]
}

# Whether it is online is not known here: its helper may run and not connect.
already_connected() {
  echo "This command already connected this computer. If the app shows it offline, use Reconnect there."
}

how_to_replace() { echo "To replace that connection, run the command again ending in: LANGALPHA_PAIR_AGAIN=yes sh"; }

# The CLI and the Windows command read this status as a pairing left as it was,
# its helper running, and ask the person. Run by hand, the script only says so.
leave() { [ -z "${LANGALPHA_INSTALLER_CALLER:-}" ] || exit "$1"; }

from_windows() { [ "${LANGALPHA_INSTALLER_CALLER:-}" = windows ]; }

running() { systemctl --user is-active --quiet "$unit"; }

# Takes the pairing this run replaces out of use before the helper starts, which
# would connect on it first, and so start the computer that is to be reconnected.
# The helper's own command does it, and refuses while one runs.
retire() {
  [ "$(saved_pairing)" != replace ] || { systemctl --user stop "$unit" && "$1" disconnect --dir "$dir"; } || :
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
  if [ -e "$root/package-id" ]; then unit=langalpha-helper@$deployment; fi
  if running; then
    case "$(saved_pairing)" in
      ours) already_connected; return ;;
      # Run by hand, a release that is out is installed first.
      keep) leave 3 ;;
      elsewhere) leave 4 ;;
    esac
  fi
  tmp=$(mktemp -d "$root/.install.XXXXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  if [ -e "$root/package-id" ]; then
    # APT installed this helper and updates it, so only the pairing is left,
    # unless its package is gone or was installed anew, which this helper refuses.
    running || retire /usr/lib/langalpha/langalpha-helper
    if ! running && ! { systemctl --user enable --now "$unit" && sleep 1 && running; }; then
      systemctl --user disable --now "$unit" || :
      rm "$root/package-id"
      unit=langalpha-helper-$deployment
    fi
  fi
  if [ ! -e "$root/package-id" ]; then install_release; fi
  if ! from_windows && grep -qi microsoft /proc/sys/kernel/osrelease; then
    echo "WSL must stay running. Keep a WSL terminal open or schedule wsl.exe -e sleep infinity in Windows."
  fi
  case "$(saved_pairing)" in
    ours) already_connected; return ;;
    keep)
      leave 3
      echo "The helper is installed and already connected to a computer. If the app shows that one offline, use Reconnect there."
      how_to_replace; return ;;
    elsewhere)
      leave 4
      product=PRODUCT
      echo "This computer is connected to another $product account. Replacing the connection takes that account's computer offline."
      how_to_replace; return ;;
  esac
  printf 'url=%s\nid=%s\n' PAIR_URL REQUEST_ID > "$tmp/pairing"
  mv "$tmp/pairing" "$dir/pairing"
  echo "Waiting for pairing..."
  for n in $(seq 1 85); do
    if grep -qsx 'pairing_id=REQUEST_ID' "$dir/state"; then
      if grep -qx 'pairing=done' "$dir/state"; then
        echo "Connected. Return to the app."
        return
      fi
      if grep -qx 'pairing=failed' "$dir/state"; then
        fail "Pairing failed: $(sed -n 's/^pairing_detail=//p' "$dir/state")"
      fi
    fi
    sleep 1
  done
  fail "Pairing timed out. See $dir/helper.log"
}
install_helper
