#!/bin/sh
# update.sh <deployment> <from> <digest> <until>: moves a standalone helper from one
# release to one in ~/.langalpha/downloads, and back if that does not connect.
# The server found the machine idle, which holds <until> then, in epoch seconds.
# Runs in a user unit of its own, since it outlives the helper that started
# it. The unit stays enabled, and `before-update` names the release to go back
# to, until the new one has connected: a machine that restarts in between
# checks it then, when nothing but this can reach it. `update-failed` names
# the release from the first try on, and goes once it works.
set -eu
umask 077
deployment=$1
old=$2
digest=$3
until=$4
unit=langalpha-helper-$deployment
root="$HOME/.langalpha/helpers/$deployment"
before="$root/before-update"
fail() { echo "$*" >&2; exit 1; }
of_unit() { systemctl --user show -p "$1" --value "$unit"; }
lock() { exec 9>"$root/install.lock"; flock 9; }
unlock() { exec 9>&-; }
# Not once another installer, APT or the uninstaller moved the machine on.
ours() { [ ! -e "$root/package-id" ] && [ "$(readlink "$root/current")" = "$digest" ]; }
tmp=
leave() {
  [ -z "$tmp" ] || rm -rf "$tmp"
  [ ! -L "$before" ] || return 0
  file=$(systemctl --user show -p FragmentPath --value "$unit-update")
  systemctl --user disable --quiet "$unit-update" || :
  [ -z "$file" ] || rm -f "$file"
  systemctl --user daemon-reload || :
}
trap leave EXIT
still_idle() { [ "$(date +%s)" -lt "$until" ]; }
abandon() { rm -f "$before" "$root/update-failed"; echo "$1"; exit 0; }
# A command the helper runs is its child, and a restart would cut it off. Its
# file server stays for as long as a login does.
commands_run() {
  for status in $(grep -lsx "PPid:[[:space:]]*$1" /proc/[0-9]*/status); do
    grep -qs '^Name:[[:space:]]*langalpha-sftp' "$status" || [ ! -e "$status" ] || return 0
  done
  return 1
}

lock
if [ -L "$before" ] && ours; then
  unlock
  echo "Checking $digest after a restart."
else
  rm -f "$before"
  [ ! -e "$root/package-id" ] || fail "APT manages this helper."
  # Another since this was asked for, perhaps before the machine restarted.
  [ "$(readlink "$root/current")" = "$old" ] || abandon "The helper is no longer $old."
  # As after a restart. What the last try came to stands.
  still_idle || fail "The machine may be in use again."
  service=$(of_unit FragmentPath)
  grep -qxF "# managed by $unit" "$service" || fail "$unit is not the installer's service."

  echo "$digest" > "$root/update-failed"
  # What an installation cut short left goes too, as the lock says none runs.
  rm -rf "$root"/.install.*
  tmp=$(mktemp -d "$root/.install.XXXXXXXX")
  archive="$HOME/.langalpha/downloads/$digest.tar.gz"
  cp "$archive" "$tmp/helper.tar.gz"
  echo "$digest  $tmp/helper.tar.gz" | sha256sum -c --quiet -
  mkdir "$tmp/bin"
  tar -xzf "$tmp/helper.tar.gz" -C "$tmp/bin"
  timeout 20 "$tmp/bin/langalpha-helper" --version
  timeout 20 "$tmp/bin/langalpha-sftp-server" -Q requests >/dev/null
  rm -rf "${root:?}/$digest"
  mv "$tmp/bin" "$root/$digest"

  # Earlier units left a helper that ends cleanly down, which would read below
  # as stopped by its owner.
  sed -i 's/^Restart=on-failure$/Restart=always/' "$service"
  systemctl --user daemon-reload
  # Only the login that started this may still be ending. Waiting for more
  # would restart the helper between two commands of a turn begun since. The
  # server asks again later.
  pid=$(of_unit MainPID)
  [ "$pid" -gt 1 ] || abandon "$unit is not running."
  if commands_run "$pid"; then sleep 2; fi
  ! commands_run "$pid" || abandon "A command is running."
  still_idle || abandon "The machine may be in use again."
  ln -s "$digest" "$tmp/current"
  ln -s "$old" "$before"
  mv -Tf "$tmp/current" "$root/current"
  # One that does not start is checked below like one that does not connect.
  systemctl --user restart "$unit" || :
  unlock
  rm -f "$archive" || :
fi

# Told it was removed is an answer too. A login refused is not: the release
# before may be let in. After a restart the pid alone may match what the
# release before left there.
version=$(timeout 20 "$root/$digest/langalpha-helper" --version || :)
version=${version##* }
answered() {
  now=$(of_unit MainPID)
  [ "$now" -gt 1 ] && awk -v pid="$now" -v version="$version" '
    $0 == "pid=" pid { owner = 1 }
    $0 == "version=" version { new = 1 }
    $0 == "state=connected" || $0 == "waiting=removed" { up = 1 }
    END { exit !(owner && up && new) }
  ' "$root/state/state"
}
tries=0
while ! ours || ! answered; do
  if ! ours; then
    [ -d "$root" ] || abandon "The helper was removed."
    # Under the lock, since APT gives the helper back when it cannot adopt it.
    lock
    ours || abandon "Another installation took over."
    unlock
  # Stopped by its owner. Checked once it is started.
  elif [ "$(of_unit ActiveState)" = inactive ]; then
    sleep 30
  elif [ "$tries" -lt 120 ]; then
    tries=$((tries + 1))
    sleep 5
  else
    lock
    ours || abandon "Another installation took over."
    # A rename, which a full disk allows.
    mv -Tf "$before" "$root/current"
    systemctl --user reset-failed "$unit" || :
    systemctl --user restart "$unit" || :
    touch "$root/update-failed" || :
    fail "The new helper did not connect. Restored $old."
  fi
done
lock
ours || abandon "Another installation took over."
rm -f "$before" "$root/update-failed"
# The one before stays, for a person to go back to.
for dir in "$root"/*/; do
  name=$(basename "$dir")
  case "$name" in "$old"|"$digest"|*[!0-9a-f]*) continue ;; esac
  [ "${#name}" != 64 ] || rm -rf "${root:?}/$name"
done
echo "Updated to $digest."
