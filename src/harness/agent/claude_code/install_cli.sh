# Makes the pinned Claude Code CLI ready on this machine; runs after LOCK_SH
# and IS_MUSL_SH, which define lock() and is_musl().
#
# Arguments: the CLI folder, pinned version, release URL, whether to install,
# lock and run timeouts, then each platform's name, SHA-256 and size.
# Only this computer fetches the binary. Install it atomically after checking
# its pin. A marked copy of the right size needs neither a lock nor a hash.
#
# It runs on macOS and BusyBox as well as GNU: options go before the first
# operand (BSD tools read a `--` after one as a file), and no long options.
set -u
umask 077
c=$1; v=$2; r=$3; install=$4; lock_wait_s=$5; run_s=$6
shift 6
k=$(uname -s); a=$(uname -m)
if [ "$k" = Darwin ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null)" = 1 ]; then a=arm64; fi
case "$a" in x86_64|amd64) a=x64 ;; aarch64|arm64) a=arm64 ;; esac
case "$k" in
  Darwin) p=darwin-$a ;;
  Linux)
    p=linux-$a
    if is_musl; then exit 64; fi ;;
  *) p= ;;
esac
s=; n=
while [ $# -ge 3 ]; do
  if [ "$1" = "$p" ]; then s=$2; n=$3; fi
  shift 3
done
if [ -z "$s" ]; then echo "Claude Code has no build for $k on $(uname -m)." >&2; exit 69; fi
echo "platform $p"
d="$c/$v/$p"; b="$d/claude"; m="$b.verified"
size() { stat -c %s -- "$1" 2>/dev/null || stat -f %z -- "$1" 2>/dev/null; }
ready() { [ -f "$b" ] && [ ! -L "$b" ] && [ -x "$b" ] && [ "$(cat -- "$m" 2>/dev/null)" = "$s $n" ] && [ "$(size "$b")" = "$n" ]; }
if ready; then touch -- "$m"; echo "ready $b"; exit 0; fi
if [ "$install" != 1 ]; then echo "missing $d"; exit 0; fi

command -v flock >/dev/null 2>&1 || command -v perl >/dev/null 2>&1 || { echo "This computer has neither flock nor perl, which installing Claude Code needs." >&2; exit 69; }
command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 || command -v perl >/dev/null 2>&1 || { echo "This computer has no sha256sum, shasum or perl to check Claude Code's download with." >&2; exit 69; }
mkdir -p -- "$d" && exec 9>>"$c/.lock" || { echo "Cannot write Claude Code's files under $c." >&2; exit 73; }
lock "$lock_wait_s" || { echo "Another install of Claude Code on this computer is still running." >&2; exit 75; }
sha() {
  if command -v sha256sum >/dev/null 2>&1; then h=$(sha256sum < "$1")
  elif command -v shasum >/dev/null 2>&1; then h=$(shasum -a 256 < "$1")
  else h=$(perl -MDigest::SHA -e 'print Digest::SHA->new(256)->addfile(shift, "b")->hexdigest' "$1"); fi
  [ "${h%% *}" = "$s" ]
}
good() { [ -f "$1" ] && [ ! -L "$1" ] && [ "$(size "$1")" = "$n" ] && sha "$1"; }
mark() { printf '%s\n' "$s $n" > "$m.new" && mv -f -- "$m.new" "$m"; }
place() { chmod 755 "$1" && mv -f -- "$1" "$b" && mark; }
unplaced() { [ -z "${1:-}" ] || rm -f -- "$1"; echo "Claude Code could not be set up at $d." >&2; exit 74; }
# Every version but this one and the newest other one used goes.
prune() {
  o=$(ls -td -- "$c"/*/*/claude.verified 2>/dev/null | while IFS= read -r x; do
    x=${x%/*/claude.verified}; [ "$x" = "$c/$v" ] || { printf '%s\n' "$x"; break; }
  done)
  for x in "$c"/*/; do x=${x%/}; [ "$x" = "$c/$v" ] || [ "$x" = "$o" ] || rm -rf -- "$x"; done
}
finish() { prune; echo "ready $b"; exit 0; }

if ready; then touch -- "$m"; finish; fi
rm -f -- "$m" "$d"/.download.*
if good "$b"; then chmod 755 "$b" && mark && finish; unplaced; fi
rm -rf -- "$b"
# Leave time to verify and place the download before the command times out.
left=$((run_s - SECONDS - 150)); [ "$left" -gt 60 ] || left=60
if command -v curl >/dev/null 2>&1; then
  set -- curl -q -fsS --retry 2 --retry-max-time 120 --connect-timeout 20 --speed-limit 1024 --speed-time 60 --max-time "$left" -o
elif command -v wget >/dev/null 2>&1; then
  # The SSH bootstrap accepts wget alone. Bound stalls even on a machine
  # without timeout, where the enclosing command sets the overall deadline.
  set -- wget -q -T 60 -O
  if command -v timeout >/dev/null 2>&1; then set -- timeout "$left" "$@"; fi
else
  echo "This computer has no curl or wget. Install either to download Claude Code." >&2
  exit 66
fi
t=$(mktemp "$d/.download.XXXXXX") || exit 73
# A channel cut must not leave the downloader holding the install lock.
if error=$("$@" "$t" "$r/$v/$p/claude" 9>&- 2>&1); then
  if good "$t"; then place "$t" && finish; unplaced "$t"; fi
  echo "The download of Claude Code does not match its pinned SHA-256." >&2
else
  host=${r#*://}
  echo "${error:+$error }Check that this computer can reach ${host%%/*} to download Claude Code." >&2
fi
rm -f -- "$t"
exit 66
