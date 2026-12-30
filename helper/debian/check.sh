#!/bin/bash
# Verify the package and exercise APT without changing this machine.
set -euo pipefail
package=${1:?supply the native deb}
work=$(mktemp -d)
export GNUPGHOME=$work/keys
trap 'gpgconf --kill gpg-agent || :; rm -rf "$work"' EXIT
mkdir -m700 "$GNUPGHOME"
dpkg-deb -x "$package" "$work/files"
"$work/files/usr/lib/langalpha/langalpha-helper" --version
"$work/files/usr/lib/langalpha/langalpha-helper" inventory | python3 -c 'import json,sys; assert len(json.load(sys.stdin)["programs"]) == 8'
"$work/files/usr/lib/langalpha/langalpha-sftp-server" -Q requests >/dev/null
# Automatic updates are let install our feed, and an owner's edit is kept.
updates=/etc/apt/apt.conf.d/52langalpha-helper
APT_CONFIG=$work/files$updates apt-config dump Unattended-Upgrade::Origins-Pattern | grep -F '"origin=LangAlpha,site=packages.langalpha.ai"'
dpkg-deb --ctrl-tarfile "$package" | tar -xO ./conffiles | grep -Fx "$updates"
gpg --batch --passphrase '' --quick-generate-key 'Helper CI <test@example.invalid>' ed25519 sign 1d
key=$(gpg --with-colons --list-keys | awk -F: '$1=="fpr" {print $10;exit}')
repo=$work/repo
"$(dirname "$0")/repository.sh" "$key" "$repo" "$package"
printf 'deb [signed-by=%s/langalpha-helper.gpg] file:%s ./\n' "$repo" "$repo" > "$work/test.list"
mkdir -p "$work/lists/partial"
: > "$work/status"
options=(-o "Dir::Etc::sourcelist=$work/test.list" -o Dir::Etc::sourceparts=-
         -o "Dir::State::status=$work/status" -o "Dir::State::lists=$work/lists" -o "Dir::Cache=$work"
         -o "APT::Sandbox::User=$(id -un)" -o APT::Update::Error-Mode=any)
apt-get "${options[@]}" update
candidate=$(apt-cache "${options[@]}" policy langalpha-helper | awk '/Candidate:/ { print $2 }')
[[ $candidate = "$(dpkg-deb -f "$package" Version)" ]]
sed -i 's/^Origin: LangAlpha$/Origin: Tampered/' "$repo/InRelease"
if apt-get "${options[@]}" update > "$work/log" 2>&1; then
    echo 'APT accepted tampered metadata' >&2
    exit 1
fi
grep -E 'BADSIG|invalid signature|Bad signature|bad signature' "$work/log"

# A new signer only gains trust through the local Signed-By keyring.
gpg --batch --passphrase '' --quick-generate-key 'Successor <next@example.invalid>' ed25519 sign 1d
next=$(gpg --with-colons --list-keys next@example.invalid | awk -F: '$1=="fpr" {print $10;exit}')
"$(dirname "$0")/repository.sh" "$next" "$work/next" "$package"
ring=$work/trusted.gpg
cp "$repo/langalpha-helper.gpg" "$ring"
printf 'deb [signed-by=%s] file:%s ./\n' "$ring" "$work/next" > "$work/test.list"
if apt-get "${options[@]}" update > "$work/log" 2>&1; then
    echo 'APT accepted an untrusted successor' >&2
    exit 1
fi
grep -Ei 'NO_PUBKEY|missing key|public key' "$work/log"
cat "$work/next/langalpha-helper.gpg" >> "$ring"
apt-get "${options[@]}" update
cp "$work/next/langalpha-helper.gpg" "$ring"
apt-get "${options[@]}" update
