#!/bin/bash
# Build on the target Debian/Ubuntu architecture from the verified release.
set -euo pipefail
umask 022
cd "$(dirname "$0")/../.."
release=${1:-dist/linux}
out=${2:-dist/deb}
revision=${3:?supply a monotonic Debian revision}
[[ $revision =~ ^[1-9][0-9]*(\.[0-9]+)*$ ]] || exit 2
arch=$(dpkg --print-architecture)
case $arch in
  amd64) machine=x86_64 ;;
  arm64) machine=aarch64 ;;
  *) echo "Unsupported architecture: $arch" >&2; exit 2 ;;
esac
digest=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["helper"])' "$release/linux-$machine.json")
[[ $digest =~ ^[a-f0-9]{64}$ ]]
archive="$release/$digest.tar.gz"
echo "$digest  $archive" | sha256sum -c - >&2
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
pkg=$work/package
lib=$pkg/usr/lib/langalpha
doc=$pkg/usr/share/doc/langalpha-helper
mkdir -p "$lib" "$doc" "$pkg/DEBIAN" "$out"
tar -xzf "$archive" --no-same-owner -C "$lib" langalpha-helper langalpha-sftp-server OpenSSH-COPYRIGHT
mv "$lib/OpenSSH-COPYRIGHT" "$doc/"
cp LICENSE "$doc/copyright"
"$lib/langalpha-sftp-server" -Q requests >/dev/null
# A helper linked against the build host's glibc can pass the local smoke
# check but fail to start on the oldest supported distribution.
headers=$(LC_ALL=C readelf -lW "$lib/langalpha-helper")
if grep -q INTERP <<<"$headers"; then
    echo 'Expected a static Linux helper. Build for the musl target.' >&2
    exit 1
fi
version=$("$lib/langalpha-helper" --version)
[[ $version =~ ^langalpha-helper\ ([0-9]+\.[0-9]+\.[0-9]+)$ ]]
version=${BASH_REMATCH[1]}-$revision
install -Dm755 helper/debian/cli "$pkg/usr/bin/langalpha-helper"
install -Dm644 helper/debian/langalpha-helper@.service "$pkg/usr/lib/systemd/user/langalpha-helper@.service"
install -Dm644 helper/debian/52langalpha-helper "$pkg/etc/apt/apt.conf.d/52langalpha-helper"
echo /etc/apt/apt.conf.d/52langalpha-helper > "$pkg/DEBIAN/conffiles"
install -m755 helper/debian/{postinst,prerm,postrm} "$pkg/DEBIAN/"
cat > "$pkg/DEBIAN/control" <<EOF
Package: langalpha-helper
Version: $version
Architecture: $arch
Section: net
Priority: optional
Maintainer: LangAlpha contributors <noreply@github.com>
Homepage: https://github.com/ginlix-ai/LangAlpha
Depends: bash, ca-certificates, curl, systemd (>= 243), libpam-systemd, util-linux, libc6 (>= 2.35)
Description: Connect this Linux account to a LangAlpha deployment
 Runs a per-user outbound SSH tunnel after explicit pairing.
EOF
deb="$out/langalpha-helper_${version}_$arch.deb"
dpkg-deb --root-owner-group -Zgzip --build "$pkg" "$deb" >&2
echo "$deb"
