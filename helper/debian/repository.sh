#!/bin/bash
# Assemble a fresh, flat signed repository. No network or publication.
set -euo pipefail
umask 022
key=${1:?supply the signing key fingerprint}
dest=${2:?supply a new output directory}
shift 2
[[ $key =~ ^[0-9a-fA-F]{40,64}$ && $# -gt 0 ]] || exit 2
mkdir "$dest"
for file in "$@"; do
    [[ $(dpkg-deb -f "$file" Package) = langalpha-helper ]]
    # shellcheck disable=SC2016 # dpkg expands its own field names.
    name=$(dpkg-deb --show --showformat='${Package}_${Version}_${Architecture}.deb' "$file")
    [[ $name =~ ^langalpha-helper_[0-9.-]+_(amd64|arm64)\.deb$ && ! -e $dest/$name ]]
    install -m644 "$file" "$dest/$name"
done
cd "$dest"
dpkg-scanpackages --multiversion . /dev/null > Packages
gzip -n -9 -c Packages > Packages.gz
{
    printf 'Valid-Until: %s\n' "$(date -Ru -d '+14 days')"
    apt-ftparchive -o APT::FTPArchive::Release::Origin=LangAlpha release .
} > .metadata
mv .metadata Release
gpg --batch --export "$key" > langalpha-helper.gpg
gpg --batch --local-user "$key" --digest-algo SHA256 --clearsign -o InRelease Release
gpgv --keyring "$PWD/langalpha-helper.gpg" InRelease
sha256sum ./*.deb > SHA256SUMS
