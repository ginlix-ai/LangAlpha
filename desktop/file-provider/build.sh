#!/bin/bash
# Build the sandboxed containing app and extension inside the signed desktop
# bundle. The Electron executable never receives the app group entitlement.
set -euo pipefail
app=$1
id=$2
team=$3
identity=$4
# What Finder and System Settings call the folder, escaped for the plists below.
label=${FILES_LABEL:-LangAlpha Files}
label=$(printf %s "$label" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g')
[[ "$id" =~ ^[a-zA-Z0-9.-]+$ && "$team" =~ ^[A-Z0-9]{10}$ ]]
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
ext="$app/Contents/PlugIns/LangAlphaFiles.appex"
group="$team.$id"
mkdir -p "$app/Contents/MacOS" "$ext/Contents/MacOS"
sign=(--force --sign "$identity" --options runtime --timestamp)
if [[ ${5:-} ]]; then sign+=(--keychain "$5"); fi
if [[ ${6:-} == --development ]]; then
    sign=(--force --sign "$identity" --options runtime --timestamp=none)
fi

compile() {
    local out=$1
    shift
    for arch in arm64 x86_64; do
        xcrun swiftc -O -swift-version 5 -target "$arch-apple-macos13.0" "$@" -o "$tmp/$arch"
    done
    xcrun lipo -create "$tmp/arm64" "$tmp/x86_64" -output "$out"
}

bundle() {
    local dir=$1 name=$2 identifier=$3 type=$4 extra=$5 network=$6
    cat > "$dir/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>$identifier</string>
<key>CFBundleExecutable</key><string>$name</string>
<key>CFBundleName</key><string>$label</string>
<key>CFBundleVersion</key><string>1</string>
<key>CFBundleShortVersionString</key><string>1.0</string>
<key>CFBundlePackageType</key><string>$type</string>
<key>LSMinimumSystemVersion</key><string>13.0</string>
<key>FilesGroup</key><string>$group</string>
<key>FilesLabel</key><string>$label</string>
$extra
</dict></plist>
PLIST
    cat > "$tmp/$name.plist" <<PLIST
<plist version="1.0"><dict>
<key>com.apple.security.app-sandbox</key><true/>
<key>com.apple.security.application-groups</key><array><string>$group</string></array>
$network
</dict></plist>
PLIST
    codesign "${sign[@]}" --entitlements "$tmp/$name.plist" "$dir"
}

compile "$ext/Contents/MacOS/LangAlphaFiles" -parse-as-library -application-extension \
    -module-name LangAlphaFiles Session.swift Files.swift CatalogStore.swift Catalog.swift Provider.swift \
    -Xlinker -e -Xlinker _NSExtensionMain
compile "$app/Contents/MacOS/FilesHost" Session.swift main.swift
bundle "$ext" LangAlphaFiles "$id.provider" 'XPC!' "
<key>NSAppTransportSecurity</key><dict><key>NSAllowsLocalNetworking</key><true/></dict>
<key>NSExtension</key><dict>
<key>NSExtensionPointIdentifier</key><string>com.apple.fileprovider-nonui</string>
<key>NSExtensionFileProviderDocumentGroup</key><string>$group</string>
<key>NSExtensionFileProviderSupportsEnumeration</key><true/>
<key>NSExtensionPrincipalClass</key><string>LangAlphaFiles.Provider</string>
</dict>" '<key>com.apple.security.network.client</key><true/>'
bundle "$app" FilesHost "$id" APPL '<key>LSUIElement</key><true/>' ''
codesign --verify --deep --strict "$app"
