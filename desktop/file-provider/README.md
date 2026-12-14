# Testing LangAlpha Files on a Mac

The smoke test uses a dedicated development app and a loopback fixture with synthetic
files. It registers a real File Provider domain for the current macOS user. Use macOS 13
or later with Xcode command-line tools and an Apple Development signing identity.
Set `TEAM` to the signing team ID and `IDENTITY` to the identity from
`security find-identity -v -p codesigning`.

Run from this directory with a fresh temporary directory.

```sh
(
set -e
lab=$(mktemp -d)
xcrun swiftc -swift-version 5 Session.swift Files.swift CatalogStore.swift tests/CatalogStoreTests.swift -o "$lab/catalog-tests"
"$lab/catalog-tests"
xcrun swiftc -swift-version 5 Session.swift Files.swift CatalogStore.swift Catalog.swift Provider.swift tests/FetchTests.swift -o "$lab/fetch-tests"
"$lab/fetch-tests"
app="$lab/DriveProbe.app"
bash build.sh "$app" ai.langalpha.driveprobe "$TEAM" "$IDENTITY" "" --development
python3 smoke.py "$app"
)
```

On first use, enable the development File Provider under System Settings →
General → Login Items & Extensions → File Providers if macOS asks. Run the
test again once it is enabled.

The test verifies read-only transcripts and knowledge bases. It revokes a
team before the first refresh and checks that its Drive, knowledge base and
shared workspace disappear while personal files remain, even when a memory
listing fails. It reads a nested filename starting with a combining mark.
The standalone checks cover reopening the database, rolling back a failed
listing, rejecting stale anchors and discarding a late file after cancellation.
The smoke test edits memory and holds the file open while the server replaces it
with a folder. It reads the new child before closing the original handle.
It updates and creates Drive files, and checks a remote change and lease
renewal. It moves a file into a folder Finder has never opened and checks that
the extension looks up the stable ID and recovers the file at its new path. It forces a competing save at the server and checks the
desktop failure flag, the local bytes and the remote version separately.
Switching accounts must start a fresh domain without the unsynced edit.
The test disconnects in its cleanup block. macOS may retain dated
DriveProbe folders with the synthetic files in `~/Library/CloudStorage`.

For release validation, also use the signed desktop package. Pair this Mac,
turn on Finder in Settings → Computers, confirm the API host and open the
folder. Use a test account to edit a profile and an organization file. In a
shared workspace, check that another member's private thread stays hidden.
Revoke membership, refresh, then check the folders and direct reads. Disable
`finder_sync` on the organization and check that sync stops.
Check the first-run approval, lease renewal after sleep, a remote
update, and sign-out with a pending edit. Verify the extension still loads
after a desktop update. A standalone development run does not exercise
Electron packaging or notarization.
