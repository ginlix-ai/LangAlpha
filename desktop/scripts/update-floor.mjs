/**
 * The oldest macOS an update runs on, written into the update manifest.
 *
 * An installed app reads it before downloading (electron-updater,
 * `checkIfUpdateSupported`), and electron-builder does not write it. Without
 * it, a Mac older than a new Electron supports installs the update and is left
 * with an app that will not open.
 */
import { appendFileSync, readFileSync } from 'node:fs'

// electron-updater compares with `os.release()`, which is the Darwin version.
// A floor that is not here stops the build, so raising one adds its line.
const DARWIN = { '13.0': '22.0.0', '13.5': '22.6.0' }

/** The Darwin version of `macos`, a bundle's LSMinimumSystemVersion. */
export function darwinFloor(macos) {
  const darwin = DARWIN[macos]
  if (!darwin) throw new Error(`no Darwin version is listed for macOS ${macos || '(none)'}; add it to scripts/update-floor.mjs`)
  return darwin
}

/** Writes the floor of `versions`, one per packaged app, into the Mac manifest. */
export function writeUpdateFloor(manifest, versions) {
  const floors = [...new Set(versions.map(darwinFloor))]
  if (floors.length !== 1) throw new Error(`the packaged apps need different macOS versions: ${versions.join(', ') || 'none was found'}`)
  if (/^minimumSystemVersion:/m.test(readFileSync(manifest, 'utf8'))) throw new Error(`${manifest} already names a minimumSystemVersion`)
  appendFileSync(manifest, `minimumSystemVersion: ${floors[0]}\n`)
  return floors[0]
}
