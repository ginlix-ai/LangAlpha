/**
 * Whether an update feed may be baked into a build.
 *
 * The feed is what an update is held to on Windows and Linux. electron-updater
 * checks a Windows installer's signature only against a publisher the build
 * names, which an unsigned build does not, and an AppImage's not at all, so the
 * sha512 a manifest lists is the whole check, and the manifest comes from the
 * feed. Over cleartext, anyone on the network path serves both and the app
 * installs what they sent. Squirrel.Mac checks the signature, but only of a
 * signed install.
 *
 * So https, or a feed that never leaves the machine: `file://`, or `http://` on
 * loopback, which is how an update is rehearsed locally.
 */
const LOOPBACK = new Set(['localhost', '127.0.0.1', '[::1]'])

/** Why `raw` cannot be a build's update feed, or null when it can. */
export function feedProblem(raw) {
  let url
  try {
    url = new URL(raw)
  } catch {
    return 'is not a valid URL'
  }
  if (url.protocol === 'https:' || url.protocol === 'file:') return null
  if (url.protocol === 'http:' && LOOPBACK.has(url.hostname)) return null
  return 'must be an https:// feed (or file://, or http:// on loopback to rehearse an update)'
}
