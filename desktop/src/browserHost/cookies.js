'use strict'

// Cookies between CDP's shape (`Storage.getCookies`, `Storage.setCookies`) and
// Electron's `session.cookies`. The mapping is pure, so it is testable without a
// session; `setCookies` is the one place a session takes them.

const TO_CDP_SAME_SITE = { strict: 'Strict', lax: 'Lax', no_restriction: 'None' }
const FROM_CDP_SAME_SITE = { Strict: 'strict', Lax: 'lax', None: 'no_restriction' }

/** An Electron cookie as CDP's `Network.Cookie`. */
function toCdp(cookie) {
  const session = Boolean(cookie.session) || typeof cookie.expirationDate !== 'number'
  const out = {
    name: cookie.name,
    value: cookie.value,
    domain: cookie.domain || '',
    path: cookie.path || '/',
    expires: session ? -1 : cookie.expirationDate,
    size: String(cookie.name || '').length + String(cookie.value || '').length,
    httpOnly: Boolean(cookie.httpOnly),
    secure: Boolean(cookie.secure),
    session,
    priority: 'Medium',
    sourceScheme: cookie.secure ? 'Secure' : 'NonSecure',
  }
  const sameSite = TO_CDP_SAME_SITE[cookie.sameSite]
  if (sameSite) out.sameSite = sameSite
  return out
}

/** Whether a CDP cookie is partitioned (CHIPS), which `cookies.set` has no way to keep. */
function partitioned(param) {
  if (param.partitionKeyOpaque === true) return true
  const key = param.partitionKey
  if (typeof key === 'string') return key !== ''
  return Boolean(key && typeof key === 'object' && key.topLevelSite)
}

/**
 * A CDP `CookieParam` as the details `cookies.set` takes, or null when it names
 * no place to live, or a partition `cookies.set` would drop: set unpartitioned,
 * the cookie would reach every top-level site. Electron needs a URL; CDP may
 * give only a domain. The rest reads as Chrome reads a `CookieParam`.
 */
function fromCdp(param) {
  if (!param || typeof param.name !== 'string' || partitioned(param)) return null
  let url = typeof param.url === 'string' ? param.url : null
  if (typeof param.domain === 'string' && param.domain) {
    // Given both, Chrome takes the host from the domain and only the scheme from the URL.
    const host = param.domain.replace(/^\./, '')
    const https = param.secure === true || /^https:/i.test(url || '')
    url = `${https ? 'https' : 'http'}://${host}${typeof param.path === 'string' ? param.path : '/'}`
  } else if (url) {
    // Chrome takes only the scheme and host from a URL: its path is never the
    // cookie's default, and the Secure flag makes the scheme https, or an http
    // URL would have the session refuse the Secure cookie it asks for.
    try {
      const parsed = new URL(url)
      url = `${param.secure === true ? 'https:' : parsed.protocol}//${parsed.host}/`
    } catch {
      return null
    }
  }
  if (!url) return null
  const details = { url, name: param.name, value: String(param.value ?? '') }
  // A domain without a dot is a host-only cookie's; Electron would widen it to the subdomains.
  if (typeof param.domain === 'string' && param.domain.startsWith('.')) details.domain = param.domain
  details.path = typeof param.path === 'string' ? param.path : '/'
  // Chrome makes a cookie Secure when either the flag or an https URL says so.
  if (param.secure === true || /^https:/i.test(url)) details.secure = true
  else if (typeof param.secure === 'boolean') details.secure = false
  if (typeof param.httpOnly === 'boolean') details.httpOnly = param.httpOnly
  // Zero is the epoch, a cookie already expired, as Chrome reads it; only a negative one is a session cookie.
  if (typeof param.expires === 'number' && param.expires >= 0) details.expirationDate = param.expires
  // Left out, it is Chrome's unspecified, which Electron would otherwise set as an explicit Lax.
  details.sameSite = FROM_CDP_SAME_SITE[param.sameSite] || 'unspecified'
  return details
}

/**
 * A cookie as CDP reads it (`Network.Cookie`) as the `CookieParam` that sets it
 * again as it was. A host-only cookie, whose domain CDP gives without a dot, is
 * set by its URL alone: a Domain would widen it to the subdomains, and a
 * `__Host-` cookie given one is refused.
 */
function toParam(cookie) {
  const host = String(cookie.domain).replace(/^\./, '')
  // Its scheme by its own flag: an https URL would make a non-Secure cookie Secure.
  const param = { ...cookie, url: `${cookie.secure ? 'https' : 'http'}://${host}${cookie.path || '/'}` }
  if (!String(cookie.domain).startsWith('.')) delete param.domain
  return param
}

/**
 * Set each of `params` (CDP `CookieParam`s) in `ses` and keep them on disk.
 * Answers how many it took: one cookie the session refuses (a bad name, a
 * `__Host-` rule) leaves the rest to land. Stops once `stale()` says the
 * session's sign-ins were erased or switched since, so none lands after.
 */
async function setCookies(ses, params, { log = console, stale = () => false } = {}) {
  let taken = 0
  for (const details of params.map(fromCdp).filter(Boolean)) {
    if (stale()) break
    try {
      await ses.cookies.set(details)
      taken += 1
    } catch (err) {
      log.warn?.(`[browser] a cookie was refused: ${err.message}`)
    }
  }
  try {
    await ses.cookies.flushStore?.()
  } catch {
    // Still set for this run; written out on the session's own schedule.
  }
  return taken
}

module.exports = { toCdp, fromCdp, toParam, setCookies }
