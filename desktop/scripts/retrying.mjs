/**
 * Retries for the build's calls to Apple. Notarization and code signing both
 * depend on Apple services that drop out for minutes at a time, longer than a
 * quick retry waits, so a step waits `delayMs` after its first failure and twice
 * as long after each one after that.
 *
 * `when` says which failures are worth another attempt. Any other failure is
 * thrown at once, since retrying a failure that will repeat only delays the error.
 */
export async function retrying(what, step, { attempts, delayMs, log = console.log, tag, when = () => true }) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await step()
    } catch (err) {
      if (!when(err)) throw err
      if (attempt >= attempts) throw new Error(`${what} failed ${attempts} times; the last:\n${err.message}`)
      const wait = delayMs * 2 ** (attempt - 1)
      log(`[${tag}] ${what} failed (attempt ${attempt} of ${attempts}); trying again in ${Math.round(wait / 1000)}s:\n${err.message}`)
      await new Promise((resolve) => setTimeout(resolve, wait))
    }
  }
}
