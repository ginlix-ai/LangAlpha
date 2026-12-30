/**
 * A dynamic import that fetches its module again when asked after a failure.
 *
 * Chromium before 156 keeps a failed module fetch for the life of the document:
 * importing the same URL again rejects at once with no request, so a load that
 * failed on a network blip stays failed until a reload, whatever code asks
 * again. A query makes it another URL, which the browser fetches. So an ask
 * after a failure first tries the import as written (other browsers fetch it
 * again, and the one instance of the module stays the one at its own URL) and
 * then, if that rejects naming the module, the same module under `?retry=N`.
 *
 * This recovers the module the import names. A module that one imports
 * statically and that failed is kept failed by Chromium and Safari alike, and
 * only a reload brings it back; nothing here can reach it. The first ask is
 * never retried: that failure is the caller's to show.
 *
 * `reimport` is the browser's `import()`, passed in by tests.
 */
export function importAgain<T>(
  load: () => Promise<T>,
  reimport: (url: string) => Promise<T> = (url) => import(/* @vite-ignore */ url) as Promise<T>,
): () => Promise<T> {
  let failed = false;
  let retries = 0;
  // Asks made while one is under way share it, and one that succeeded is
  // kept, so each retry is one fetch and every caller gets one copy of the
  // module; a failure clears it for the next ask.
  let pending: Promise<T> | null = null;
  // A retry that arrived and threw as it ran: kept, as the browser keeps that
  // error for a URL, so the next ask does not run the module again.
  let threw = false;
  const attempt = (): Promise<T> => {
    const again = failed;
    return load().catch((error: unknown) => {
      failed = true;
      const url = again ? failedModuleUrl(error) : null;
      if (!url) throw error;
      retries += 1;
      url.searchParams.set('retry', String(retries));
      return reimport(url.href).catch((retryError: unknown) => {
        threw = !failedModuleUrl(retryError);
        throw retryError;
      });
    });
  };
  return () => {
    pending ??= attempt().catch((error: unknown) => {
      if (!threw) pending = null;
      throw error;
    });
    return pending;
  };
}

// Chromium's and Firefox's wording for a dynamic import whose module never
// arrived; both name it. Safari's names nothing, and Safari fetches again on
// its own. A module that arrived and threw is not matched: importing it again
// would run it twice.
const FAILED_FETCH = /(?:failed to fetch|error loading) dynamically imported module:\s*(\S+)/i;

/** The same-origin module a failed dynamic import names, if it names one. */
export function failedModuleUrl(error: unknown): URL | null {
  const message = error instanceof Error ? error.message : String(error ?? '');
  const named = FAILED_FETCH.exec(message)?.[1];
  if (!named) return null;
  try {
    const url = new URL(named);
    return url.origin === window.location.origin ? url : null;
  } catch {
    return null;
  }
}
