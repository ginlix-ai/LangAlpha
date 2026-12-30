import * as z from 'zod/mini';

/**
 * A value this browser kept as JSON, checked against `schema`, or undefined
 * when there is none or it can't be read. Anything on the origin can write a
 * slot, and older builds have, so what comes back is never trusted to be what
 * was saved: read during render, a wrong shape would take the whole app down.
 *
 * `read` is a function so that a store the browser blocks reads as empty too.
 */
export function readSavedJson<S extends z.core.$ZodType>(read: () => string | null, schema: S): z.output<S> | undefined {
  try {
    const raw = read();
    return raw === null ? undefined : z.safeParse(schema, JSON.parse(raw)).data;
  } catch {
    return undefined;
  }
}
