/**
 * What packs add to a message's request body, keyed as the body spells them.
 * Empty here: a pack declares its own fields by merging into this interface
 * (`declare module '@/packs/wire'`), so its code is typed and the chat carries
 * them without naming one.
 */
export interface PackRequestContext {}

/** A field with nothing in it is left off the body, as an empty list always was. */
function carries(value: unknown): boolean {
  return value != null && !(Array.isArray(value) && value.length === 0);
}

/** Whether a request context has anything to send. */
export function hasPackContext(context: PackRequestContext | null | undefined): context is PackRequestContext {
  return !!context && Object.values(context).some(carries);
}

/** Writes a request context's fields onto a body, in the order the context holds them. */
export function writePackContext(body: Record<string, unknown>, context: PackRequestContext | null | undefined): void {
  if (!context) return;
  for (const [key, value] of Object.entries(context)) if (carries(value)) body[key] = value;
}
