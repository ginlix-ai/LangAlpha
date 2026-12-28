/**
 * What packs add to a message's request body, keyed as the body spells them.
 * Empty here: a pack declares its own fields by merging into this interface
 * (`declare module '@/packs/wire'`), so its code is typed and the chat carries
 * them without naming one.
 */
export interface PackRequestContext {}

/**
 * What packs add to a background command's report as the wire spells it
 * (`report_source` of kind `command_report`): what the command did for a pack
 * after its hand-off, with no stream to carry it. Empty here, filled the same
 * way as `PackRequestContext`.
 */
export interface PackCommandReport {}

/**
 * The same fields as a report row's provenance keeps them, written by the
 * pack's message block kind (`MessageBlockKind.reports.read`).
 */
export interface PackCommandReportProvenance {}

/**
 * What a pack reads live for one thread and hands to the tray's chips, as its
 * provider around the thread (`ChatViewPart.ThreadProvider`) provides it.
 * Empty here and filled the same way, each field optional, since a thread
 * with no pack's provider around it reads none.
 */
export interface PackThreadReadings {}

/**
 * The kinds of wakeup packs add, by the name the server sends (`kind`), each
 * to `true`. Empty here, filled the same way as `PackRequestContext`; the
 * server's own `at` and `cron` are base's.
 */
export interface PackWakeupKinds {}

/**
 * What packs add to a wakeup as the server spells it, on a listed wakeup and
 * on a notice of one alike (the payload a kind of theirs waits on). Empty
 * here, filled the same way, each field optional, since a wakeup of another
 * kind carries none.
 */
export interface PackWakeupFields {}

/**
 * What packs add to a call stopped for approval, keyed as its action request
 * spells them: a pack's `chatStream.approvalFields` carries them onto the
 * card's state (`ToolApprovalState`), and the pack's approval card claims the
 * call by one of them. Empty here, filled the same way as `PackRequestContext`.
 */
export interface PackApprovalFields {}

/**
 * The trigger types packs add to automations, by the name the server stores
 * (`trigger_type`), each to the config it keeps for one (`trigger_config`).
 * Empty here, filled the same way as `PackRequestContext`; the server's own
 * `cron` and `once` are base's.
 */
export interface PackAutomationTriggers {}

/**
 * What packs add to the automation form: the fields their trigger editors
 * edit and their request bodies read. Empty here and filled the same way, so
 * the form is one flat record whatever trigger it is set to.
 */
export interface PackAutomationFormFields {}

/**
 * What a kind of file panel tab reads from the packs that serve it
 * (`FilePanelPart.sources`), by the kind's name. Empty here: the pack that adds
 * the kind declares its feed, so a pack serving it is typed
 * (`PackTabFeeds['chart']`) without importing the other.
 */
export interface PackTabFeeds {}

/**
 * What an ask for a pack's kind of tab says, by the kind's name, for a host
 * that names one itself rather than receive it from the chat: a page drawing
 * another pack's tab body (`PackTabEmbed`) is typed by it without importing
 * that pack. Empty here; the pack that adds the kind declares its ask.
 */
export interface PackTabAsks {}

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
