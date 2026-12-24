// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { isUnhandledAbort } from '../sentry';

const UNHANDLED = 'auto.browser.global_handlers.onunhandledrejection';
const eventFrom = (type: string) => ({ exception: { values: [{ mechanism: { type } }] } });
const aborted = () => new DOMException('signal is aborted without reason', 'AbortError');

describe('isUnhandledAbort', () => {
  it("drops an abort's rejection that reached the window unhandled", () => {
    // LANGALPHA-WEB-K: the feed's pagehide abort, rejected through a fetch
    // wrapper outside the app that chains off every call without a catch.
    expect(isUnhandledAbort(eventFrom(UNHANDLED), aborted())).toBe(true);
  });

  it('keeps any other unhandled rejection', () => {
    expect(isUnhandledAbort(eventFrom(UNHANDLED), new TypeError('Failed to fetch'))).toBe(false);
    expect(isUnhandledAbort(eventFrom(UNHANDLED), new Error('aborted'))).toBe(false);
    expect(isUnhandledAbort(eventFrom(UNHANDLED), null)).toBe(false);
  });

  it('keeps an abort something reported on purpose', () => {
    expect(isUnhandledAbort(eventFrom('generic'), aborted())).toBe(false);
    expect(isUnhandledAbort({}, aborted())).toBe(false);
  });
});
