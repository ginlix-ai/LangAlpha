// @vitest-environment node
import { describe, it, expect } from 'vitest';
import type { MessageRecord, SetMessages } from '../types';
import { handleHtmlWidget } from '../streamEventHandlers';
import { handleHistoryHtmlWidget } from '../historyEventHandlers';

// ---- helpers ----------------------------------------------------------------

/** Build a minimal assistant message with empty widget state. */
function makeAssistantMessage(
  id: string,
  overrides: Partial<MessageRecord> = {},
): MessageRecord {
  return {
    id,
    role: 'assistant',
    content: '',
    contentSegments: [],
    htmlWidgetProcesses: {},
    ...overrides,
  };
}

/** Build a minimal non-target message to verify it stays untouched. */
function makeOtherMessage(id: string): MessageRecord {
  return {
    id,
    role: 'assistant',
    content: 'other',
    contentSegments: [],
    htmlWidgetProcesses: {},
  };
}

/**
 * Creates a mock setMessages that captures the updater and applies it
 * to the provided initial messages array, returning the result.
 */
function applySetMessages(
  initial: MessageRecord[],
  callHandler: (setMessages: SetMessages) => void,
): MessageRecord[] {
  let result: MessageRecord[] = initial;
  const setMessages: SetMessages = (updater) => {
    result = updater(result);
  };
  callHandler(setMessages);
  return result;
}

/** Minimal StreamRefs shape needed by handleHtmlWidget. */
function makeStreamRefs(counterStart = 0) {
  return {
    contentOrderCounterRef: { current: counterStart },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
  };
}

/** Minimal PairState shape needed by handleHistoryHtmlWidget. */
function makePairState(counterStart = 0) {
  return {
    contentOrderCounter: counterStart,
    reasoningId: null,
    toolCallId: null,
    steeringBatches: 0,
  };
}

type WidgetCall = Omit<Parameters<typeof handleHtmlWidget>[0], 'refs'>;

/** Each transport's handler over its own order counter, which starts at `counterStart`. */
const TRANSPORTS = [
  {
    name: 'handleHtmlWidget (streaming)',
    open(counterStart = 0) {
      const refs = makeStreamRefs(counterStart);
      return {
        handle: (call: WidgetCall) => handleHtmlWidget({ ...call, refs }),
        counter: () => refs.contentOrderCounterRef.current,
      };
    },
  },
  {
    name: 'handleHistoryHtmlWidget (history)',
    open(counterStart = 0) {
      const pairState = makePairState(counterStart);
      return {
        handle: (call: WidgetCall) => handleHistoryHtmlWidget({ ...call, pairState }),
        counter: () => pairState.contentOrderCounter,
      };
    },
  },
];

describe.each(TRANSPORTS)('$name', ({ open }) => {
  const assistantMessageId = 'ast-1';
  const artifactId = 'w-abc';
  const segmentId = `widget-${artifactId}`;
  const widget = { assistantMessageId, artifactType: 'html_widget', artifactId };

  it.each([
    ['artifactType is not html_widget', { artifactType: 'code', payload: { html: '<p>hi</p>', title: 'Test' } }],
    ['payload is null', { payload: null }],
  ])('returns false when %s', (_when, call) => {
    let called = false;
    const setMessages: SetMessages = () => { called = true; };

    const result = open().handle({ ...widget, ...call, setMessages });

    expect(result).toBe(false);
    expect(called).toBe(false);
  });

  it('creates a content segment with type html_widget and correct widgetId', () => {
    const messages = applySetMessages([makeAssistantMessage(assistantMessageId)], (setMessages) => {
      open().handle({ ...widget, payload: { html: '<p>chart</p>', title: 'Chart' }, setMessages });
    });

    const segments = messages[0].contentSegments as Record<string, unknown>[];
    expect(segments).toHaveLength(1);
    expect(segments[0]).toMatchObject({ type: 'html_widget', widgetId: segmentId });
  });

  it('populates htmlWidgetProcesses with html and title', () => {
    const payload = { html: '<div>Hello</div>', title: 'My Widget' };
    const messages = applySetMessages([makeAssistantMessage(assistantMessageId)], (setMessages) => {
      open().handle({ ...widget, payload, setMessages });
    });

    const processes = messages[0].htmlWidgetProcesses as Record<string, { html: string; title: string }>;
    expect(processes[segmentId]).toEqual(payload);
  });

  it('uses eventId for ordering when provided', () => {
    const { handle, counter } = open(10);
    const messages = applySetMessages([makeAssistantMessage(assistantMessageId)], (setMessages) => {
      handle({ ...widget, payload: { html: '<p>x</p>', title: 'T' }, setMessages, eventId: 42 });
    });

    const segments = messages[0].contentSegments as Record<string, unknown>[];
    expect(segments[0].order).toBe(42);
    // Counter should not have been incremented
    expect(counter()).toBe(10);
  });

  it('falls back to its order counter when eventId is null', () => {
    const { handle, counter } = open(5);
    const messages = applySetMessages([makeAssistantMessage(assistantMessageId)], (setMessages) => {
      handle({ ...widget, payload: { html: '<p>x</p>', title: 'T' }, setMessages, eventId: null });
    });

    const segments = messages[0].contentSegments as Record<string, unknown>[];
    expect(segments[0].order).toBe(6); // incremented from 5 to 6
    expect(counter()).toBe(6);
  });

  it('prevents duplicate segments with same widgetId', () => {
    const initial = [
      makeAssistantMessage(assistantMessageId, {
        contentSegments: [{ type: 'html_widget', widgetId: segmentId, order: 1 }],
        htmlWidgetProcesses: { [segmentId]: { html: '<p>old</p>', title: 'Old' } },
      }),
    ];

    const messages = applySetMessages(initial, (setMessages) => {
      open().handle({ ...widget, payload: { html: '<p>new</p>', title: 'New' }, setMessages });
    });

    expect(messages[0].contentSegments).toHaveLength(1);
    // Should be the original message object (identity unchanged)
    expect(messages[0]).toBe(initial[0]);
  });

  it('only updates the matching assistant message (leaves others untouched)', () => {
    const other = makeOtherMessage('other-1');
    const messages = applySetMessages([other, makeAssistantMessage(assistantMessageId)], (setMessages) => {
      open().handle({ ...widget, payload: { html: '<p>hi</p>', title: 'W' }, setMessages });
    });

    // The other message should be the exact same reference
    expect(messages[0]).toBe(other);
    const segments = messages[1].contentSegments as Record<string, unknown>[];
    expect(segments).toHaveLength(1);
    expect(segments[0]).toMatchObject({ type: 'html_widget' });
  });

  it('passes data field through to htmlWidgetProcesses when present in payload', () => {
    const data = { 'prices.json': '{"AAPL": 150}' };
    const messages = applySetMessages([makeAssistantMessage(assistantMessageId)], (setMessages) => {
      open().handle({ ...widget, payload: { html: '<p>chart</p>', title: 'Chart', data }, setMessages });
    });

    const processes = messages[0].htmlWidgetProcesses as Record<string, { data?: Record<string, string> }>;
    expect(processes[segmentId].data).toEqual(data);
  });
});
