// @vitest-environment node
import { describe, it, expect } from 'vitest';
import type { HtmlWidgetData, MessageRecord } from '../../../hooks/utils/types';
import { applyHtmlWidget } from '../htmlWidget';

function bubble(id: string, overrides: Partial<MessageRecord> = {}): MessageRecord {
  return { id, role: 'assistant', content: '', contentSegments: [], htmlWidgetProcesses: {}, ...overrides };
}

describe('a widget artifact', () => {
  const bubbleId = 'ast-1';
  const artifactId = 'w-abc';
  const segmentId = `widget-${artifactId}`;
  const draw = (initial: MessageRecord[], payload: HtmlWidgetData) => {
    let messages = initial;
    applyHtmlWidget((update) => { messages = update(messages); }, bubbleId, artifactId, payload, 42);
    return messages;
  };

  it('is drawn on its bubble alone, at the order given', () => {
    const other = bubble('other-1');
    const payload = { html: '<div>Hello</div>', title: 'My Widget' };
    const messages = draw([other, bubble(bubbleId)], payload);

    expect(messages[0]).toBe(other);
    expect(messages[1].contentSegments).toEqual([{ type: 'html_widget', widgetId: segmentId, order: 42 }]);
    expect(messages[1].htmlWidgetProcesses).toEqual({ [segmentId]: payload });
  });

  it('keeps the data files it carries', () => {
    const data = { 'prices.json': '{"AAPL": 150}' };
    const [message] = draw([bubble(bubbleId)], { html: '<p>chart</p>', title: 'Chart', data });
    expect(message.htmlWidgetProcesses).toMatchObject({ [segmentId]: { data } });
  });

  it('leaves a bubble that already holds it as it is', () => {
    const initial = [bubble(bubbleId, {
      contentSegments: [{ type: 'html_widget', widgetId: segmentId, order: 1 }],
      htmlWidgetProcesses: { [segmentId]: { html: '<p>old</p>', title: 'Old' } },
    })];
    expect(draw(initial, { html: '<p>new</p>', title: 'New' })[0]).toBe(initial[0]);
  });
});
