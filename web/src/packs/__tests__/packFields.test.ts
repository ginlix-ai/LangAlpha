// @vitest-environment node
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ChatStreamPart } from '../slots/chatStream';
import { mergeFields } from '../merge';
import { PackClash } from '../types';

/**
 * Fields each pack returns for one record (a stopped call's card, a wake
 * notice, a command report's row, a send's context) are joined into one
 * object, and a field two packs both return is refused rather than left to
 * whichever pack is listed last.
 */

afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  vi.resetModules();
  for (const slot of ['chatStream', 'wakeups', 'commandReports']) vi.doUnmock(`virtual:packs/${slot}`);
});

describe('mergeFields', () => {
  it("joins each owner's fields in order, an owner's own later field winning", () => {
    expect(mergeFields('t', [['p', { a: 1, b: 2 }], ['q', { c: 3 }], ['p', { b: 4 }], ['q', undefined]])).toEqual({ a: 1, b: 4, c: 3 });
  });

  it('refuses a field two owners both return, naming both, in a development build or a test', () => {
    expect(() => mergeFields('t', [['p', { a: 1 }], ['q', { a: 2 }]])).toThrow(new PackClash('t: "a" is returned by p and by q'));
  });

  it("keeps the first owner's value in a production build, and reports the clash once", () => {
    vi.stubEnv('DEV', false);
    const report = vi.spyOn(console, 'error').mockImplementation(() => {});
    expect(mergeFields('prod table', [['p', { a: 1 }], ['q', { a: 2, b: 3 }]])).toEqual({ a: 1, b: 3 });
    expect(mergeFields('prod table', [['p', { a: 1 }], ['q', { a: 2 }]])).toEqual({ a: 1 });
    expect(report).toHaveBeenCalledTimes(1);
    expect(String(report.mock.calls[0][0])).toContain('prod table: "a" is returned by p and by q');
  });
});

/** Finance's stream part beside a made-up `crm`'s. */
function withCrmStream(crm: ChatStreamPart) {
  vi.doMock('virtual:packs/chatStream', async (importOriginal) => {
    const real = await importOriginal<{ default: { pack: string; part: ChatStreamPart }[] }>();
    return { default: [...real.default, { pack: 'crm', part: crm }] };
  });
}

describe('the fields packs return', () => {
  it('refuses an approval field two packs both set', async () => {
    withCrmStream({ approvalFields: () => ({ order: null }) as never });
    const { buildToolApprovalState } = await import('@/pages/ChatAgent/session/interrupts/toolApprovalCard');
    expect(() => buildToolApprovalState({ name: 'x' }, 'i', 0, 1)).toThrow('approval fields: "order" is returned by finance and by crm');
  });

  it('refuses a wake notice field two packs both read', async () => {
    vi.doMock('virtual:packs/wakeups', async (importOriginal) => {
      const real = await importOriginal<{ default: { pack: string; part: object }[] }>();
      return { default: [...real.default, { pack: 'crm', part: { noticeFields: () => ({ price: null }) } }] };
    });
    const { packNoticeFields } = await import('@/pages/ChatAgent/utils/wakeupKinds');
    expect(() => packNoticeFields({})).toThrow('wake notice fields: "price" is returned by finance and by crm');
  });

  it("refuses a command report's field two packs both keep", async () => {
    vi.doMock('virtual:packs/commandReports', () => ({
      default: [
        { pack: 'p', part: { fields: () => ({ layers: 1 }) } },
        { pack: 'q', part: { fields: () => ({ layers: 2 }) } },
      ],
    }));
    const { reportRowProvenance } = await import('@/pages/ChatAgent/session/provenance');
    expect(() => reportRowProvenance({ kind: 'command_report', tool: 'Bash', status: 'done' } as never))
      .toThrow('command report fields: "layers" is returned by p and by q');
  });

  it('refuses a send context field two packs both set, and keeps one pack setting it from two surfaces', async () => {
    const { createSendContext } = await import('@/pages/ChatAgent/components/chatView/sendContext');
    const context = createSendContext();
    context.sinkFor('p').register(() => ({ chart_views: [] }) as never);
    context.sinkFor('p').register(() => ({ chart_views: [1] }) as never);
    expect(context.collect()).toEqual({ chart_views: [1] });
    const stop = context.sinkFor('q').register(() => ({ chart_views: [2] }) as never);
    expect(() => context.collect()).toThrow('send context: "chart_views" is returned by p and by q');
    stop();
    expect(context.collect()).toEqual({ chart_views: [1] });
    expect(context.sinkFor('p')).toBe(context.sinkFor('p'));
  });
});
