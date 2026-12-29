/** Any page can write the clipboard type the composer reads. */
import { describe, expect, it } from 'vitest';
import { copyDraft, pastedDraft } from '../chat-input.clipboard';
import { botMention } from '../chat-input.draftTokens';

const clipboard = (kept: Record<string, string> = {}) => ({
  setData: (type: string, value: string) => { kept[type] = value; },
  getData: (type: string) => kept[type] ?? '',
}) as unknown as DataTransfer;

const sage = botMention({ handle: 'sage', name: 'Sage' });
const TYPE = 'application/x-langalpha-draft';

describe('a copied draft', () => {
  it('comes back with what its tokens stand for', () => {
    const data = clipboard();
    expect(copyDraft(data, `Ask ${sage.token}`, [sage])).toBe(true);
    expect(data.getData('text/plain')).toBe('Ask @sage');
    expect(pastedDraft(data)).toEqual({ text: `Ask ${sage.token}`, mentions: [sage] });
  });

  it('is left to the browser with no token in it', () => {
    expect(copyDraft(clipboard(), 'Ask', [sage])).toBe(false);
    expect(pastedDraft(clipboard({ 'text/plain': 'Ask' }))).toBeNull();
  });

  it.each(['', 'not json', 'null', '[]', '{"text":1,"mentions":[]}', '{"text":"x","mentions":"y"}'])('is no draft when it reads %j', (raw) => {
    expect(pastedDraft(clipboard({ [TYPE]: raw }))).toBeNull();
  });

  it('keeps only the mentions this app could have written', () => {
    const mentions = [
      null, 'sage', { ...sage, kind: 'script' }, { ...sage, token: 7 }, { ...sage, token: 'plain words' }, { kind: 'thread', token: sage.token },
      { kind: 'file', path: '/etc/passwd' }, { kind: 'quote', snippet: 'x', from: { kind: 'message', speaker: 'Agent' }, token: '' }, sage,
    ];
    expect(pastedDraft(clipboard({ [TYPE]: JSON.stringify({ text: 'x', mentions }) }))).toEqual({ text: 'x', mentions: [sage] });
  });
});
