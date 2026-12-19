// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botCreateBody, followingHandle, shownNames, BOT_SHOWN_NAMES_MAX, type BotDraft } from '../createBot/draft';

describe('the handle that follows a name', () => {
  it("takes a suggestion's own handle when the name is that suggestion's", () => {
    const picks = [{ name: 'Scout', handle: 'semis-scout' }];
    expect(followingHandle('Scout', picks)).toBe('semis-scout');
    expect(followingHandle('Scout two', picks)).toBe('scout-two');
  });
});

describe('botCreateBody', () => {
  const draft: BotDraft = {
    description: 'Watch the chip names I follow',
    name: 'Scout',
    handle: 'scout',
    livesIn: null,
    handsTo: null,
    workStyle: 'hand_off',
    replyStyle: 'messages',
    model: null,
    effort: null,
    profile: null,
    tone: null,
    tools: null,
  };

  it('sends only what the default path always sent', () => {
    expect(botCreateBody(draft)).toEqual({ description: 'Watch the chip names I follow', name: 'Scout', handle: 'scout' });
    expect(botCreateBody({ ...draft, handsTo: 'ws-semis' })).toEqual({
      description: 'Watch the chip names I follow', name: 'Scout', handle: 'scout', workspace_id: 'ws-semis',
    });
  });

  it('leaves the description to the bot when there is none', () => {
    expect(botCreateBody({ ...draft, description: null })).toEqual({
      name: 'Scout', handle: 'scout', settings: { keeps_description: true },
    });
    expect(botCreateBody({ ...draft, description: '  ' }).settings).toEqual({ keeps_description: true });
  });

  it('lives in one workspace, where work style and hand-off workspace do not apply', () => {
    expect(botCreateBody({ ...draft, livesIn: 'ws-1', handsTo: 'ws-2', workStyle: 'in_chat' })).toEqual({
      description: 'Watch the chip names I follow', name: 'Scout', handle: 'scout', reach: 'workspace', workspace_id: 'ws-1',
    });
  });

  it('sends what was customized', () => {
    expect(botCreateBody({
      ...draft, workStyle: 'auto', handsTo: 'ws-2', replyStyle: 'one_answer', model: 'deepseek-flash', effort: 'high',
    })).toEqual({
      description: 'Watch the chip names I follow',
      name: 'Scout',
      handle: 'scout',
      workspace_id: 'ws-2',
      settings: { work_style: 'auto', reply_style: 'one_answer' },
      model: 'deepseek-flash',
      effort: 'high',
    });
  });

  it('sends the look it showed, and a profile, tone and tools only when picked', () => {
    const avatar = {
      kind: 'character' as const, shape: 'bean' as const, hue: 'teal' as const, eyes: 'dots' as const,
      accessory: 'glasses' as const, face: true, kit: 'standard' as const,
    };
    expect(botCreateBody({ ...draft, avatar }).settings).toEqual({ avatar });
    expect(botCreateBody({
      ...draft, profile: 'general', tone: 'warm', tools: { words_off: ['code'] },
    }).settings).toEqual({ profile: 'general', tone: 'warm', tools: { words_off: ['code'] } });
  });

  it('keeps the hand-off workspace of a bot that works in its chat', () => {
    expect(botCreateBody({ ...draft, workStyle: 'in_chat', handsTo: 'ws-2' })).toEqual({
      description: 'Watch the chip names I follow', name: 'Scout', handle: 'scout', workspace_id: 'ws-2',
      settings: { work_style: 'in_chat' },
    });
  });
});

describe('the names kept out of other suggestions', () => {
  const shown = (...names: string[]) => names.map((name) => ({ name, handle: name.toLowerCase() }));

  it('names each shown name once, in the order last shown', () => {
    expect(shownNames(shown('Ada', 'Max', 'ada', 'Kit'))).toEqual(['Max', 'ada', 'Kit']);
  });

  it('keeps the latest when more were shown than the server takes', () => {
    const many = shown(...Array.from({ length: BOT_SHOWN_NAMES_MAX + 5 }, (_, i) => `N${i}`));
    const out = shownNames(many);
    expect(out).toHaveLength(BOT_SHOWN_NAMES_MAX);
    expect(out[0]).toBe('N5');
    expect(out.at(-1)).toBe(`N${BOT_SHOWN_NAMES_MAX + 4}`);
  });
});
