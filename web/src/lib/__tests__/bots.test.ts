// @vitest-environment node
import { describe, expect, it } from 'vitest';
import {
  applyBotPatch, conversationBotId, firstLine, handleFromName, isValidBotHandle, revertBotPatch, typedHandle,
} from '../bots';
import type { Bot } from '@/types/bots';

describe('the handle that follows a name', () => {
  it('lowercases, hyphenates and keeps to the handle rule', () => {
    expect(handleFromName('Morning Brief')).toBe('morning-brief');
    expect(handleFromName('  Semis   Desk! ')).toBe('semis-desk');
    expect(handleFromName('Café Ledger')).toBe('cafe-ledger');
    expect(handleFromName('-Leading dash')).toBe('leading-dash');
  });

  it('cuts at 24 characters without leaving a trailing hyphen', () => {
    const handle = handleFromName('An extremely long bot name for testing');
    expect(handle.length).toBeLessThanOrEqual(24);
    expect(handle.endsWith('-')).toBe(false);
    expect(isValidBotHandle(handle)).toBe(true);
  });

  it('cuts a long name after its last whole word, as the server does', () => {
    expect(handleFromName('Quarterly Earnings Analyst')).toBe('quarterly-earnings');
    expect(handleFromName('Morning Brief Desk')).toBe('morning-brief-desk');
    // A first word longer than a handle is cut at the limit.
    expect(handleFromName('Supercalifragilisticexpialidocious')).toBe('supercalifragilisticexpi');
  });

  it('cleans what a person types into a handle', () => {
    expect(typedHandle('@Market_Brief')).toBe('market-brief');
    expect(typedHandle('a b!c')).toBe('a-bc');
  });

  it('holds the server rule', () => {
    expect(isValidBotHandle('ab')).toBe(true);
    expect(isValidBotHandle('a')).toBe(false);
    expect(isValidBotHandle('-ab')).toBe(false);
    expect(isValidBotHandle('Ab')).toBe(false);
    expect(isValidBotHandle('a'.repeat(25))).toBe(false);
  });
});

describe('conversationBotId', () => {
  it("names the bot of its conversation alone, not of the work it handed off", () => {
    expect(conversationBotId({ bot_id: 'b1', bot_role: 'conversation' })).toBe('b1');
    expect(conversationBotId({ bot_id: 'b1', bot_role: 'work' })).toBeUndefined();
    expect(conversationBotId({ bot_id: null, bot_role: null })).toBeUndefined();
    expect(conversationBotId(null)).toBeUndefined();
  });
});

describe('firstLine', () => {
  it('keeps the first line and shortens a long one at a word', () => {
    expect(firstLine('Watches chips.\nMore detail')).toBe('Watches chips.');
    const long = firstLine('word '.repeat(60), 40);
    expect(long.endsWith('…')).toBe(true);
    expect(long.length).toBeLessThanOrEqual(41);
  });
});

describe('applyBotPatch', () => {
  const bot = {
    bot_id: 'b1', name: 'Remy', handle: 'remy', description: '', reach: 'all', workspace_id: null,
    settings: { work_style: 'hand_off', keeps_description: true }, thread_id: 't1', thread_workspace_id: 'home',
    conversation: null, created_at: '', updated_at: '',
  } satisfies Bot;

  it("makes the description the person's when they save their own words", () => {
    const next = applyBotPatch(bot, { description: 'Tracks DRAM prices.' });
    expect(next.description).toBe('Tracks DRAM prices.');
    expect(next.settings).toEqual({ work_style: 'hand_off', keeps_description: false });
  });

  it('keeps who writes it when the patch says', () => {
    expect(applyBotPatch(bot, { description: 'x', settings: { keeps_description: true } }).settings.keeps_description).toBe(true);
    expect(applyBotPatch(bot, { name: 'Rem' }).settings.keeps_description).toBe(true);
  });

  it('merges a settings patch key by key, as the server does', () => {
    expect(applyBotPatch(bot, { settings: { reply_style: 'one_answer' } }).settings)
      .toEqual({ work_style: 'hand_off', keeps_description: true, reply_style: 'one_answer' });
  });
});

describe('revertBotPatch', () => {
  const bot = {
    bot_id: 'b1', name: 'Remy', handle: 'remy', description: '', reach: 'all', workspace_id: null,
    settings: { keeps_description: true }, thread_id: 't1', thread_workspace_id: 'home',
    conversation: null, created_at: '', updated_at: '',
  } satisfies Bot;

  it('puts back only what the refused patch changed, so a save made meanwhile stands', () => {
    const refused = { description: 'Tracks DRAM prices.' };
    const accepted = { name: 'Rem', settings: { reply_style: 'one_answer' as const } };
    const shown = applyBotPatch(applyBotPatch(bot, refused), accepted);
    expect(revertBotPatch(shown, bot, refused)).toEqual(applyBotPatch(bot, accepted));
  });

  it('leaves a field another save has moved since', () => {
    const shown = applyBotPatch(applyBotPatch(bot, { name: 'Rem' }), { name: 'Remy B' });
    expect(revertBotPatch(shown, bot, { name: 'Rem' }).name).toBe('Remy B');
  });

  it('drops a setting the patch added', () => {
    const patch = { settings: { work_style: 'in_chat' as const } };
    expect(revertBotPatch(applyBotPatch(bot, patch), bot, patch).settings).toEqual({ keeps_description: true });
  });
});
