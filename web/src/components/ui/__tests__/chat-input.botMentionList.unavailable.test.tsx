/** A workspace's bot this chat may not reach is greyed in the `@` menu with one note per reason, in its home workspace's name. */
import { describe, expect, it } from 'vitest';
import { cleanup, render, screen } from '@testing-library/react';
import type { BotUnavailable } from '@/types/bots';
import { BotMentionList } from '../chat-input.botMentionList';
import { mentionBotMenu, type MentionBot } from '../chat-input.botMentions';

const workspaceBot = (unavailable: BotUnavailable | null, mine = false): MentionBot => ({
  bot_id: 'b-sage', name: 'Sage', handle: 'sage', ownerName: 'Acme', kind: 'workspace', mine, yours: false,
  homeWorkspace: { workspace_id: 'ws-acme', name: 'Research' }, unavailable,
});

const row = (bot: MentionBot) => {
  render(<BotMentionList listRef={null} menu={mentionBotMenu([bot], '', [])} activeIndex={0} onSelect={() => {}} onHover={() => {}} />);
  return document.querySelector('[data-slot=menu-item]') as HTMLElement;
};

const WORDS: [BotUnavailable, string][] = [
  ['kept_inside', 'Research keeps its work inside.'],
  ['outside_calls_off', 'Lives in Research. Call it there.'],
  ['members_bots_off', "Members' bots are off here."],
  ['not_for_you', 'Only people in Research can call it.'],
];

describe('an unavailable workspace bot in the @ menu', () => {
  it.each(WORDS)('says %s in the home workspace\'s name, on a greyed row', (reason, words) => {
    const el = row(workspaceBot(reason));
    expect(screen.getByTestId('bot-mention-note').textContent).toBe(words);
    expect(el.getAttribute('aria-disabled')).toBe('true');
    expect(el.className).toContain('is-blocked');
  });

  it('says where it lives when the server gave no reason, or one this client does not know', () => {
    row(workspaceBot(null));
    expect(screen.getByTestId('bot-mention-note').textContent).toBe('Lives in Research. Call it there.');
    cleanup();
    row(workspaceBot('something_new' as BotUnavailable));
    expect(screen.getByTestId('bot-mention-note').textContent).toBe('Lives in Research. Call it there.');
  });

  it('says which workspace a callable one lives in, and is not greyed', () => {
    const el = row(workspaceBot(null, true));
    expect(screen.getByTestId('bot-mention-note').textContent).toBe('In Research');
    expect(el.getAttribute('aria-disabled')).toBeNull();
  });
});
