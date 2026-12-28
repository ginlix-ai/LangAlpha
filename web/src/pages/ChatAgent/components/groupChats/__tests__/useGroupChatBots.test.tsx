/**
 * Which bots of a group chat the composer offers: the person's own while
 * they may use bots, a teammate's while its owner lets others call it (with
 * no bots of the person's own needed), and the rest shown as not callable.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import type { SeatedBot } from '@/types/bots';

const h = vi.hoisted(() => ({
  act: true,
  switchOn: true,
  here: [] as SeatedBot[],
}));

vi.mock('@/hooks/useBotSeats', () => ({
  useChatBots: () => ({
    access: { read: true, act: h.act },
    switchOn: h.switchOn,
    here: h.here,
    others: [],
    ownCount: 0,
    isPending: false,
    isError: false,
    refetch: () => {},
  }),
}));
vi.mock('@/hooks/useBots', () => ({ useBots: () => ({ data: [] }) }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'u-me', name: 'Me' } }) }));
vi.mock('@/hooks/useBotOwnerFaces', () => ({ ownerFace: () => null }));

import { useGroupChatBots } from '../useGroupChatBots';

const seated = (bot_id: string, owner: string, more: Partial<SeatedBot> = {}): SeatedBot => ({
  bot_id, name: bot_id, handle: bot_id, owner: { user_id: owner, name: owner },
  mine: owner === 'u-me', added_at: '2026-12-15T09:00:00Z', place: 'workspace', chat_count: 0, ...more,
});

const offered = () => renderHook(() => useGroupChatBots({ workspaceId: 'w-1', threadId: 't-1', posts: [], people: undefined })).result.current;

beforeEach(() => {
  h.act = true;
  h.switchOn = true;
  h.here = [seated('ada', 'u-me', { callable: true }), seated('cal', 'u-bo', { callable: true }), seated('rex', 'u-bo', { callable: false }), seated('old', 'u-bo')];
});

describe('useGroupChatBots', () => {
  it("offers the person's own and a teammate's its owner lets them call, the rest not callable", () => {
    const { mentionBots, canCall } = offered();
    expect(canCall).toBe(true);
    expect(mentionBots.map((b) => [b.handle, b.mine, !!b.yours])).toEqual([
      ['ada', true, true], ['cal', true, false], ['rex', false, false], ['old', false, false],
    ]);
  });

  it("carries who set the rule that closes a teammate's bot, and nothing where its owner does", () => {
    h.here = [seated('rex', 'u-bo', { callable: false, denied_by: 'organization' }), seated('cal', 'u-bo', { callable: false, denied_by: null })];
    expect(offered().mentionBots.map((b) => [b.handle, b.deniedBy])).toEqual([['rex', 'organization'], ['cal', undefined]]);
  });

  it("offers a teammate's callable bot to a person with no bots of their own, and none of theirs", () => {
    h.act = false;
    const { mentionBots, canCall } = offered();
    expect(canCall).toBe(true);
    expect(mentionBots.map((b) => [b.handle, b.mine])).toEqual([['cal', true], ['rex', false], ['old', false]]);
  });

  it('offers nothing to call to a person with no bots of their own where no owner lets them', () => {
    h.act = false;
    h.here = [seated('rex', 'u-bo', { callable: false })];
    const { mentionBots, canCall } = offered();
    expect(canCall).toBe(false);
    expect(mentionBots).toEqual([]);
  });

  it("offers a workspace's bot as its workspace's, by the home workspace's name where the server gives it apart", () => {
    h.act = false;
    h.here = [
      seated('sage', 'h-acme', { owner: { user_id: 'h-acme', name: 'Acme' }, kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' }, callable: true }),
      seated('ledger', 'h-desk', { owner: { user_id: 'h-desk', name: null }, kind: 'workspace', home_workspace: { workspace_id: 'ws-desk', name: 'Desk' }, callable: true }),
    ];
    const { mentionBots, canCall } = offered();
    expect(canCall).toBe(true);
    expect(mentionBots.map((b) => [b.handle, b.kind, b.ownerName, b.owner?.name, b.mine, !!b.yours])).toEqual([
      ['sage', 'workspace', 'Acme', 'Acme', true, false],
      ['ledger', 'workspace', 'Desk', 'Desk', true, false],
    ]);
  });

  it("offers a workspace's bot while the members' bots switch is off, and not a person's", () => {
    h.switchOn = false;
    h.here = [
      seated('cal', 'u-bo', { callable: true }),
      seated('sage', 'h-acme', { kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' }, callable: true }),
    ];
    const { mentionBots, canCall, count } = offered();
    expect(canCall).toBe(true);
    expect(mentionBots.map((b) => b.handle)).toEqual(['sage']);
    expect(count).toBe(1);
  });

  it("shows a workspace's bot this chat may not reach greyed with why, even where nothing is callable", () => {
    h.switchOn = false;
    h.here = [seated('sage', 'h-acme', { kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' }, callable: false, unavailable: 'kept_inside' })];
    const { mentionBots, canCall } = offered();
    expect(canCall).toBe(false);
    expect(mentionBots.map((b) => [b.handle, b.mine, b.unavailable])).toEqual([['sage', false, 'kept_inside']]);
  });
});
