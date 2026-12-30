/**
 * The moment a bot that keeps its own description first writes one: a turn's
 * end reads the bot again a few times while it is still empty, and the
 * description arriving is said once, with Review opening its settings.
 */
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';
import type { Bot } from '@/types/bots';
import { useBotDescriptionNotice } from '../useBotDescriptionNotice';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
import { toast } from '@/components/ui/use-toast';
const mockToast = vi.mocked(toast);

const empty = makeBot({ name: 'Remy', description: '', settings: { keeps_description: true } });
const chatOf = (bot: Bot) => ({ botId: bot.bot_id, bot, name: bot.name, groupChat: null });

function setup(initial: Bot) {
  const client = botsClient({ bots: [initial] });
  const invalidate = vi.spyOn(client, 'invalidateQueries').mockResolvedValue();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}><MemoryRouter>{children}</MemoryRouter></QueryClientProvider>
  );
  const hook = renderHook(({ bot, running }) => useBotDescriptionNotice(chatOf(bot), running), {
    wrapper, initialProps: { bot: initial, running: false },
  });
  const listReads = () => invalidate.mock.calls.filter(([f]) => JSON.stringify(f?.queryKey) === JSON.stringify(queryKeys.bots.list())).length;
  return { ...hook, listReads };
}

describe('useBotDescriptionNotice', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers();
  });
  afterEach(() => vi.useRealTimers());

  it('reads the bot again over the half minute after a turn ends, then stops', () => {
    const { rerender, listReads } = setup(empty);
    rerender({ bot: empty, running: true });
    rerender({ bot: empty, running: false });
    act(() => { vi.advanceTimersByTime(0); });
    expect(listReads()).toBe(1);
    act(() => { vi.advanceTimersByTime(60_000); });
    expect(listReads()).toBe(4);
  });

  it('says once that the description was written', () => {
    const { rerender } = setup(empty);
    const written = { ...empty, description: 'Tracks DRAM and NAND prices.' };
    rerender({ bot: written, running: false });
    expect(mockToast).toHaveBeenCalledTimes(1);
    expect(mockToast.mock.calls[0][0]).toMatchObject({
      title: "Remy wrote down what it's for",
      description: 'Tracks DRAM and NAND prices.',
    });
    rerender({ bot: { ...written, description: 'Tracks DRAM, NAND and HBM prices.' }, running: false });
    expect(mockToast).toHaveBeenCalledTimes(1);
  });

  it('stays quiet for a bot whose description is already written or is the person’s', () => {
    const own = makeBot({ settings: { keeps_description: false } });
    const { rerender, listReads } = setup(own);
    rerender({ bot: own, running: true });
    rerender({ bot: own, running: false });
    act(() => { vi.advanceTimersByTime(60_000); });
    expect(listReads()).toBe(0);
    // The person wrote it themselves while it was waiting: not news.
    const waiting = setup(empty);
    waiting.rerender({ bot: { ...empty, description: 'Mine.', settings: { keeps_description: false } }, running: false });
    expect(mockToast).not.toHaveBeenCalled();
  });
});
