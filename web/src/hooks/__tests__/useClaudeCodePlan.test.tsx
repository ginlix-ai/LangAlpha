/**
 * What Claude Code turns do at a Claude plan's limit, read from and written
 * to `other_preference.claude_code_plan_out`. Stop is the default, so any
 * other value reads as Stop and choosing Stop deletes the key.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';

const h = vi.hoisted(() => ({ other: undefined as Record<string, unknown> | undefined, mutateAsync: vi.fn() }));

vi.mock('../usePreferences', () => ({ usePreferences: () => ({ preferences: { other_preference: h.other } }) }));
vi.mock('../useUpdatePreferences', () => ({ useUpdatePreferences: () => ({ mutateAsync: h.mutateAsync }) }));

import { userLocalStorage } from '@/lib/userStorage';
import { hidePlanNearing, useNearingHidden, usePlanOut } from '../useClaudeCodePlan';

let client: QueryClient;
const render = () => renderHook(() => usePlanOut(), {
  wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
});

describe('usePlanOut', () => {
  beforeEach(() => {
    h.other = undefined;
    h.mutateAsync.mockReset();
    client = new QueryClient();
  });

  it('reads Stop unless usage credits were chosen', () => {
    expect(render().result.current.planOut).toBe('stop');
    h.other = { claude_code_plan_out: 'always' };
    expect(render().result.current.planOut).toBe('stop');
    h.other = { claude_code_plan_out: 'credits' };
    expect(render().result.current.planOut).toBe('credits');
  });

  it('saves usage credits, and Stop by deleting the key', () => {
    const { result } = render();
    void result.current.set('credits');
    void result.current.set('stop');
    expect(h.mutateAsync.mock.calls).toEqual([
      [{ other_preference: { claude_code_plan_out: 'credits' } }],
      [{ other_preference: { claude_code_plan_out: null } }],
    ]);
  });

  it('reads the Claude Code plan again once either choice is saved, so a hold credits now carry lifts', async () => {
    const invalidate = vi.spyOn(client, 'invalidateQueries');
    const { result } = render();
    h.mutateAsync.mockResolvedValue({});
    await result.current.set('credits');
    await result.current.set('stop');
    expect(invalidate.mock.calls).toEqual([
      [{ queryKey: queryKeys.features.claudeCode() }],
      [{ queryKey: queryKeys.features.claudeCode() }],
    ]);
    invalidate.mockClear();
    h.mutateAsync.mockRejectedValue(new Error('offline'));
    await expect(result.current.set('credits')).rejects.toThrow('offline');
    expect(invalidate).not.toHaveBeenCalled();
  });
});

describe('hiding a plan nearing', () => {
  const week = { window: 'seven_day' as const, used: 0.96, resetsAt: '2026-12-08T23:00:00Z' };
  const five = { window: 'five_hour' as const, used: 0.97, resetsAt: '2026-12-05T06:00:00Z' };
  const hidden = (near: typeof week | typeof five) => {
    const { result } = renderHook(() => useNearingHidden());
    return { get current() { return result.current(near); } };
  };

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(Date.parse('2026-12-05T03:00:00Z'));
    userLocalStorage.removeItem('claude-plan-nearing-hidden');
  });

  it("keeps each window's hidden until its own reset, so hiding one never brings back the other", () => {
    const weekHidden = hidden(week);
    act(() => hidePlanNearing(week.window, week.resetsAt));
    act(() => hidePlanNearing(five.window, five.resetsAt));
    expect(weekHidden.current).toBe(true);
    expect(hidden(five).current).toBe(true);
    expect(hidden({ ...week, resetsAt: '2026-12-15T23:00:00Z' }).current).toBe(false);
  });

  it("keeps another Claude account's nearing of the same window hidden", () => {
    const other = { ...five, resetsAt: '2026-12-05T07:30:00Z' };
    act(() => hidePlanNearing(five.window, five.resetsAt));
    act(() => hidePlanNearing(other.window, other.resetsAt));
    expect(hidden(five).current).toBe(true);
    expect(hidden(other).current).toBe(true);
  });

  it('drops a hidden nearing once its window has reset', () => {
    act(() => hidePlanNearing(five.window, five.resetsAt));
    vi.setSystemTime(Date.parse('2026-12-05T07:00:00Z'));
    const next = { ...five, resetsAt: '2026-12-05T12:00:00Z' };
    act(() => hidePlanNearing(next.window, next.resetsAt));
    expect(JSON.parse(userLocalStorage.getItem('claude-plan-nearing-hidden') ?? '{}')).toEqual({ five_hour: [next.resetsAt], seven_day: [] });
  });

  it('reads a malformed window as nothing hidden there, and hides over it', () => {
    userLocalStorage.setItem('claude-plan-nearing-hidden', JSON.stringify({ five_hour: {}, seven_day: [week.resetsAt] }));
    expect(hidden(five).current).toBe(false);
    expect(hidden(week).current).toBe(true);
    act(() => hidePlanNearing(five.window, five.resetsAt));
    expect(hidden(five).current).toBe(true);
  });
});
