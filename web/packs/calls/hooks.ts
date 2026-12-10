import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import {
  createAutomation,
  deleteAutomation,
  listAutomations,
  pauseAutomation,
  resumeAutomation,
  triggerAutomation,
} from '@/pages/Automations/utils/api';
import type { Automation, AutomationPayload } from '@/types/automation';
import * as calls from './api';
import { BRIEFING_TAG, type BriefingSpec } from './briefings';
import { callsKeys } from './keys';

export function useCallsStatus() {
  return useQuery({ queryKey: callsKeys.status(), queryFn: calls.getStatus, staleTime: 5 * 60_000 });
}

export function useMeetings() {
  return useQuery({ queryKey: callsKeys.meetings(), queryFn: calls.listMeetings, staleTime: 30_000 });
}

export function useMeeting(id: string | null) {
  return useQuery({
    queryKey: callsKeys.meeting(id ?? ''),
    queryFn: () => calls.getMeeting(id as string),
    enabled: !!id,
  });
}

export function useCalendar(start: string, end: string) {
  return useQuery({
    queryKey: callsKeys.calendar(start, end),
    queryFn: () => calls.getCalendar(start, end),
    staleTime: 60_000,
    placeholderData: (previous) => previous,
  });
}

export function usePreferences() {
  return useQuery({ queryKey: callsKeys.preferences(), queryFn: calls.getPreferences, staleTime: 5 * 60_000 });
}

export function useCompanies(q: string) {
  const query = q.trim();
  return useQuery({
    queryKey: callsKeys.companies(query.toLowerCase()),
    queryFn: () => calls.searchCompanies(query),
    enabled: query.length >= 1,
    staleTime: 10 * 60_000,
  });
}

export function useCallRefs(symbol: string | null) {
  return useQuery({
    queryKey: callsKeys.calls(symbol ?? ''),
    queryFn: () => calls.listCalls(symbol as string),
    enabled: !!symbol,
    staleTime: 10 * 60_000,
  });
}

export function useSummaries() {
  return useQuery({ queryKey: callsKeys.summaries(), queryFn: calls.listSummaries, staleTime: 30_000 });
}

export function useSummary(id: string | null) {
  return useQuery({
    queryKey: callsKeys.summary(id ?? ''),
    queryFn: () => calls.getSummary(id as string),
    enabled: !!id,
  });
}

function useRefreshing<TArgs, TResult>(fn: (args: TArgs) => Promise<TResult>, keys: readonly (readonly unknown[])[]) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: fn,
    onSettled: () => Promise.all(keys.map((queryKey) => queryClient.invalidateQueries({ queryKey }))),
  });
}

export const useExtractMeeting = () =>
  useMutation({ mutationFn: (args: { details: string; timezone: string }) => calls.extractMeeting(args.details, args.timezone) });

export const useBookMeeting = () => useRefreshing(calls.bookMeeting, [callsKeys.meetings(), callsKeys.calendars()]);

export const useAddTranscript = () =>
  useRefreshing((args: { id: string; transcript: string }) => calls.addTranscript(args.id, args.transcript), [
    callsKeys.meetings(),
    callsKeys.calendars(),
  ]);

export const useCancelMeeting = () => useRefreshing(calls.cancelMeeting, [callsKeys.meetings(), callsKeys.calendars()]);

export const useDeleteMeeting = () => useRefreshing(calls.deleteMeeting, [callsKeys.meetings(), callsKeys.calendars()]);

export const useSavePreferences = () =>
  useRefreshing(calls.putPreferences, [callsKeys.preferences(), callsKeys.calendars()]);

export const useSummarize = () => useRefreshing(calls.summarizeCall, [callsKeys.summaries()]);

// ----------------------------------------------------------------------------
// Briefings & Alerts ride the base's automations: a briefing is a cron
// automation whose metadata carries the pack's tag, so it runs, delivers and
// shows in Automations like any other, and the pack keeps no scheduler.

export function useBriefings() {
  return useQuery({
    queryKey: [...queryKeys.automations.lists(), 'calls-briefings'],
    queryFn: async () => {
      const { data } = await listAutomations({ limit: 100 });
      return data.automations.filter((a) => isBriefing(a));
    },
    staleTime: 30_000,
  });
}

export function isBriefing(automation: Automation): boolean {
  const meta = automation.metadata;
  return !!meta && typeof meta === 'object' && BRIEFING_TAG in meta;
}

export function briefingSpec(automation: Automation): BriefingSpec | null {
  const spec = automation.metadata?.[BRIEFING_TAG];
  return spec && typeof spec === 'object' ? (spec as BriefingSpec) : null;
}

function useAutomationMutation<T>(fn: (args: T) => Promise<unknown>) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: fn,
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.automations.all }),
  });
}

export const useCreateBriefing = () =>
  useAutomationMutation(async (payload: AutomationPayload & { metadata: Record<string, unknown> }) => {
    const { data } = await createAutomation(payload);
    return data;
  });

export const useDeleteBriefing = () => useAutomationMutation((id: string) => deleteAutomation(id));
export const usePauseBriefing = () =>
  useAutomationMutation((args: { id: string; paused: boolean }) =>
    args.paused ? pauseAutomation(args.id) : resumeAutomation(args.id),
  );
export const useRunBriefing = () => useAutomationMutation((id: string) => triggerAutomation(id));
