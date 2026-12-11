/**
 * The calls pack's query keys, so one prefix refreshes every read. A module of
 * their own because the shell's feed handlers read them, and what the shell
 * imports loads with the app rather than with the page.
 */
export const callsKeys = {
  all: ['calls'] as const,
  status: () => [...callsKeys.all, 'status'] as const,
  meetings: () => [...callsKeys.all, 'meetings'] as const,
  meeting: (id: string) => [...callsKeys.meetings(), id] as const,
  calendar: (start: string, end: string) => [...callsKeys.all, 'calendar', start, end] as const,
  calendars: () => [...callsKeys.all, 'calendar'] as const,
  preferences: () => [...callsKeys.all, 'preferences'] as const,
  companies: (q: string) => [...callsKeys.all, 'companies', q] as const,
  calls: (symbol: string) => [...callsKeys.all, 'calls', symbol] as const,
  summaries: () => [...callsKeys.all, 'summaries'] as const,
  summary: (id: string) => [...callsKeys.summaries(), id] as const,
};
