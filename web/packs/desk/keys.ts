/**
 * The desk pack's query keys, so one prefix refreshes every read. Apart from
 * the page because the shell's feed handler reads them, and what the shell
 * imports loads with the app.
 */
export const deskKeys = {
  all: ['desk'] as const,
  plans: (status: string) => [...deskKeys.all, 'plans', status] as const,
  prices: (symbols: readonly string[]) => [...deskKeys.all, 'prices', ...symbols] as const,
};
