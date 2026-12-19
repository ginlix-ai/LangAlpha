import type { Brokerage } from '@/pages/ChatAgent/utils/api';

/**
 * The brokerage a server address belongs to, matched on host. Apart from
 * `brokerages.ts`, because the nav asks it on every page
 * (`useConnectedBrokerage`) and the rest of that module is the Plugins page's.
 *
 * Host and not the full URL: a row is the user's to edit once it exists, and
 * moving to a sibling path on the same vendor host keeps every reason the
 * vendor quirks applied. A different host is a different server, and claiming
 * a vendor's constraints for it would be a guess.
 */
export function brokerageForUrl(
  url: string | null | undefined,
  brokerages: readonly Brokerage[],
): Brokerage | null {
  if (!url) return null;
  const host = hostOf(url);
  if (!host) return null;
  return brokerages.find((b) => hostOf(b.url) === host) ?? null;
}

function hostOf(url: string): string | null {
  try {
    // Without the root's trailing dot, as the server reads a host: it holds
    // `agent.example.com.` to the vendor's rules, so the row is drawn as one.
    return new URL(url).hostname.toLowerCase().replace(/\.$/, '');
  } catch {
    return null;
  }
}
