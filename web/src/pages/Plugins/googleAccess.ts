/**
 * Whether a server is Google's own. Disconnecting or removing one leaves its
 * access standing at Google (`revoke_at_server`), so the user is told where to
 * end it.
 */
export function atGoogle(url?: string | null): boolean {
  return /^https:\/\/([\w-]+\.)*googleapis\.com(:\d+)?(\/|$)/i.test(url ?? '');
}

/** Whether removing this server leaves a sign-in standing at Google. */
export function leavesGoogleAccess(server?: {
  url?: string | null;
  oauth_status?: string | null;
}): boolean {
  return !!server?.oauth_status && atGoogle(server.url);
}
