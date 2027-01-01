/* eslint-disable react-refresh/only-export-components -- entry file, not a module */
import { StrictMode, useEffect } from 'react';
import { createRoot } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import i18n, { initI18n, loadCopy } from '@/i18n';
import { switchLocale } from '@/lib/locale';
import { ThemeProvider, useTheme } from '@/contexts/ThemeContext';
import '@/index.css';
import { DIALOG_CASES } from './dialogCases';
import { answer, refusal } from './dialogFixtures';

/**
 * Dev-only: the app's forms and confirmations, each the REAL component in the
 * tallest state it reaches, over fixture data. One per URL, so a screenshot or
 * a measurement is one address:
 *   /dialogs-preview.html?case=remove-computer&locale=zh-CN&theme=dark
 * With no `case`, the list of them.
 */

const params = new URLSearchParams(window.location.search);
const locale = params.get('locale') === 'zh-CN' ? 'zh-CN' : 'en-US';
document.documentElement.dataset.cardStyle = params.get('style') ?? 'balanced';

// No request leaves the page.
window.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, window.location.origin);
  const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
  const refused = method === 'POST' && refusal(url);
  if (refused) return new Response(JSON.stringify({ detail: refused }), { status: 409, headers: { 'content-type': 'application/json' } });
  const body = answer(url);
  if (body === undefined) console.warn('[dialogs-preview] no fixture for', url.pathname);
  return new Response(JSON.stringify(body === undefined ? { detail: 'preview' } : body), {
    status: body === undefined ? 503 : 200,
    headers: { 'content-type': 'application/json' },
  });
};

const NAMESPACES = ['appUpdate', 'automation', 'bots', 'chatView', 'commandPalette', 'computers', 'dashboard', 'drive', 'filePanel', 'intros', 'knowledge', 'mcp', 'models', 'orders', 'org', 'pageViewer', 'plugins', 'publish', 'settings', 'setup', 'sideChat', 'thisMacFirstRun', 'toolArtifact', 'vault', 'welcome', 'workspaces'];

const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });

function Gallery() {
  const { setTheme } = useTheme();
  useEffect(() => setTheme(params.get('theme') === 'dark' ? 'dark' : 'light'), [setTheme]);
  const id = params.get('case');
  const found = DIALOG_CASES.find((c) => c.id === id);
  if (found) return <>{found.render()}</>;
  return (
    <ul className="flex flex-col gap-1 p-6 text-sm" data-testid="dialog-cases">
      {DIALOG_CASES.map((c) => (
        <li key={c.id}><a className="underline" href={`?case=${c.id}`}>{c.id}</a></li>
      ))}
    </ul>
  );
}

void initI18n()
  .then(() => switchLocale(i18n, locale))
  .then(() => loadCopy(NAMESPACES))
  .then(() =>
    createRoot(document.getElementById('root')!).render(
      <StrictMode>
        <QueryClientProvider client={queryClient}>
          <ThemeProvider>
            <MemoryRouter>
              <Gallery />
            </MemoryRouter>
          </ThemeProvider>
        </QueryClientProvider>
      </StrictMode>,
    ),
  );
