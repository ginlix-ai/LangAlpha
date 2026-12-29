/**
 * Entry of the chart render page (`chart-render.html`, built apart from the app
 * by `vite.chart-render.config.js` and shipped with chartkit into the sandbox).
 * Theme, locale and chart settings go where the app reads them (localStorage,
 * the `locale` cookie) before anything mounts, so the chart starts as the user's would.
 */
import ReactDOM from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

import { ThemeProvider } from '@/contexts/ThemeContext';
import i18n, { initI18n } from '@/i18n';
import { applyCardStyle } from '@/lib/cardStyle';
import { seedChartSettings } from '@/pages/MarketView/utils/chartSettings';
import '@/index.css';

import { ChartRenderApp } from './ChartRenderApp';
import { loadFonts } from './fonts';
import { readPayload } from './payload';

const status = { mounted: false, error: null as string | null };
window.__LA_CHART_RENDER_STATUS__ = status;

async function boot(): Promise<void> {
  const payload = readPayload(window.__LA_CHART_RENDER__);
  localStorage.setItem('theme', payload.theme);
  if (payload.settings) seedChartSettings(payload.settings);
  document.documentElement.setAttribute('data-theme', payload.theme);
  // The app's default card style; with no attribute the page would draw Terminal.
  applyCardStyle('balanced');
  document.cookie = `locale=${payload.locale}; path=/`;
  document.body.style.margin = '0';
  // The chart's own copy and the dashboard's embed words it draws are finance's
  // namespaces, which nothing else on this page loads; the build holds the page
  // to reading no other (`entryLoads` in vite.chart-render.config.js).
  const zh = payload.locale === 'zh-CN';
  const [, , marketView, dashboard] = await Promise.all([
    initI18n(),
    loadFonts(),
    zh ? import('@/packs/finance/locales/marketView/zh-CN.json') : import('@/packs/finance/locales/marketView/en-US.json'),
    zh ? import('@/packs/finance/locales/dashboard/zh-CN.json') : import('@/packs/finance/locales/dashboard/en-US.json'),
  ]);
  i18n.addResourceBundle(payload.locale, 'marketView', marketView.default);
  i18n.addResourceBundle(payload.locale, 'dashboard', dashboard.default);
  // No refetching: a snapshot is one frame of one answer.
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false, staleTime: Infinity } },
  });
  ReactDOM.createRoot(document.getElementById('root')!).render(
    <QueryClientProvider client={queryClient}>
      <ThemeProvider>
        <ChartRenderApp payload={payload} />
      </ThemeProvider>
    </QueryClientProvider>,
  );
  status.mounted = true;
}

boot().catch((err: unknown) => {
  status.error = err instanceof Error ? err.message : String(err);
  console.error(err);
});
