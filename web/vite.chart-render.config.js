import { defineConfig } from 'vite'
import path from 'path'
import { reactPlugins } from './scripts/react-plugins.ts'
import { packs } from './scripts/vite-plugins/packs.ts'
import { brand } from './scripts/vite-plugins/brand.ts'
import { copyNamespaces } from './scripts/vite-plugins/copyNamespaces.ts'

/**
 * The chart render page: the app's MarketChart alone, which chartkit loads in
 * the sandbox's headless Chromium to snapshot a chart before it is published
 * (`pnpm build:chart-render`). A build of its own, so nothing here reaches the
 * app's bundle or its first-load budget.
 *
 * It lands beside chartkit's Python (gitignored), which ships it into every
 * sandbox with the internal packages. Relative asset paths, because the driver
 * serves it from disk under an origin of its own. `.env` files are not read:
 * the page talks to no backend (every request is answered by the driver), and
 * oss mode keeps the auth client out.
 */
export default defineConfig({
  base: './',
  // The app's public/ files (logos, headers) have no use in a chart.
  publicDir: false,
  envDir: false,
  define: {
    'import.meta.env.VITE_HOST_MODE': JSON.stringify('oss'),
    'import.meta.env.VITE_API_BASE_URL': JSON.stringify(''),
    // The page routes nothing, and the link check would refuse a product's
    // opening page that no route of this build takes.
    'import.meta.env.VITE_OPENING': JSON.stringify(''),
  },
  plugins: [
    // No pack: the chart reaches the shell's tables only through a link check
    // (lib/appRoutes), and a pack's routes there would bring every page they
    // load into the output as chunks the page never asks for.
    packs(path.resolve(import.meta.dirname, 'src'), []),
    // The logos the app's modules import, from the brand folder the build's
    // environment names (no .env is read here), the app's own without one.
    brand(process.env.VITE_BRAND_ASSETS, undefined, import.meta.dirname),
    ...reactPlugins(),
    // The page loads the main catalog and finance's marketView and dashboard
    // before it renders (src/chartRender/main.tsx), so its code may read no
    // other namespace. Finance's count though no pack is selected: the chart
    // is finance's code, imported by path.
    copyNamespaces(
      [path.resolve(import.meta.dirname, 'src/locales'), path.resolve(import.meta.dirname, 'src/packs/finance/locales')],
      { entryLoads: ['marketView', 'dashboard'] },
    ),
  ],
  resolve: {
    tsconfigPaths: true,
    alias: [
      // MarketChart is given no comments host here, so its comment UI never
      // draws; the stub returns what the hook does then, and keeps that UI's
      // code and its namespaced copy off the page.
      {
        find: /^(?:\.\.\/hooks|@\/pages\/MarketView\/hooks)\/useChartComments$/,
        replacement: path.resolve(import.meta.dirname, 'src/chartRender/noChartComments.ts'),
      },
    ],
  },
  build: {
    outDir: process.env.CHART_RENDER_OUT_DIR
      || path.resolve(import.meta.dirname, '../libs/chartkit/chartkit/render'),
    emptyOutDir: true,
    // Loaded from disk into one page: a source map would only add weight to every sandbox.
    sourcemap: false,
    reportCompressedSize: false,
    // One page loaded from disk, never over a network: chunk size is not a cost here.
    chunkSizeWarningLimit: 2000,
    rolldownOptions: {
      input: path.resolve(import.meta.dirname, 'chart-render.html'),
    },
  },
})
