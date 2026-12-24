import { defineConfig, loadEnv } from 'vite'
import { reactPlugins } from './scripts/react-plugins.ts'
import path from 'path'
import { criticalPathGroups } from './scripts/chunking.ts'
import { copyNamespaces } from './scripts/vite-plugins/copyNamespaces.ts'
import { framePolicy } from './scripts/vite-plugins/framePolicy.ts'
import { packNamespaceDirs, packs, selectedPacks } from './scripts/vite-plugins/packs.ts'
import { packRoots } from './scripts/vite-plugins/packRoots.ts'
import { accountPortalOrigin } from './src/lib/framePolicy.ts'
import { authJsStubs } from './scripts/vite-plugins/authJsStubs.ts'
import { authPreconnect } from './scripts/vite-plugins/authPreconnect.ts'
import { brand } from './scripts/vite-plugins/brand.ts'
import { localePreload } from './scripts/locale-preload.ts'
import { minifyIndexHtml } from './scripts/vite-plugins/minifyIndexHtml.ts'
import { moduleMap } from './scripts/vite-plugins/moduleMap.ts'
import { monacoVersionDefine } from './scripts/monaco-version.ts'
import { pdfjsData } from './scripts/vite-plugins/pdfjsData.ts'
import { sentrySourcemaps } from './scripts/vite-plugins/sentrySourcemaps.ts'
import { skipEntryPreload } from './scripts/vite-plugins/skipEntryPreload.ts'
import { versionManifest } from './scripts/vite-plugins/versionManifest.ts'

// https://vitejs.dev/config/
export default defineConfig(({ command, mode }) => {
  // Load VITE_-prefixed vars from .env files (.env, .env.local, …) so they can
  // be seeded on disk instead of passed inline. loadEnv also merges matching
  // process.env entries, so `VITE_FOO=bar pnpm dev` keeps working too.
  const env = loadEnv(mode, process.cwd())
  const backendTarget = env.VITE_PROXY_BACKEND || 'http://localhost:8000'
  // Only honor a well-formed port; a non-numeric VITE_HMR_CLIENT_PORT would
  // otherwise yield NaN and silently break the HMR socket.
  const hmrClientPort = Number(env.VITE_HMR_CLIENT_PORT)
  const portalOrigin = accountPortalOrigin(env.VITE_HOST_MODE, env.VITE_PLATFORM_URL)
  const hasHmrClientPort = Number.isFinite(hmrClientPort) && hmrClientPort > 0
  // The packs this build carries: VITE_PACKS as a comma list, finance when
  // unset, none when set empty.
  const packNames = selectedPacks(env.VITE_PACKS)
  // Where they are found: VITE_PACK_ROOTS as a comma list of folders under
  // web/, src/packs when unset.
  const roots = packRoots(env.VITE_PACK_ROOTS)
  const src = path.resolve(import.meta.dirname, 'src')
  // Extra Host headers the dev server accepts, for tunnels (ngrok, Cloudflare)
  // that front it under their own hostname. Comma-separated — kept in .env so a
  // tunnel host never needs a local edit to this file.
  const allowedHosts = (env.VITE_DEV_ALLOWED_HOSTS || '')
    .split(',')
    .map((host) => host.trim())
    .filter(Boolean)

  return {
    base: env.VITE_CDN_BASE || '/',
    define: monacoVersionDefine(import.meta.dirname),
    plugins: [
      packs(src, packNames, roots),
      // The product's title and art: VITE_BRAND_ASSETS names a folder of logos,
      // the app's own where it names none.
      brand(env.VITE_BRAND_ASSETS, env.VITE_BRAND_NAME, import.meta.dirname),
      ...reactPlugins(),
      versionManifest(),
      skipEntryPreload(),
      pdfjsData(import.meta.dirname),
      localePreload(path.resolve(import.meta.dirname, 'src/locales')),
      copyNamespaces([path.join(src, 'locales'), ...packNamespaceDirs(src, packNames, roots)]),
      // Read from the same variable the API client is built with, so the policy
      // names the origin the app's API frames really load from.
      // The account portal's pages open framed in Settings, so an absolute
      // portal joins the frame policy; a path-shaped one is the app's own origin.
      framePolicy(env.VITE_API_BASE_URL, portalOrigin ? [portalOrigin] : []),
      authPreconnect(env.VITE_HOST_MODE, env.VITE_SUPABASE_URL),
      // The auth client's admin, WebAuthn and Ethereum modules, and ssr's
      // cookie parser, which nothing the app calls reaches.
      authJsStubs(import.meta.dirname),
      // Read with the SENTRY_ prefix, which never reaches the client the way
      // VITE_ does: the token stays in the build.
      ...sentrySourcemaps(loadEnv(mode, process.cwd(), ['SENTRY_', 'VITE_SENTRY_']), command),
      moduleMap(process.env.MODULE_MAP, import.meta.dirname),
      // Last, so it sees what every other plugin wrote into index.html.
      minifyIndexHtml(),
    ],
    resolve: {
      // `@/` and the tests' `@e2e/` come from the tsconfig projects' `paths`,
      // each file resolving through the project that owns it.
      tsconfigPaths: true,
      alias: [
        // pdf.js 6's default build calls Map#getOrInsertComputed and Math.sumPrecise
        // unguarded (Chrome 145, Safari 26.2, Firefox 144). Its legacy build carries
        // the polyfills. The regex matches only react-pdf's bare import; the viewer
        // takes the matching legacy worker by path.
        { find: /^pdfjs-dist$/, replacement: 'pdfjs-dist/legacy/build/pdf.mjs' },
      ],
    },
    build: {
      rolldownOptions: {
        // Explicit single entry: dev-only harness pages (e.g. intro-preview.html)
        // must never ship in the production build, even if a future Vite version
        // or multi-page config change starts picking up root .html files.
        input: path.resolve(import.meta.dirname, 'index.html'),
        output: {
          // Chunk groups and their priorities: scripts/chunking.ts.
          codeSplitting: { groups: criticalPathGroups },
        },
      },
    },
    server: {
      host: '127.0.0.1',
      // Unset leaves Vite's default host checking in place.
      allowedHosts: allowedHosts.length ? allowedHosts : undefined,
      watch: {
        // The docker-compose pnpm store volume sits inside the project root and
        // holds ~40k files; watching it costs one inotify watch per file, enough
        // to exhaust a Linux host's per-user limit.
        ignored: ['**/.pnpm-store/**'],
      },
      // When served behind the nginx dev proxy (oss.localhost etc.), the HMR
      // WebSocket must dial the proxy port, not the Vite port. Seed
      // VITE_HMR_CLIENT_PORT (e.g. =80) in .env.local, or pass it inline.
      // Unset leaves Vite's default HMR behavior untouched (dev-only; ignored
      // by `vite build`).
      //
      // `path` moves the HMR socket off "/" so it doesn't collide with the
      // proxy's `location = /` session redirect (/ → /home|/app), which would
      // 302 the upgrade and surface as "WebSocket closed without opened". The
      // non-root path falls through nginx's `location /` to this Vite server.
      hmr: hasHmrClientPort
        ? { clientPort: hmrClientPort, path: '/vite-hmr' }
        : undefined,
      proxy: {
        '/api/v1': {
          target: backendTarget,
          changeOrigin: true,
        },
        '/ws/v1': {
          target: backendTarget.replace(/^http/, 'ws'),
          ws: true,
        },
      },
      // `cors` stays at Vite's default, which answers only loopback origins,
      // `*.localhost` included (the dev proxy's worktree hosts). `true` let any
      // page open in the developer's browser read this server's responses.
    },
  }
})
