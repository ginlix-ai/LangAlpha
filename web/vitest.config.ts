import { availableParallelism } from 'node:os';
import { defineConfig } from 'vitest/config';
import { reactPlugins } from './scripts/react-plugins.ts';
import { monacoVersionDefine } from './scripts/monaco-version.ts';
import { packs } from './scripts/vite-plugins/packs.ts';
import { REPO_PACK_ROOTS } from './scripts/vite-plugins/packRoots.ts';
import { brand } from './scripts/vite-plugins/brand.ts';

// Date tests pin local-day boundaries, and on a UTC host (CI) the local and the
// UTC date agree, so a bug that mixes them up passes there. A zone west of UTC
// splits them. An explicit TZ still wins, to try another zone.
process.env.TZ ||= 'America/Los_Angeles';

// A pack kept outside src/ has its tests beside it, run whatever a build selects.
const TEST_FILES = [
  'src/**/*.test.{ts,tsx}',
  ...REPO_PACK_ROOTS.filter((root) => !root.startsWith('src/')).map((root) => `${root}/**/*.test.{ts,tsx}`),
];
const EXCLUDE = ['e2e/**', 'node_modules/**'];

// jsdom files a vm pool cannot run. There the global is a real jsdom Window:
// `window` and `location` cannot be redefined on it, and it lacks Node globals
// such as ReadableStream that forks keep beside jsdom.
const FORKS_FILES = [
  // Replace window.location to watch a full-page navigation.
  'src/pages/Login/__tests__/AuthConfirm.handoff.test.tsx',
  'src/pages/Plugins/__tests__/McpServers.test.tsx',
  'src/pages/Plugins/__tests__/brokerageSurface.test.tsx',
  'src/pages/ChatAgent/components/workspaceSettings/__tests__/ConnectorsTab.test.tsx',
  'src/lib/__tests__/setupReturn.test.ts',
  'src/pages/Setup/__tests__/SetupWizard.return.test.tsx',
  'src/pages/Setup/steps/__tests__/connectReturn.test.tsx',
  'src/components/__tests__/HostedSignInGate.test.tsx',
  'src/pages/Onboarding/__tests__/GettingStarted.desktop.test.tsx',
  'src/pages/Login/__tests__/AuthConfirm.hostedSignIn.test.tsx',
  'src/lib/__tests__/accountSwitch.test.ts',
  // Replaces `window` itself to install the desktop bridge.
  'src/lib/__tests__/desktop.test.ts',
  // Need ReadableStream: three load jsdom themselves (its undici reads it at
  // import), the other builds an SSE body from one.
  'src/lib/__tests__/staleBuildPreBoot.test.ts',
  'src/lib/__tests__/staleBuildPreBoot.minified.test.ts',
  'src/lib/__tests__/localePreload.test.ts',
  'src/pages/ChatAgent/hooks/__tests__/useWarmWorkspaceSandbox.test.tsx',
];

export default defineConfig({
  // Finance whatever VITE_PACKS says: the suite's fixtures are finance's, and
  // the no-pack product is checked by `pnpm build:no-packs` and its e2e run.
  // Every root the repository keeps packs in, whatever VITE_PACK_ROOTS says.
  // The app's own art whatever VITE_BRAND_ASSETS says, for the same reason.
  plugins: [packs(`${import.meta.dirname}/src`, ['finance'], REPO_PACK_ROOTS), brand(undefined, undefined, import.meta.dirname), ...reactPlugins()],
  define: monacoVersionDefine(import.meta.dirname),
  test: {
    // LangAlpha's name, pages and opening whatever .env or the shell says, as
    // the packs and art above: the suite's copy and links are LangAlpha's.
    // Empty is the default for the name and the opening; for a page it means
    // the product has none, so those carry LangAlpha's addresses.
    env: {
      VITE_BRAND_NAME: '',
      VITE_OPENING: '',
      VITE_DOCS_URL: 'https://docs.langalpha.ai',
      VITE_DOWNLOAD_URL: 'https://langalpha.ai/download',
    },
    globals: true,
    // A vm worker keeps every file's module graph until its heap reaches this,
    // then restarts. The default is total memory / workers, which on a 16 GB,
    // 4-CPU CI runner lets three workers grow toward all 16 GB. At 1 GB a
    // 3-worker run peaks near 4 GB (7 GB uncapped) at the same wall time.
    // Read from the root config only.
    vmMemoryLimit: '1GB',
    // Each worker fills that 1 GB, and Vitest starts one per core but one: 15 GB
    // on a 16-core machine, where 8 take 9 GB and about as long. A smaller
    // machine keeps Vitest's own count, which halves in watch mode.
    maxWorkers: availableParallelism() > 9 ? 8 : undefined,
    projects: [
      {
        extends: true,
        test: {
          // A vm worker loads jsdom and compiles each module once, then gives
          // every file a fresh context. Forks pay both again per file.
          name: 'jsdom',
          environment: 'jsdom',
          pool: 'vmThreads',
          include: TEST_FILES,
          exclude: [...EXCLUDE, ...FORKS_FILES],
          setupFiles: ['./src/test/setup.ts'],
        },
      },
      {
        extends: true,
        test: {
          // Named to sort first: Vitest queues projects by name, and started
          // last these files ran up to 5x slower and set the run's tail.
          name: 'forks',
          environment: 'jsdom',
          pool: 'forks',
          include: FORKS_FILES,
          setupFiles: ['./src/test/setup.ts'],
        },
      },
    ],
  },
  resolve: {
    tsconfigPaths: true,
  },
});
