import path from 'node:path'
import { defineConfig } from 'vite'
import app from './vite.config.js'

/**
 * Builds the dialog gallery (dialogs-preview.html), for the browser tests that
 * measure it on builds (playwright.config.js). It is a build of its own rather
 * than a second page of the app's, so the app those tests run is the one that
 * ships. Never deployed.
 */

// What these write or check is index.html's: its boot scripts, its first load.
const FOR_THE_APP_PAGE = new Set([
  'la-version-manifest', 'la-locale-preload', 'la-copy-namespaces', 'la-frame-policy', 'la-auth-preconnect', 'la-minify-index-html',
])

export default defineConfig(async (env) => {
  const { plugins = [], build: _build, ...config } = await app(env)
  return {
    ...config,
    plugins: plugins.flat().filter((plugin) => !(plugin && 'name' in plugin && FOR_THE_APP_PAGE.has(plugin.name))),
    build: { rolldownOptions: { input: path.resolve(import.meta.dirname, 'dialogs-preview.html') } },
  }
})
