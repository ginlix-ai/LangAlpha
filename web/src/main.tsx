import React from 'react'
import ReactDOM from 'react-dom/client'
import { BrowserRouter } from 'react-router'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { ThemeProvider } from './contexts/ThemeContext'
import { AuthProvider } from './contexts/AuthContext'
import App from './App'
import { initI18n } from './i18n'
import './index.css'
// Side-effect import: the modality listeners have to be running before the
// first click, not from whichever overlay happens to load first.
import './lib/inputModality'
import { applyCardStyle, getCardStyle } from './lib/cardStyle'
import { trackVisualViewport } from './lib/visualViewport'
import { trackScrollbars } from './lib/trackScrollbars'
import { Toaster } from './components/ui/toaster'
import { StaleBuildBoundary } from './components/StaleBuildBoundary'
import { captureException, initSentry, reportAbsorbedDomError } from './lib/sentry'
import { isStaleBuildError } from './lib/staleBuild'
import { tolerateTranslatedDom } from './lib/translatedDom'

// Initialize a global QueryClient for data fetching and caching
const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      refetchOnWindowFocus: true, // Auto-refetch when user comes back to the tab
      retry: 1,                   // Retry failed requests once before showing error
      staleTime: 1000 * 60 * 2,   // Data is considered fresh for 2 minutes by default
    },
  },
})

tolerateTranslatedDom(reportAbsorbedDomError)
applyCardStyle(getCardStyle())
trackVisualViewport()
trackScrollbars()
// This module is the entry chunk once built, so its URL names the release.
initSentry(import.meta.url, isStaleBuildError)

// Nothing renders until the active locale's catalog is in, or the first paint
// shows raw keys. A catalog that fails leaves #root to index.html's pre-boot
// recovery (reload, then its dead-end notice), handed over explicitly since
// its listeners miss some failures, such as a catalog on another origin.
// Rendering anyway would run markBooted(), which resets that recovery's
// attempt count and turns its bounded reload into a loop.
// A render error a boundary caught never reaches the global handlers, so the
// root hands it to Sentry itself, and still logs it as React would.
void initI18n().then(() => ReactDOM.createRoot(document.getElementById('root')!, {
  onCaughtError: (error, info) => {
    console.error(error, info.componentStack)
    captureException(error)
  },
}).render(
  <QueryClientProvider client={queryClient}>
    {/* The router's default lands a navigation in a React transition, which any
        other update interrupts and starts over. A streaming chat, on screen or
        kept behind it, updates every frame, so a click in the sidebar did
        nothing until React's five second limit forced it through. */}
    <BrowserRouter useTransitions={false}>
      <ThemeProvider>
        <AuthProvider>
          {/* Wraps App only, deliberately not the providers: Toaster has to stay
              OUTSIDE, or a caught error unmounts the very thing that renders the
              recovery toast and the notice is a silent no-op. */}
          <StaleBuildBoundary>
            <App />
          </StaleBuildBoundary>
          <Toaster />
        </AuthProvider>
      </ThemeProvider>
    </BrowserRouter>
  </QueryClientProvider>,
), (error: unknown) => {
  console.error(error)
  window.__LA_RECOVER__?.('resource')
})
