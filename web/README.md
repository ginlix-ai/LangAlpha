# LangAlpha Web

React frontend for LangAlpha — a vibe investing agent with AI-powered research, trading charts, and automated workflows.

## Features

- **Supabase Auth** — OAuth login with session management and protected routes
- **SSE Streaming Chat** — Real-time agent responses with subagent task cards, tool call display, and reasoning blocks
- **React Query Data Layer** — Hierarchical cache key factory with prefix-based invalidation, shared hooks across pages
- **Configurable Dashboard** — Drag-and-drop widget gallery with 30+ widgets (watchlist, portfolio, news, TradingView heatmaps, screeners, ticker tape, mini-chart grid). Per-widget settings persisted to user preferences with Zod schema validation at the boundary, cross-tab sync, and an offline banner when the network drops.
- **TradingView-Style Charting** — Interactive candlestick charts with AI chat sidebar for stock analysis
- **Scheduled Automations** — Create and manage recurring agent tasks with cron scheduling and execution history
- **Document Viewers** — Inline rendering of PDF, Excel, CSV, and HTML artifacts from agent responses
- **Drive** — A folder of your own files that you and the agent both read and edit from any workspace, on its own page and in a tab beside the chat. A file marked as a memo keeps every version with who changed it and why
- **Inline HTML Widgets** — Interactive HTML/SVG visualizations (charts, metric cards, data tables) rendered in sandboxed iframes directly within the chat thread
- **Monaco Code Editor** — Syntax-highlighted code editor for code artifacts
- **Todo Tracking** — Drawer-based task list synced with agent todo updates
- **Dark/Light Theme** — Theme switching with CSS custom properties
- **i18n** — Internationalization with English and Chinese locale support
- **Math Rendering** — KaTeX-based LaTeX math in markdown responses
- **Drag-and-Drop** — Workspace and thread reordering via `@dnd-kit`
- **Public Sharing** — Share chat threads via public `/s/:shareToken` links
- **Settings** — User preferences and API key management
- **OAuth/Codex Integration** — External OAuth connection flows

## Tech Stack

| Category | Libraries |
|----------|-----------|
| Framework | React 19, Vite 8 |
| Routing | React Router 8 |
| State / Fetching | `@tanstack/react-query` 5 |
| UI Components | shadcn/ui (Radix UI + Tailwind primitives) |
| Styling | Tailwind CSS 4, `clsx`, `tailwind-merge`, `class-variance-authority` |
| Animation | Framer Motion 13 |
| Icons | Lucide React |
| Charts | `lightweight-charts` (TradingView), Recharts, embedded TradingView widgets |
| Schema validation | `zod` (per-widget config schemas at the prefs boundary) |
| Auth | `@supabase/supabase-js` |
| HTTP | `fetch` client (`api/client.ts`) |
| Markdown | `react-markdown`, `remark-gfm`, `remark-math`, `remark-cjk-friendly`, `rehype-katex`, `rehype-raw`, `react-syntax-highlighter` |
| Math | `katex`, `rehype-katex` |
| Code Editor | `@monaco-editor/react` |
| DnD | `@dnd-kit/core`, `@dnd-kit/sortable`, `@dnd-kit/utilities` |
| i18n | `i18next`, `react-i18next` |
| File Handling | `react-pdf`, `exceljs`, `html2canvas`, `react-to-print` |
| Testing | Vitest, `@testing-library/react`, `@testing-library/jest-dom`, `@testing-library/user-event` |
| Dev Tools | ESLint 10, TypeScript 7 (TS 6 API for typescript-eslint) |

## Project Structure

```
src/
├── api/                    # API client: fetch with the Bearer token and a 401 retry
├── assets/                 # Static assets (SVG, PNG)
├── components/
│   ├── Main/               # Lazy-loaded route definitions with a CSS fade between routes
│   ├── Sidebar/            # Navigation sidebar
│   └── ui/                 # Reusable UI primitives (button, card, dialog, toast, etc.)
├── contexts/               # AuthContext (Supabase session), ThemeContext (light/dark)
├── hooks/                  # Shared React Query hooks (useUser, useWorkspaces, usePreferences, etc.)
├── lib/                    # Utility helpers (cn), queryKeys factory, supabase client
├── locales/                # i18n translation files (en-US, zh-CN)
├── pages/
│   ├── Login/              # OAuth login with animated background
│   ├── Dashboard/          # Configurable widget gallery (watchlist, portfolio, news, TradingView widgets) with drag-and-drop layout
│   ├── ChatAgent/          # Streaming chat with workspaces, threads, file panel
│   ├── MarketView/         # Candlestick charts with AI chat sidebar
│   ├── Automations/        # Scheduled agent task management
│   ├── Settings/           # User preferences and API key management
│   ├── SharedChat/         # Public shared chat view (no auth required)
│   ├── OAuth/              # Codex OAuth callback handler
│   ├── Detail/             # Stock detail and news detail pages
│   └── ...
├── test/                   # Vitest global setup (matchMedia, IntersectionObserver mocks)
├── styles/                 # Global styles
├── utils/                  # Shared utilities
├── App.tsx                 # Root component with top-level routes
└── main.tsx                # Entry point (provider stack)
```

## Routes

| Path | Page |
|------|------|
| `/` | Login |
| `/callback` | OAuth callback handler |
| `/s/:shareToken` | Public shared chat view |
| `/dashboard` | Dashboard |
| `/chat` | Chat Agent (workspace gallery) |
| `/chat/:workspaceId` | Chat Agent (thread gallery) |
| `/chat/t/:threadId` | Chat Agent (conversation) |
| `/market` | Market View |
| `/automations` | Automations |
| `/settings` | Settings |
| `/news/:id` | News Detail |

## Environment Variables

| Variable | Description |
|----------|-------------|
| `VITE_API_BASE_URL` | Backend API base URL (empty in production for relative URLs) |
| `VITE_SUPABASE_URL` | Supabase project URL (unset = local dev mode, no auth) |
| `VITE_SUPABASE_PUBLISHABLE_KEY` | Supabase publishable (anon) key |
| `VITE_AUTH_USER_ID` | Fallback user ID for local dev when Supabase is unset |
| `VITE_CDN_BASE` | Asset base URL for CDN deployments (default `/`) |

Copy `.env.example` and fill in your values:

```bash
cp .env.example .env
```

## Getting Started

### Prerequisites

- Node.js 24+
- pnpm

### Install

```bash
pnpm install
```

### Scripts

```bash
pnpm dev           # Start dev server (http://localhost:5173)
pnpm build         # Production build → dist/
pnpm preview       # Preview production build
pnpm lint          # Run ESLint
pnpm test          # Run tests (Vitest, single run)
pnpm test:watch    # Run tests in watch mode
```

## Navigation

The sidebar provides five main sections:

| Icon | Label | Path |
|------|-------|------|
| LayoutDashboard | Dashboard | `/dashboard` |
| MessageSquareText | Chat Agent | `/chat` |
| ChartCandlestick | Market View | `/market` |
| Timer | Automations | `/automations` |
| Settings | Settings | `/settings` |
