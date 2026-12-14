import type { ComponentType } from 'react';
import type { LucideIcon } from 'lucide-react';
import type * as z from 'zod/mini';
import type { DashboardDataContextValue } from './framework/DashboardDataContext';

export type WidgetCategory = 'markets' | 'intel' | 'personal' | 'agent' | 'workspace';

export interface WidgetSize {
  w: number;
  h: number;
}

export interface WidgetRenderProps<C = unknown> {
  instance: WidgetInstance<C>;
  updateConfig: (patch: Partial<C>) => void;
}

export interface WidgetSettingsProps<C = unknown> {
  config: C;
  onChange: (patch: Partial<C>) => void;
  onClose: () => void;
}

export interface WidgetDefinition<C = unknown> {
  type: string;
  /** i18n key for the widget's display name. Required — render sites resolve
   *  it via `t(titleKey)`. Use a `dashboard:widgets.<key>.title` shape so
   *  `keys.test.ts` picks it up automatically. */
  titleKey: string;
  /** i18n key for the title set into the widget's card edge, where the
   *  gallery's name is longer than a card label wants. Falls back to
   *  `titleKey`. */
  cardTitleKey?: string;
  /** `bare`: the body draws its own cards (the index tiles), so outside edit
   *  mode the frame draws no edge or title around them. `untitled`: the body
   *  prints its own heading (an embed we cannot restyle), so outside edit
   *  mode the edge stays and the title goes, rather than say it twice. */
  frame?: 'card' | 'bare' | 'untitled';
  /** Optional i18n key for the widget's gallery blurb. Same shape rules. */
  descriptionKey?: string;
  category: WidgetCategory;
  icon: LucideIcon;
  component: ComponentType<WidgetRenderProps<C>>;
  defaultConfig: C;
  defaultSize: WidgetSize;
  minSize: WidgetSize;
  maxSize?: WidgetSize;
  settingsComponent?: ComponentType<WidgetSettingsProps<C>>;
  singleton?: boolean;
  /**
   * When true, the widget opts out of manual vertical resize: its cell height
   * is driven entirely by whatever it reports to `fitHeight`. The grid locks
   * `minH === maxH === measured-rows` so the resize grip can't stretch the
   * cell beyond the content. Width resize still works.
   */
  fitToContent?: boolean;
  /** Reserve the last measured height while loading. Supply a variant for
   * tabs or time windows that need separate measurements. */
  rememberHeight?: true | ((config: C) => string);
  /**
   * Gallery shows a provider badge and widget components should render
   * attribution when this is set. Currently only TradingView uses this flag.
   */
  source?: 'tradingview';
  /**
   * Optional factory that returns the initial config for a newly added
   * instance, given runtime dashboard context (watchlist, portfolio). Called
   * by the add-widget path instead of shallow-copying `defaultConfig`. Falls
   * back to `defaultConfig` when undefined.
   */
  initConfig?: (ctx: DashboardDataContextValue) => C;
  /**
   * Optional Zod schema validating the widget's stored config. Applied at
   * the prefs-load boundary (`migrations.ts` → `sanitizeConfig`) so a stored
   * config whose shape has drifted from the current code (renamed enum,
   * removed field, type drift) is auto-corrected to safe defaults instead
   * of crashing the widget. Per-field `catch` recovers individual fields;
   * a fully malformed config falls back to `defaultConfig`. Widgets without
   * a schema pass through unchanged (back-compat).
   */
  configSchema?: z.ZodMiniType<C>;
}

export interface WidgetInstance<C = unknown> {
  id: string;
  type: string;
  config: C;
}

export interface RGLItem {
  i: string;
  x: number;
  y: number;
  w: number;
  h: number;
  minW?: number;
  minH?: number;
  maxW?: number;
  maxH?: number;
  static?: boolean;
}

export type BreakpointKey = 'lg' | 'md';

export interface DashboardPrefs {
  version: 2;
  widgets: WidgetInstance[];
  layouts: Partial<Record<BreakpointKey, RGLItem[]>>;
  lastBreakpoint?: BreakpointKey;
  history?: Array<{ widgets: WidgetInstance[]; layouts: Partial<Record<BreakpointKey, RGLItem[]>> }>;
}

export const DASHBOARD_PREFS_VERSION = 2 as const;
