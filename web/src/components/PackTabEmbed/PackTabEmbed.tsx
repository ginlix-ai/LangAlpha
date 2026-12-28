import React, { Component, Suspense, type CSSProperties, type ErrorInfo, type ReactNode } from 'react';
import { hashKey } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { isStaleBuildError, reportStaleBuild } from '@/lib/staleBuild';
import { cn } from '@/lib/utils';
import type { PackTabAsks } from '@/packs/wire';
import { useEmbedParts } from './loadEmbed';

/**
 * A pack's kind of tab drawn on any page of the signed-in app, such as the
 * finance chart replaying an account, without the page importing that pack: the
 * kind's name and an ask of it (`PackTabAsks`) are all a page names. The body,
 * the kinds' table and the copy they read load with the first embed, never with
 * the page.
 */

/** A kind of tab some pack adds and declares its ask for (`PackTabAsks`). */
export type PackTabEmbedKind = keyof PackTabAsks & string;

export interface PackTabEmbedProps<K extends PackTabEmbedKind> {
  kind: K;
  /**
   * What to show: plain data. An equal object keeps what the reader did in it
   * (a symbol picked, an interval); an ask for something else starts the tab
   * afresh.
   */
  ask: PackTabAsks[K];
  /** The workspace the ask is about, which a tab reads its files and drawings in; none for a page about no workspace. */
  workspaceId?: string;
  /**
   * The box the tab fills, sized by the page. The tab has no height of its
   * own, so the box has one (`h-80`) for a page that names none; a height in
   * the page's class or style replaces it (`h-auto` where its layout sizes it).
   */
  className?: string;
  style?: CSSProperties;
  /** The page is in front; a body may stop its live reads while it is not. */
  active?: boolean;
}

/**
 * The tab's body in a box, on its own state, offered nothing a host has that
 * a page does not: no other tab to open, no chat to comment in or attach to,
 * and no way out of the view it was asked for (`PackTabProps.fixedView`). The
 * box says so while the tab loads, where it fails, and where this build or the
 * server offers no such kind or source, which `usePackTabOffered` tells a page
 * that would rather leave the box out.
 */
export function PackTabEmbed<K extends PackTabEmbedKind>({ className, style, ...tab }: PackTabEmbedProps<K>): React.ReactElement {
  return (
    <div className={cn('relative h-80', className)} style={style} data-pack-tab={tab.kind}>
      {/* Another ask is another tab: neither the last one's state nor its failure stays. */}
      <EmbedBoundary key={hashKey([tab.kind, tab.workspaceId, tab.ask])} kind={tab.kind}>
        <EmbeddedTab {...tab} />
      </EmbedBoundary>
    </div>
  );
}

function EmbeddedTab<K extends PackTabEmbedKind>({ kind, ask, workspaceId, active = true }: PackTabEmbedProps<K>): React.ReactElement {
  const offered = useSettledServerPacks();
  const parts = useEmbedParts();
  if (parts === 'failed') return <Said what="viewFailed" />;
  if (!parts || !offered) return <Said what="loading" />;
  if (!parts.packTabOffered(kind, ask, offered)) return <Said what="viewUnavailable" />;
  return (
    <Suspense fallback={<Said what="loading" />}>
      <parts.PackTabEmbedBody kind={kind} ask={ask} workspaceId={workspaceId} active={active} />
    </Suspense>
  );
}

/** Keeps a tab's failure, its chunk gone after a deploy included, to its box: the page around it stays up. */
class EmbedBoundary extends Component<{ kind: string; children: ReactNode }, { failed: boolean }> {
  override state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  override componentDidCatch(error: unknown, info: ErrorInfo) {
    if (isStaleBuildError(error)) reportStaleBuild('pack-tab');
    else console.error(`[pack tab ${this.props.kind}]`, error, info.componentStack);
  }
  override render() {
    return this.state.failed ? <Said what="viewFailed" /> : this.props.children;
  }
}

/** What the box says in the tab's place. Its words are the app's own, there before any pack's copy. */
function Said({ what }: { what: 'loading' | 'viewUnavailable' | 'viewFailed' }): React.ReactElement {
  const { t } = useTranslation();
  const words = t(`common.${what}`);
  const loading = what === 'loading';
  return (
    <div role="status" className={cn(
      'absolute inset-0 flex items-center justify-center px-6 text-center text-[0.8125rem] text-(--color-text-secondary)',
      // An edge, so the words belong to a place on the page.
      !loading && 'rounded-lg border border-(--color-border-muted)',
    )}>
      {loading ? <TextShimmer as="span" duration={1.5}>{words}</TextShimmer> : words}
    </div>
  );
}
