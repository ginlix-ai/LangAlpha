import React from 'react';
import { isStaleBuildError } from '@/lib/staleBuild';
import { ToolCallRow } from './ToolCallRow';
import type { ToolActivityItem } from './activityTypes';

interface CardBoundaryProps {
  /** The card's identity (its tool call's id): a new one clears a caught
   *  error, so a later card in this place renders again. */
  resetKey: string;
  /** What stands in for a card that threw; nothing when absent. */
  fallback?: React.ReactNode;
  children: React.ReactNode;
}

interface CardBoundaryState {
  /** Whether anything was thrown, which `error` alone cannot say. */
  caught: boolean;
  error: unknown;
  stale: boolean;
  resetKey: string;
}

/**
 * Keeps one card that throws from taking the chat down with it: the card a
 * thread was written with may come from code this build no longer has, or
 * read an artifact shape it does not know.
 *
 * A chunk that a deploy deleted is not the card's failure, so it is thrown on
 * to `StaleBuildBoundary`, which offers the reload. The error is reported by
 * the root's `onCaughtError` (console and Sentry), so it is not logged here
 * again. Renders no element of its own, so the card's spacing is unchanged.
 */
export class CardBoundary extends React.Component<CardBoundaryProps, CardBoundaryState> {
  override state: CardBoundaryState = { caught: false, error: null, stale: false, resetKey: this.props.resetKey };

  static getDerivedStateFromError(error: unknown): Partial<CardBoundaryState> {
    return { caught: true, error, stale: isStaleBuildError(error) };
  }

  static getDerivedStateFromProps(props: CardBoundaryProps, state: CardBoundaryState): Partial<CardBoundaryState> | null {
    return props.resetKey === state.resetKey
      ? null
      : { caught: false, error: null, stale: false, resetKey: props.resetKey };
  }

  override render(): React.ReactNode {
    const { caught, error, stale } = this.state;
    // Thrown during render so it reaches the next boundary up; returning
    // anything would mark it handled here.
    if (caught && stale) throw error;
    if (caught) return this.props.fallback ?? null;
    return this.props.children;
  }
}

/** The call's generic row, drawn as a one-row timeline so it looks as it
 *  does in an activity block. In a pill strip it takes a line of its own
 *  (`data-card-fallback`, ActivityBlock.css). */
export function CardFallbackRow({ item, onClick }: { item: ToolActivityItem; onClick?: () => void }): React.ReactElement {
  return (
    <div role="list" className="timeline" data-card-fallback="">
      <div role="listitem"><ToolCallRow item={item} onClick={onClick} /></div>
    </div>
  );
}
