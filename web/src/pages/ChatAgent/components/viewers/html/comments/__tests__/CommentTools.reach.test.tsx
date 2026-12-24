/**
 * The button's second half is the only way back to a shut list, so it stays
 * for whatever the list would show: a comment being written that waits there,
 * and a chart's other timeframes. Over the real toolbar, layer and store.
 */
import { useState } from 'react';
import { act, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runAuthResets } from '@/lib/authResets';
import { renderWithProviders } from '@/test/utils';
import type { PageToViewer } from '../../pageProtocol';
import { keepDraft } from '../commentDrafts';
import { DRAFT_ID } from '../pinPlaces';

// Stable across renders, as the query hooks' results are.
const { record, comments, charts } = vi.hoisted(() => {
  const artifact = { artifact_id: 'a1', open_comments: 0, unread: 0, comment_count: 0, latest_seq: 0, shared: false, path: 'NVDA:1day' };
  return {
    record: { artifact, data: artifact, error: null, failed: false, retry: () => {}, loaded: true, hashable: false },
    comments: { data: [], isSuccess: true },
    charts: { data: [] as object[], isSuccess: true, refetch: () => {} },
  };
});
vi.mock('@/hooks/useArtifact', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useCommentRecord: () => record,
  useArtifactRecord: () => record,
  useArtifactComments: () => comments,
  useArtifactStatus: () => ({ data: undefined }),
  useSymbolCharts: () => charts,
}));

import CommentLayer from '../CommentLayer';
import { CommentTools } from '../CommentTools';
import { CommentSurfaceContext, type CommentSurface } from '../commentSurface';
import { useCommentUi } from '../useCommentUi';

const CHART = { kind: 'chart', path: 'NVDA:1day' } as const;

function setup() {
  let send: (message: PageToViewer) => void = () => {};
  let showVersion: (key: string) => void = () => {};
  const bridge = {
    session: 1, path: CHART.path, ready: true, post: vi.fn(),
    subscribe: (listener: (message: PageToViewer) => void) => {
      send = listener;
      return () => {};
    },
  };
  function Surface() {
    const ui = useCommentUi();
    const [key, setKey] = useState('v1');
    showVersion = setKey;
    const view = { key, shown: true, versionView: { version: null, record: null, entry: null } };
    return (
      <>
        <CommentTools tabId="t" workspaceId="ws" target={CHART} ui={ui} variant="chart" />
        <CommentLayer tabId="t" workspaceId="ws" target={CHART} bridge={bridge as never} view={view as never} active ui={ui} />
      </>
    );
  }
  renderWithProviders(<Surface />);
  return {
    /** The chart draws again without the spot the comment being written is on. */
    loseSpot: () => {
      act(() => showVersion('v2'));
      act(() => {
        send({ type: 'page:positions', items: [{ id: DRAFT_ID, rect: null }] } as PageToViewer);
        send({ type: 'page:settled' });
      });
    },
  };
}
const list = () => screen.queryByRole('button', { name: '0 open comments' });
const sibling = (comment_count?: number) => ({ path: 'NVDA:15min', artifact_id: 'a2', open_comments: 0, unread: 0, comment_count });

beforeEach(() => {
  charts.data = [];
});
afterEach(() => {
  localStorage.clear();
  runAuthResets();
});

describe('the way to the list', () => {
  it('stays while a comment being written waits in it, and goes with the words', async () => {
    const user = userEvent.setup();
    keepDraft('ws', 'chart', {
      draft: {
        anchor: { kind: 'chart', marks: [{ type: 'point', time: '2026-10-01', price: 100 }] },
        rect: { x: 10, y: 20, width: 0, height: 0 }, path: CHART.path, title: null,
      },
      text: 'half a thought', forAgent: true, to: null,
    });
    const { loseSpot } = setup();
    expect(list()).toBeNull();

    loseSpot();
    expect(list()).toHaveAttribute('aria-pressed', 'true');
    await user.click(list()!);
    expect(list()).toHaveAttribute('aria-pressed', 'false');
    await user.click(list()!);
    const words = await screen.findByDisplayValue('half a thought');

    await user.clear(words);
    await user.click(list()!);
    expect(list()).toBeNull();
    // The half that held the focus is gone; the other has it.
    expect(screen.getByRole('button', { name: 'Comment' })).toHaveFocus();
  });

  it('leaves the focus on the other half when an empty list shuts on a view that takes no comments', async () => {
    const user = userEvent.setup();
    let ui!: ReturnType<typeof useCommentUi>;
    function PastVersion() {
      ui = useCommentUi();
      return <CommentTools tabId="t" workspaceId="ws" target={CHART} ui={ui} variant="bar" />;
    }
    renderWithProviders(
      <CommentSurfaceContext value={{ enter: 'send', readOnly: true } as CommentSurface}><PastVersion /></CommentSurfaceContext>,
    );
    act(() => ui.setList('t', true));
    await user.click(list()!);
    expect(list()).toBeNull();
    const mode = screen.getByRole('button', { name: 'Comment' });
    expect(mode).toHaveFocus();
    expect(mode).toHaveAttribute('aria-disabled', 'true');
    await user.keyboard('{Enter}');
    expect(ui.modeTab).toBeNull();
  });

  it.each([
    ['holds no comment', sibling(0), false],
    ['holds only resolved ones', sibling(2), true],
    ['comes from a server that does not count them', sibling(), true],
  ])("follows a chart's other timeframe that %s", (_, record, there) => {
    charts.data = [record];
    setup();
    expect(list() !== null).toBe(there);
  });
});
