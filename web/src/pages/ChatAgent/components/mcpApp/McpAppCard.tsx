import { Suspense, lazy, useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AppWindow } from 'lucide-react';
import { useWorkspaceId } from '../../contexts/WorkspaceContext';
import type { McpAppSource } from '../../utils/api/mcpApps';
import { humanizeKey } from '../../utils/structuredResult';
import { record, text, type InlineCardProps } from '../charts/cardReaders';
import { shownCall } from './appProtocol';
import '../messageList/TurnFileCards.css';

const McpAppFrame = lazy(() => import('./McpAppFrame'));

/**
 * A result its connector draws in a page of its own. The page loads as the
 * card nears the view, since a long chat can hold many. Where it cannot be
 * shown (a shared chat has no workspace to reach the connector through, or
 * the connector is gone) the card is a plain row that opens the result.
 */
export function McpAppCard({ artifact, onClick }: InlineCardProps) {
  const { t } = useTranslation();
  const workspaceId = useWorkspaceId();
  const holder = useRef<HTMLDivElement>(null);
  const [near, setNear] = useState(false);
  const [failed, setFailed] = useState(false);
  const stamp = record(artifact.direct_mcp);
  const server = text(stamp?.server);
  const tool = text(stamp?.tool);
  const call = shownCall(artifact);
  const source: McpAppSource | null = workspaceId && server && tool && call
    ? { workspaceId, server, tool, connector: call.connector }
    : null;
  const shows = !!source && !failed;
  const fail = useCallback(() => setFailed(true), []);

  useEffect(() => {
    const el = holder.current;
    if (!el || !shows) return;
    const seen = new IntersectionObserver(([entry]) => {
      if (entry.isIntersecting) setNear(true);
    }, { rootMargin: '600px' });
    seen.observe(el);
    return () => seen.disconnect();
  }, [shows]);

  if (!server || !tool) return null;
  const name = humanizeKey(server);
  if (!shows) {
    return (
      <div className="turn-file-card is-inline is-term">
        <span className="turn-file-thumb" aria-hidden="true">
          <span className="turn-file-sheet" />
          <span className="turn-file-page"><AppWindow className="turn-file-glyph" /></span>
        </span>
        <button type="button" className="turn-file-hit" onClick={onClick}>
          <span className="turn-file-name">{name}</span>
          <span className="turn-file-meta truncate">
            {t(failed ? 'chatView:chat.mcpApp.unavailable' : 'chatView:chat.mcpApp.private')}
          </span>
        </button>
      </div>
    );
  }
  return (
    <div ref={holder} style={near ? undefined : { height: 396 }}>
      {near && (
        <Suspense fallback={<div style={{ height: 396 }} />}>
          <McpAppFrame source={source} call={call!} name={name} onFailed={fail} />
        </Suspense>
      )}
    </div>
  );
}
