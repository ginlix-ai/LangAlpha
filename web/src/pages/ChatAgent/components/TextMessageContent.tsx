import React, { useLayoutEffect, useState } from 'react';
import { AlertTriangle } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import Markdown, { type RehypePlugins } from './Markdown';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { useLinkActions } from '../contexts/LinkActionsContext';
import { hasThreadHandleToken, rehypeThreadHandles } from '../utils/threadHandles';
import { useModelName } from '@/hooks/useModelName';
import { useAnimatedText } from '@/components/ui/animated-text';
import { visibleParagraphPrefix } from '@/lib/paragraphGate';
import { useTranscriptDisplay } from '@/lib/transcriptDisplay';
import { parseErrorMessage, type ParsedError } from '../utils/parseErrorMessage';
import type { OpenFileHandler } from '../utils/fileLocation';
import { errorLinkKey, type StructuredError } from '@/utils/rateLimitError';
import { ErrorLink, NoticeLine, PlanStopRow, type PlanStopActions } from '@/components/ui/error-banner';
import { RuleStopRow } from '@/components/organization/RuleStopRow';
import { useWorkspace } from '@/hooks/useWorkspace';
import { useWorkspaceId } from '../contexts/WorkspaceContext';
import { useComputer } from '../hooks/useComputers';
import { awayMachineOf, unreachableTurnCopy } from '../utils/computerAway';
import {
  planStopOf, UPSTREAM_HINT_I18N_KEY, upstreamFailureCopy,
} from '@/lib/upstreamFailure';

interface TextMessageContentProps {
  content: string;
  isStreaming: boolean;
  onOpenFile?: OpenFileHandler;
  /** Whether everything that has arrived is on screen. The typewriter trails
   *  the stream, so what follows this block can wait for it to catch up.
   *  Called from a layout effect, so a reader deciding in a layout effect of
   *  its own (a turn settling, see `ProseTyping`) has this commit's answer. */
  onRevealed?: (done: boolean) => void;
  /** Set where these are the agent's own words: a handle in them may open
   *  its thread. The person's own words never set it. */
  linkHandles?: boolean;
  /** False draws what has arrived as it arrives, still streaming but with no
   *  typewriter: for words the caller reveals its own way. */
  animate?: boolean;
}

// The pass an agent's settled words take when they hold a handle-shaped
// token. Hoisted: Markdown memoizes every block on it.
const THREAD_HANDLES: RehypePlugins = [rehypeThreadHandles];

/**
 * TextMessageContent Component
 *
 * Renders text content from message_chunk events with content_type: text.
 * Supports markdown formatting including bold, italic, lists, code blocks, etc.
 * A failed turn's text renders here as text too: its failure is not part of
 * the content, and the bubble shows it once as a `TurnErrorCard`.
 */
function TextMessageContent({ content, isStreaming, onOpenFile, onRevealed, linkHandles, animate = true }: TextMessageContentProps): React.ReactElement | null {
  const { streamingMode } = useTranscriptDisplay();
  // Paragraph mode holds the sentence being written, so the typewriter has
  // nothing left to animate: a paragraph lands whole or not at all.
  const gated = streamingMode === 'paragraph' && isStreaming;
  const text = content || '';
  // Whatever this bubble has already painted stays painted. The gate is a
  // floor on what to show, never a reason to take words back: switching the
  // delivery preference mid-reply used to drop the text between the last
  // blank line and the caret, and a reply with no blank line yet vanished
  // whole. The mark is per stream, so a regenerate starts from nothing. It is
  // state set during render, not a ref, so the compiler sees it as an input.
  const [shownLen, setShownLen] = useState(() => (isStreaming ? 0 : text.length));
  const target = gated ? visibleParagraphPrefix(text) : text;
  const visibleLen = Math.max(target.length, isStreaming ? Math.min(shownLen, text.length) : 0);
  if (visibleLen !== shownLen) setShownLen(visibleLen);
  const visible = text.slice(0, visibleLen);
  const displayText = useAnimatedText(visible, { enabled: isStreaming && !gated && animate });
  // Measured against everything that has ARRIVED, not against what the gate
  // chose to release. What follows this block waits on this flag, so comparing
  // against the released prefix called a held-back paragraph "shown" and let an
  // activity block overtake the prose it belongs under.
  const revealed = !content || displayText === text;
  useLayoutEffect(() => { onRevealed?.(revealed); }, [onRevealed, revealed]);
  const streaming = isStreaming || displayText !== text;

  if (!content) {
    return null;
  }

  // Nothing has crossed a paragraph boundary yet. Render nothing rather than an
  // empty Markdown root, which would take the block's vertical rhythm with it.
  if (gated && !visible) {
    return null;
  }

  // The typewriter still writes after the stream ends, until it catches up.
  const className = revealed && !isStreaming ? 'message-quotable text-base' : 'text-base';
  return linkHandles
    ? <AgentWords text={text} content={displayText} className={className} onOpenFile={onOpenFile} streaming={streaming} />
    : <Markdown variant="chat" content={displayText} className={className} onOpenFile={onOpenFile} streaming={streaming} />;
}

/**
 * An agent's words, where a thread's handle opens the thread once the text
 * has settled (a handle still typing may grow): where the deployment has
 * handles on and the page may open threads (not a share), and only for text
 * a raw scan finds a handle-shaped token in. The pass walks the tree already
 * parsed, never parsing again. A component of its own, so words that never
 * link (the person's) read no feature.
 */
function AgentWords({ text, content, className, onOpenFile, streaming }: {
  text: string;
  content: string;
  className: string;
  onOpenFile?: OpenFileHandler;
  streaming: boolean;
}): React.ReactElement {
  const handlesOn = useFeatureEnabled('thread_handles');
  const { threads: canOpenThreads } = useLinkActions();
  const handleLinks = handlesOn && canOpenThreads && !streaming && hasThreadHandleToken(text) ? THREAD_HANDLES : undefined;
  return <Markdown variant="chat" content={content} className={className} onOpenFile={onOpenFile} streaming={streaming} rehypeAfter={handleLinks} />;
}

/**
 * Why a turn failed, drawn once in its bubble after whatever it streamed. The
 * kind is the server's classification, so a classified failure gets its
 * headline from the kind rather than from keywords in its text; only a
 * failure nobody classified (a client-side send failure, an older server's
 * frame) is still read by `parseErrorMessage`. A Claude plan's limit, and a
 * subscription's, has a headline of its own, over the sentence that says
 * until when.
 */
function TurnErrorCard({ err, planActions }: { err: StructuredError; planActions?: PlanStopActions }): React.ReactElement {
  const { t } = useTranslation();
  const stop = planStopOf(err);
  if (stop) return <PlanStopRow stop={stop} actions={planActions} />;
  if (err.kind === 'notice') return <NoticeLine message={err.message} className="py-1.5" />;
  if (err.ruleStop) return <RuleStopRow stop={err.ruleStop} message={err.message} />;
  if (err.kind === 'upstream') return <StructuredErrorDisplay err={err} />;
  if (err.kind === 'computer_unreachable') return <ComputerUnreachableCard err={err} />;
  if (err.kind === 'internal') {
    return <ErrorDisplay parsed={{ title: t('chatView:chat.errorInternalHeadline'), detail: err.message || null, model: null, statusCode: null }} />;
  }
  return <ErrorDisplay parsed={parseErrorMessage(err.message, t)} />;
}

/** A failure's headline alone, read as its card reads it (`TurnErrorCard`),
 *  for the one line a bot's chat keeps of it; the card with the rest is
 *  under the turn's work. */
function turnFailureHeadline(err: StructuredError, t: TFunction, modelName: (model: string) => string): string {
  return err.kind === 'notice' || err.ruleStop ? err.message
    : err.kind === 'upstream' ? upstreamFailureCopy(err, t, modelName).headline
      : err.kind === 'internal' ? t('chatView:chat.errorInternalHeadline')
        : parseErrorMessage(err.message, t).title;
}

/** Failures a bot's chat keeps as their card rather than a line: a plan's
 *  limit, which offers a choice, and a computer that did not answer, which
 *  says what to do. */
function failureKeepsCard(err: StructuredError): boolean {
  return !!planStopOf(err) || err.kind === 'computer_unreachable';
}

/** A turn a machine did not answer, worded for the computer the failure
 *  names, else the workspace's: a Chief of Staff works on computers other
 *  than the one its page shows. A shared view has no workspace, so its card
 *  names no machine. */
function ComputerUnreachableCard({ err }: { err: StructuredError }): React.ReactElement {
  const { t } = useTranslation();
  const workspaceId = useWorkspaceId();
  const { data: workspace } = useWorkspace(workspaceId);
  const named = err.unreachable;
  const computerId = workspaceId ? named?.computerId ?? workspace?.computer_id ?? null : null;
  const { data: computer } = useComputer(computerId);
  // One the list read does not hold (null, not still loading) is named as
  // the failure named it.
  const machine = computer === null && named?.computerName
    ? { ...awayMachineOf(null), name: named.computerName }
    : awayMachineOf(computer);
  const { title, detail } = unreachableTurnCopy(t, named?.code, machine);
  return <ErrorDisplay parsed={{ title, detail, model: null, statusCode: null }} />;
}

interface ErrorDisplayProps {
  parsed: ParsedError;
}

/**
 * ErrorDisplay Component
 *
 * Renders a parsed error message in a clean, structured format.
 */
function ErrorDisplay({ parsed }: ErrorDisplayProps): React.ReactElement {
  const name = useModelName();
  return (
    <div
      className="flex gap-3 px-4 py-3 rounded-lg text-sm"
      style={{
        backgroundColor: 'var(--color-loss-soft)',
        border: '1px solid var(--color-border-loss)',
      }}
    >
      <AlertTriangle
        className="h-5 w-5 shrink-0 mt-0.5"
        style={{ color: 'var(--color-loss)' }}
      />
      <div className="min-w-0 space-y-1">
        <div className="font-medium" style={{ color: 'var(--color-loss)' }}>
          {parsed.title}
        </div>
        {parsed.detail && (
          <div style={{ color: 'var(--color-text-tertiary)' }}>
            {parsed.detail}
          </div>
        )}
        {parsed.model && (
          <div
            className="inline-block px-2 py-0.5 rounded text-xs"
            style={{
              backgroundColor: 'var(--color-border-muted)',
              color: 'var(--color-text-tertiary)',
            }}
          >
            {name(parsed.model)}
            {parsed.statusCode ? ` · ${parsed.statusCode}` : ''}
          </div>
        )}
      </div>
    </div>
  );
}

interface StructuredErrorDisplayProps {
  err: StructuredError;
}

/**
 * StructuredErrorDisplay
 *
 * Inline error card for classified upstream-provider failures. Renders the
 * headline, whose account the failure came from, the provider's message (or a
 * generic line on credits), and the hint list ("check your API key", etc.). Used instead of the
 * regex-based ``ErrorDisplay`` when the backend has already classified the
 * error source — ``parseErrorMessage`` can't tell "Authentication error" from
 * the provider apart from the kind-routed message our own service returns.
 */
function StructuredErrorDisplay({ err }: StructuredErrorDisplayProps): React.ReactElement {
  const { t } = useTranslation();
  const name = useModelName();
  // Worded by who pays the provider: see `upstreamFailureCopy`.
  const { headline, detail, source, providerWords } = upstreamFailureCopy(err, t, name);
  // Models other than the primary that were also tried before giving up. Only
  // shown when the middleware actually attempted more than one model.
  const alsoTried = (err.attemptedModels && err.attemptedModels.length > 1)
    ? err.attemptedModels.filter((m) => m.model !== err.model)
    : [];
  return (
    <div
      className="flex gap-3 px-4 py-3 rounded-lg text-sm"
      style={{
        backgroundColor: 'var(--color-loss-soft)',
        border: '1px solid var(--color-border-loss)',
      }}
    >
      <AlertTriangle
        className="h-5 w-5 shrink-0 mt-0.5"
        style={{ color: 'var(--color-loss)' }}
      />
      <div className="min-w-0 space-y-1">
        <div className="font-medium" style={{ color: 'var(--color-loss)' }}>
          {headline}
        </div>
        {source && (
          <div style={{ color: 'var(--color-text-secondary)' }}>
            {source}
          </div>
        )}
        {detail && (
          <div className="wrap-break-word" style={{ color: 'var(--color-text-tertiary)' }}>
            {detail}
          </div>
        )}
        {err.links && err.links.length > 0 && (
          <div className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
            {err.links.map((l, i) => (
              <React.Fragment key={errorLinkKey(l)}>
                {i > 0 && <span aria-hidden="true"> · </span>}
                <ErrorLink {...l} />
              </React.Fragment>
            ))}
          </div>
        )}
        {err.hints && err.hints.length > 0 && (
          <ul className="mt-1 list-disc pl-4 flex flex-col gap-0.5 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {err.hints.map((h) => (
              <li key={h}>{t(UPSTREAM_HINT_I18N_KEY[h] ?? h)}</li>
            ))}
          </ul>
        )}
        {alsoTried.length > 0 && (
          <div className="mt-1 text-xs" style={{ color: 'var(--color-text-quaternary)' }}>
            {t('chatView:chat.errorAttemptedModels')}{' '}
            {alsoTried.map((m, i) => (
              <React.Fragment key={m.model}>
                {i > 0 && ', '}
                {/* Per-model error text lives in the tooltip, not inline. */}
                <span title={(providerWords && m.error) || undefined}>{name(m.model)}</span>
              </React.Fragment>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}

// memo'd: every streaming token re-renders MessageContentSegments, which maps
// over earlier text blocks with unchanged content. Default shallow compare on
// primitive props + stable onOpenFile (useCallback in ChatView/SharedChatView)
// skips Markdown's AST parse for those stable blocks. Non-primitive props added
// later must be referentially stable or memoization becomes a no-op.
export default React.memo(TextMessageContent);
// eslint-disable-next-line react-refresh/only-export-components
export { parseErrorMessage, ErrorDisplay, StructuredErrorDisplay, TurnErrorCard, turnFailureHeadline, failureKeepsCard };
