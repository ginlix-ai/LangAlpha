import React, { useState, useRef, useCallback } from 'react';
import { useTranslation } from 'react-i18next';
import { MessageSquarePlus, Send, X } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import iconRobo from '../../../assets/img/icon-robo.png';
import iconRoboSing from '../../../assets/img/icon-robo-sing.png';
import { isImeComposing } from '@/lib/ime';
import { ModelMark } from '@/components/model/ModelMark';
import { cn } from '@/lib/utils';
import type { RunModel } from '@/types/chat';
import Markdown from './Markdown';
import { useRunModelLook } from './messageList/runModelLook';
import { deriveSubagentStatus } from '../session/subagents/subagentStatus';
import { SubagentStatusIcon } from './taskStatusUi';
import './NavigationPanel.css';

interface AgentMessage {
  role: string;
  isStreaming?: boolean;
  toolCallProcesses?: Record<string, { isInProgress?: boolean; toolName?: string; [key: string]: unknown }>;
  [key: string]: unknown;
}

interface Agent {
  name?: string;
  description?: string;
  type?: string;
  status?: string;
  /** Ledger failure reason for an errored task — surfaced below the header. */
  error?: string;
  currentTool?: string;
  toolCalls?: number;
  messages?: AgentMessage[];
  [key: string]: unknown;
}

interface SubagentStatusBarProps {
  agent: Agent | null;
  /** The model the task's latest run went out on, once known. */
  model?: RunModel;
  /** Shows the instruction pending, sends it, and takes it back if the send fails. */
  onSendInstruction?: (text: string) => Promise<void>;
  /** A panel tab keeps its unfinished instruction when its body unmounts. */
  initialDraft?: string | null;
  onDraftChange?: (draft: string | null) => void;
}

const AVATAR_BOX = 'w-10 h-10 rounded-lg flex items-center justify-center shrink-0';

/** The robot, singing on the accent's wash while the task runs. */
function RobotAvatar({ active, terminal }: { active: boolean; terminal: boolean }): React.ReactElement {
  const { t } = useTranslation();
  return (
    <div className={AVATAR_BOX} style={{ backgroundColor: active ? 'var(--color-graphite-soft)' : 'var(--color-border-muted)' }}>
      <img src={terminal ? iconRobo : iconRoboSing} alt={t('chatView:chat.subagentBar.avatarAlt')} className="h-5 w-5 subagent-avatar-glyph" />
    </div>
  );
}

/** The maker's mark of the model the task runs on, on a neutral box: the
 *  accent's wash under a maker's own colors reads as a muddy brown, and the
 *  status beside it already says the task runs. A model we ship no art for
 *  keeps the robot. */
function ModelAvatar({ model, active, terminal }: { model: RunModel; active: boolean; terminal: boolean }): React.ReactElement {
  const { provider, marked } = useRunModelLook(model);
  if (!marked) return <RobotAvatar active={active} terminal={terminal} />;
  return (
    <div className={AVATAR_BOX} style={{ backgroundColor: 'var(--color-border-muted)' }}>
      <ModelMark provider={provider} className="h-5 w-5" />
    </div>
  );
}

/** The model beside the role, without the brand word the avatar's mark
 *  stands for, and its effort in quieter ink. It is cut before the task's
 *  name is. On a narrow bar (`@container`, below `sm`) it gives way as a run
 *  row's model does: to the avatar's mark where there is one, and otherwise
 *  to its name alone, since the robot names no model. A screen reader, which
 *  skips the mark, hears the full name either way. */
function ModelName({ model }: { model: RunModel }): React.ReactElement {
  const { shown, effort, marked, spoken } = useRunModelLook(model);
  return (
    <>
      <span
        aria-hidden
        data-testid="subagent-bar-model"
        className={cn(
          'flex min-w-0 shrink-[8] items-center gap-1 overflow-hidden text-xs whitespace-nowrap',
          marked && '@max-sm:hidden',
        )}
      >
        <span className="min-w-0 truncate" style={{ color: 'var(--color-text-secondary)' }}>{shown}</span>
        {effort && <span className="shrink-0 @max-sm:hidden" style={{ color: 'var(--color-text-tertiary)' }}>{effort}</span>}
      </span>
      <span className="sr-only">{spoken}</span>
    </>
  );
}

/**
 * SubagentStatusBar Component
 *
 * Replaces the chat input area when viewing a subagent tab.
 * Shows agent avatar, name, description, status, and current tool.
 * Includes an expandable input for sending instructions to running subagents.
 */
function SubagentStatusBar({ agent, model, onSendInstruction, initialDraft = null, onDraftChange }: SubagentStatusBarProps): React.ReactElement | null {
  const { t } = useTranslation();
  const [draft, setDraft] = useState(initialDraft);
  const inputValue = draft ?? '';
  const edit = useCallback((value: string | null) => {
    setDraft(value);
    onDraftChange?.(value);
  }, [onDraftChange]);
  const [sending, setSending] = useState(false);
  // Only an explicit Instruct click should take focus. Restoring a tab
  // with an unfinished draft should leave focus on the tab strip.
  const focusOnOpen = useRef(false);
  const attachInput = useCallback((input: HTMLInputElement | null) => {
    if (input && focusOnOpen.current) {
      focusOnOpen.current = false;
      input.focus();
    }
  }, []);

  const handleSend = useCallback(async (): Promise<void> => {
    const text = inputValue.trim();
    // 'completed', 'cancelled' and 'error' are all terminal — no steering a
    // settled task (an optimistic instruction would render before the
    // backend rejects it).
    if (!text || sending || agent?.status === 'completed' || agent?.status === 'cancelled' || agent?.status === 'error') return;

    setSending(true);
    edit(null);
    try {
      await onSendInstruction?.(text);
    } finally {
      setSending(false);
    }
  }, [inputValue, sending, agent?.status, onSendInstruction, edit]);

  const handleKeyDown = useCallback((e: React.KeyboardEvent<HTMLInputElement>): void => {
    if (isImeComposing(e)) return;
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      handleSend();
    }
    if (e.key === 'Escape') {
      edit(null);
    }
  }, [handleSend, edit]);

  if (!agent) return null;

  const messages = (agent.messages || []) as AgentMessage[];

  const lastAssistant = [...messages].reverse().find(m => m.role === 'assistant');

  // Derive current tool from message state
  const derivedCurrentTool = ((): string => {
    if (agent.currentTool) return agent.currentTool;
    if (!lastAssistant?.toolCallProcesses) return '';
    const inProgress = Object.values(lastAssistant.toolCallProcesses).find(p => p.isInProgress);
    return inProgress?.toolName || '';
  })();

  // Terminal card statuses are authoritative.
  const effectiveStatus = deriveSubagentStatus(agent);

  const isActive = effectiveStatus === 'active';
  const isCompleted = effectiveStatus === 'completed';
  const isCancelled = effectiveStatus === 'cancelled';
  const isError = effectiveStatus === 'error';
  const isTerminal = isCompleted || isCancelled || isError;

  // Can send: subagent is not terminal (running/initializing), and there is
  // somewhere to send it (a shared workspace's member has not).
  const canSend = !isTerminal && !!onSendInstruction;

  // Terminal outcome wins over the derived current tool: a task reaped
  // mid-tool-call leaves that call forever "in progress", but the run is
  // done — it must not still spin. Below terminal, a current tool is itself
  // liveness, so it promotes a still-silent task to the running treatment.
  const iconStatus = !isTerminal && derivedCurrentTool ? 'active' : effectiveStatus;

  // Plain terminal/running labels reuse the chat.taskCard.status* vocabulary
  // (same table STATUS_UI reads) so the bar and the inline cards can't drift;
  // only the bar-specific composites live under chat.subagentBar.
  const getStatusText = (): string => {
    // Terminal outcome wins over the derived current tool, as above.
    if (isCompleted) {
      if (agent.toolCalls && agent.toolCalls > 0) {
        return t('chatView:chat.subagentBar.completedWithTools', { count: agent.toolCalls });
      }
      return t('chatView:chat.taskCard.statusCompleted');
    }
    if (isCancelled) {
      return t('chatView:chat.taskCard.statusStopped');
    }
    if (isError) {
      return t('chatView:chat.taskCard.statusFailed');
    }
    if (derivedCurrentTool) {
      return t('chatView:chat.subagentBar.runningWithTool', { tool: derivedCurrentTool });
    }
    if (isActive) {
      return t('chat.taskCard.statusRunning');
    }
    return t('chatView:chat.subagentBar.initializing');
  };

  return (
    <div className="space-y-2">
      {/* Every row here sits in the composer's slot, over the transcript, so
          each fill is opaque: a translucent one lets the messages read
          through it. */}
      <div
        className="flex items-center gap-3 px-4 py-3 rounded-lg"
        style={{
          backgroundColor: 'var(--color-bg-card)',
          border: '1px solid var(--color-border-input)',
        }}
      >
        {/* Agent avatar */}
        {model
          ? <ModelAvatar model={model} active={isActive && !isCompleted} terminal={isTerminal} />
          : <RobotAvatar active={isActive && !isCompleted} terminal={isTerminal} />}

        {/* Info */}
        <div className="@container flex-1 min-w-0">
          <div className="flex items-center gap-2">
            <span className="text-sm font-medium truncate" style={{ color: 'var(--color-text-primary)' }}>
              {agent.name}
            </span>
            <span
              className="text-xs px-1.5 py-0.5 rounded"
              style={{
                backgroundColor: 'var(--color-border-muted)',
                color: 'var(--color-text-tertiary)',
              }}
            >
              {agent.type}
            </span>
            {model && <ModelName model={model} />}
          </div>
          {agent.description && (
            <div
              className="mt-0.5"
              style={{
                color: 'var(--color-text-tertiary)',
                display: '-webkit-box',
                WebkitLineClamp: 2,
                WebkitBoxOrient: 'vertical',
                overflow: 'hidden',
              }}
            >
              <Markdown variant="compact" content={agent.description} className="text-xs" />
            </div>
          )}
        </div>

        {/* Right side: status + instruction button stacked */}
        <div className="flex flex-col items-end gap-1.5 shrink-0">
          <div className="flex items-center gap-1.5">
            <SubagentStatusIcon status={iconStatus} surface="statusBar" className="h-4 w-4" />
            <span className="text-xs whitespace-nowrap" style={{ color: isCompleted ? 'var(--color-accent-primary)' : 'var(--color-text-tertiary)' }}>
              {getStatusText()}
            </span>
          </div>
          {canSend && draft === null && (
            <button
              onClick={() => {
                focusOnOpen.current = true;
                edit('');
              }}
              className="flex items-center gap-1.5 px-2.5 py-1.5 rounded-md text-xs transition-colors text-(--color-text-tertiary) hover:text-(--color-text-primary)"
              style={{
                backgroundColor: 'var(--color-bg-elevated)',
                border: '1px solid var(--color-border-elevated)',
              }}
            >
              <MessageSquarePlus className="h-3.5 w-3.5" />
              <span>{t('chatView:chat.subagentBar.instruct')}</span>
            </button>
          )}
        </div>
      </div>

      {/* The "clue inside": the status chip names the outcome, this carries the
          ledger's reason. A failure shows the box either way; a stop only when
          it has a reason to show. */}
      {(isError || (isCancelled && !!agent.error)) && (
        <div
          className="flex items-start gap-2 px-4 py-2.5 rounded-lg"
          style={{
            backgroundColor: isError ? 'var(--color-bg-card)' : 'var(--color-bg-tool-card)',
            backgroundImage: isError ? 'linear-gradient(var(--color-loss-soft), var(--color-loss-soft))' : undefined,
            border: `1px solid ${isError ? 'var(--color-border-loss)' : 'var(--color-border-muted)'}`,
          }}
        >
          <SubagentStatusIcon status={effectiveStatus} className="h-4 w-4 shrink-0 mt-0.5" />
          <div className="min-w-0">
            <div
              className="text-xs font-medium"
              style={{ color: isError ? 'var(--color-icon-danger)' : 'var(--color-text-secondary)' }}
            >
              {t(isError ? 'chatView:chat.subagentBar.errorHeading' : 'chatView:chat.subagentBar.stoppedHeading')}
            </div>
            {agent.error && (
              <div className="text-xs mt-0.5 wrap-break-word" style={{ color: 'var(--color-text-tertiary)' }}>
                {agent.error}
              </div>
            )}
          </div>
        </div>
      )}

      {/* Expandable instruction input — canSend gates it so an input left
          open when the task reaches terminal (e.g. errors) disappears. */}
      {draft !== null && canSend && (
        // The field is borderless inside this box, so the box takes its focus
        // edge (owns-its-edge) and its keyboard ring (rings-within); left on
        // the field, both draw as a rectangle inside the card.
        <div
          className="rings-within owns-its-edge flex items-center gap-2 px-3 py-2 rounded-lg"
          style={{
            backgroundColor: 'var(--color-bg-card)',
            border: '1px solid var(--color-border-input)',
          }}
        >
          <input
            ref={attachInput}
            type="text"
            value={inputValue}
            onChange={(e: React.ChangeEvent<HTMLInputElement>) => edit(e.target.value)}
            onKeyDown={handleKeyDown}
            aria-label={t('chatView:chat.subagentBar.inputPlaceholder')}
            placeholder={t('chatView:chat.subagentBar.inputPlaceholder')}
            disabled={sending}
            className="flex-1 bg-transparent text-sm placeholder-foreground/30"
            style={{ color: 'var(--color-text-primary)' }}
          />
          <div className="flex items-center gap-1">
            <button
              onClick={() => edit(null)}
              disabled={sending}
              aria-label={t('common.cancel')}
              className="p-1 rounded transition-colors text-(--color-text-tertiary) hover:text-(--color-text-primary)"
            >
              <X className="h-4 w-4" />
            </button>
            <button
              onClick={handleSend}
              disabled={!inputValue.trim() || sending}
              aria-label={t('chatView:chat.composer.send')}
              className="p-1 rounded transition-colors"
              style={{
                color: inputValue.trim() && !sending ? 'var(--color-accent-primary)' : 'var(--color-icon-muted)',
              }}
            >
              {sending ? <Loader size={16} className="text-current" /> : <Send className="h-4 w-4" />}
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

export default SubagentStatusBar;
