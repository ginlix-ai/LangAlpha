import { useCallback, useMemo, useRef, useState, type RefObject } from 'react';
import { Check, ChevronDown, ChevronRight, FolderOpen, Layers, Radar } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import {
  DropdownMenuItem, DropdownMenuSeparator, DropdownMenuSub, DropdownMenuSubContent, DropdownMenuSubTrigger,
} from './dropdown-menu';
import { IconToggle, PillToggle, SubagentsGlyph } from './chat-input.parts';
import type { ToolbarItem } from './chat-input.useToolbarFold';
import type { ComposerScope, Workspace } from './chat-input.types';
import { ALL_WORKSPACES_KEY, WorkspacePicker } from './chat-input.workspacePicker';

/**
 * The composer's foldable toolbar, declared once in PRIORITY order: the first
 * item is the last to fold, and that same order is the inline render order, so
 * folding only ever removes controls from the tail — nothing shifts position.
 *
 * Each item carries its inline render, its ⋯-menu render and a group tag;
 * separators between groups are emitted by the menu loop, never by hand.
 */
export function useToolbarItems({
  subagentsAllowed,
  onToggleSubagents,
  watchMode,
  setWatchMode,
  marketWatchEnabled,
  workspaces,
  selectedWorkspaceId,
  onWorkspaceChange,
  scope,
  onScopeChange,
  emptyWorkspacesHint,
  menuDirection = 'up',
  menuContainer = null,
  draftRef,
  subagentsRef,
}: {
  /** Null while the thread's value is not read, which hides the toggle. */
  subagentsAllowed: boolean | null;
  onToggleSubagents: (next: boolean) => void;
  watchMode: boolean;
  setWatchMode: (v: boolean) => void;
  marketWatchEnabled: boolean;
  workspaces?: Workspace[] | null;
  selectedWorkspaceId?: string | null;
  onWorkspaceChange?: ((wsId: string) => void) | null;
  scope?: ComposerScope;
  onScopeChange?: ((scope: ComposerScope) => void) | null;
  emptyWorkspacesHint?: string | null;
  menuDirection?: 'up' | 'down';
  /** The composer, which a phone portals the pickers into. */
  menuContainer?: HTMLElement | null;
  /** The composer's text field, where a pick made with the pointer leaves focus. */
  draftRef?: RefObject<HTMLTextAreaElement | null>;
  /** The subagents toggle, which its default offer is anchored to. */
  subagentsRef?: RefObject<HTMLButtonElement | null>;
}): ToolbarItem[] {
  const { t } = useTranslation();

  const [showWorkspaceMenu, setShowWorkspaceMenu] = useState(false);
  const workspaceBtnRef = useRef<HTMLButtonElement>(null);

  // A host that lets the user say where the agent works passes a scope.
  const hasScopePicker = !!onScopeChange;

  const allSelected = scope === 'all';
  const scopeLabel = allSelected
    ? t('agents.chiefOfStaff')
    : workspaces?.find((w) => w.workspace_id === selectedWorkspaceId)?.name || t('nav.workspaceFallback');
  // Shown in the picker when the host can say why its workspace list is empty.
  const noWorkspacesHint = !workspaces?.length ? emptyWorkspacesHint : null;
  const hasSecondSection = !!workspaces?.length || !!noWorkspacesHint;
  const pickAll = useCallback(() => {
    if (scope !== 'all') onScopeChange?.('all');
  }, [scope, onScopeChange]);
  // Workspace before scope, so a host keyed on the active workspace never
  // pairs the workspace scope with the previously selected workspace.
  const pickWorkspace = useCallback((id: string) => {
    if (id !== selectedWorkspaceId) onWorkspaceChange?.(id);
    if (scope !== 'workspace') onScopeChange?.('workspace');
  }, [scope, onScopeChange, selectedWorkspaceId, onWorkspaceChange]);

  const subagentsOn = subagentsAllowed === true;

  return useMemo<ToolbarItem[]>(() => [
    {
      id: 'scope',
      group: 'agent',
      // The one control that says where a send goes, so it is the last to fold.
      visible: hasScopePicker,
      inline: ({ measureOnly }) => {
        const pill = (
          <PillToggle
            active={showWorkspaceMenu}
            onToggle={() => setShowWorkspaceMenu(!showWorkspaceMenu)}
            icon={allSelected ? Layers : FolderOpen}
            label={scopeLabel}
            title={t('agents.pickWhere')}
            trailing={<ChevronDown className="h-3 w-3 flex-none" />}
            aria="expanded"
            gap={4}
            className="min-w-0"
            labelClassName="min-w-0 max-w-[120px] truncate"
            buttonRef={measureOnly ? undefined : workspaceBtnRef}
            measureOnly={measureOnly}
          />
        );
        if (measureOnly) return pill;
        return (
          <>
            {pill}
            <WorkspacePicker
              triggerRef={workspaceBtnRef}
              isOpen={showWorkspaceMenu}
              onOpenChange={setShowWorkspaceMenu}
              workspaces={workspaces ?? []}
              selectedKey={allSelected ? ALL_WORKSPACES_KEY : selectedWorkspaceId ?? null}
              onPick={(key) => (key === ALL_WORKSPACES_KEY ? pickAll() : pickWorkspace(key))}
              emptyHint={noWorkspacesHint}
              direction={menuDirection}
              container={menuContainer}
              draftRef={draftRef}
            />
          </>
        );
      },
      menu: () => (
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            {allSelected ? <Layers className="h-4 w-4 flex-none" /> : <FolderOpen className="h-4 w-4 flex-none" />}
            <span className="min-w-0 max-w-[120px] truncate">{scopeLabel}</span>
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 overflow-y-auto">
            <DropdownMenuItem title={t('agents.chiefOfStaffHint')} onSelect={pickAll}>
              <Layers className="h-4 w-4 shrink-0" />
              <span className="truncate">{t('agents.chiefOfStaff')}</span>
              {allSelected && <Check className="ml-auto h-4 w-4 shrink-0" />}
            </DropdownMenuItem>
            {hasSecondSection && <DropdownMenuSeparator />}
            {workspaces?.map((ws) => (
              <DropdownMenuItem key={ws.workspace_id} onSelect={() => pickWorkspace(ws.workspace_id)}>
                <FolderOpen className="h-4 w-4 shrink-0" />
                <span className="truncate">{ws.name}</span>
                {!allSelected && ws.workspace_id === selectedWorkspaceId && <Check className="ml-auto h-4 w-4 shrink-0" />}
              </DropdownMenuItem>
            ))}
            {noWorkspacesHint && (
              <DropdownMenuItem disabled>
                <span className="text-xs">{noWorkspacesHint}</span>
              </DropdownMenuItem>
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      ),
    },
    {
      id: 'subagents',
      group: 'toggle',
      // Pressed means on, the default, so the ⋯ dot stays off: lit for the
      // usual state it would never mean anything.
      visible: subagentsAllowed !== null,
      inline: ({ measureOnly }) => (
        <IconToggle
          active={subagentsOn}
          onToggle={() => onToggleSubagents(!subagentsOn)}
          label={t('chatView:chat.pills.subagents')}
          tooltip={t(subagentsOn ? 'chatView:chat.pills.subagentsOn' : 'chatView:chat.pills.subagentsOff')}
          measureOnly={measureOnly}
          buttonRef={measureOnly ? undefined : subagentsRef}
        >
          <SubagentsGlyph on={subagentsOn} />
        </IconToggle>
      ),
      // Under the switch, the page that says what each subagent is. Quieter
      // than the switch and indented to its label, so it reads as part of
      // the same item rather than a second control.
      menu: () => (
        <>
          <DropdownMenuItem
            onSelect={(e) => { e.preventDefault(); onToggleSubagents(!subagentsOn); }}
          >
            <SubagentsGlyph
              on={subagentsOn}
              style={subagentsOn ? { color: 'var(--color-graphite)' } : undefined}
            />
            <span>{t('chatView:chat.pills.subagents')}</span>
            {subagentsOn && <Check className="ml-auto h-4 w-4" style={{ color: 'var(--color-graphite)' }} />}
          </DropdownMenuItem>
          <DropdownMenuItem asChild className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            <Link to="/plugins?tab=subagents">
              <span className="w-4 flex-none" aria-hidden />
              <span>{t('chatView:chat.pills.manageSubagents')}</span>
              <ChevronRight className="ml-auto h-3.5 w-3.5" aria-hidden />
            </Link>
          </DropdownMenuItem>
        </>
      ),
    },
    {
      id: 'watch',
      group: 'toggle',
      visible: marketWatchEnabled,
      active: watchMode,
      inline: ({ measureOnly }) => (
        <IconToggle
          active={watchMode}
          onToggle={() => setWatchMode(!watchMode)}
          label={t('chatView:chat.pills.watch')}
          tooltip={t(watchMode ? 'chatView:chat.pills.watchOn' : 'chatView:chat.pills.watchOff')}
          measureOnly={measureOnly}
        >
          <Radar className={watchMode ? 'h-6 w-6 rounded-full bg-(--color-graphite) p-1 text-(--color-bg-page)' : 'h-4 w-4'} />
        </IconToggle>
      ),
      menu: () => (
        <DropdownMenuItem
          title={t('chatView:chat.pills.watchTitle')}
          onSelect={(e) => { e.preventDefault(); setWatchMode(!watchMode); }}
        >
          <Radar className="h-4 w-4" style={watchMode ? { color: 'var(--color-graphite)' } : undefined} />
          <span>{t('chatView:chat.pills.watch')}</span>
          {watchMode && <Check className="ml-auto h-4 w-4" style={{ color: 'var(--color-graphite)' }} />}
        </DropdownMenuItem>
      ),
    },
  ], [
    subagentsAllowed, subagentsOn, onToggleSubagents,
    watchMode, setWatchMode, marketWatchEnabled, showWorkspaceMenu,
    workspaces, selectedWorkspaceId, t,
    hasScopePicker, allSelected, scopeLabel, noWorkspacesHint, hasSecondSection,
    pickAll, pickWorkspace, menuDirection, menuContainer, draftRef, subagentsRef,
  ]);
}
