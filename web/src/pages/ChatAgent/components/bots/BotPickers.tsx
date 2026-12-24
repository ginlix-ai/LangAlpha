/**
 * A bot's model and where it works, as the composer picks them: the
 * composer's own model picker and workspace menu, opened from a trigger
 * drawn as a form field, so the two sit as a pair in a form.
 */
import { useRef, useState, type ReactNode, type Ref } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ChevronDown, FolderOpen, Layers } from 'lucide-react';
import { CreateWorkspaceDialog } from '@/components/CreateWorkspaceHost';
import { ModelPicker } from '@/components/ui/chat-input.modelPicker';
import { ALL_WORKSPACES_KEY, WorkspacePicker } from '@/components/ui/chat-input.workspacePicker';
import { getModelDisplayName } from '@/components/ui/chat-input.helpers';
import { MarkedModelName } from '@/components/model/ModelMark';
import { useBotWorkspaces } from '@/hooks/useBots';
import { useWorkspace } from '@/hooks/useWorkspace';
import { effortLabelFor } from '@/lib/modelTuning';
import { queryKeys } from '@/lib/queryKeys';
import { useCreateWorkspace } from '../../hooks/useCreateWorkspace';
import { useBotModelMenu, type BotModelChoice } from './botModel';

/** A field-shaped button that opens a picker: the select's height, edge and
 *  fill, a chevron at its end. */
function PickerTrigger({ id, ref, open, disabled, invalid, labelledBy, describedBy, onPress, children }: {
  id?: string;
  /** Its label and then itself, so the name says what is picked. */
  labelledBy?: string;
  ref: Ref<HTMLButtonElement>;
  open: boolean;
  disabled?: boolean;
  invalid?: boolean;
  describedBy?: string;
  onPress: () => void;
  children: ReactNode;
}) {
  return (
    <button
      id={id}
      ref={ref}
      type="button"
      data-slot="input"
      aria-haspopup="dialog"
      aria-expanded={open}
      aria-labelledby={labelledBy}
      aria-describedby={describedBy}
      aria-invalid={invalid || undefined}
      disabled={disabled}
      onClick={onPress}
      className="flex h-9 w-full min-w-0 items-center gap-1.5 rounded-md pl-3 pr-2.5 text-left text-sm disabled:cursor-progress disabled:opacity-60"
      style={{
        backgroundColor: 'var(--color-shell-fill, var(--color-bg-card))',
        border: `1px solid ${invalid ? 'var(--color-loss)' : 'var(--color-shell-edge, var(--color-border-muted))'}`,
        color: 'var(--color-text-primary)',
      }}
    >
      {children}
      <ChevronDown aria-hidden className="ml-auto h-4 w-4 flex-none" style={{ color: 'var(--color-text-tertiary)' }} />
    </button>
  );
}

/**
 * A bot's model and effort: the trigger names them as the composer's pill
 * does ("V4.1-Flash High"), and opens the composer's picker, where the
 * person's default carries a tag and picking it follows the default again.
 */
export function BotModelMenu({ id, labelledBy, value, onChange, inHome, describedBy, invalid, onLeave }: {
  id?: string;
  labelledBy?: string;
  value: BotModelChoice;
  onChange: (next: BotModelChoice) => void;
  inHome: boolean;
  describedBy?: string;
  invalid?: boolean;
  /** Before the picker's "Manage models" leaves for Settings. */
  onLeave?: () => void;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [open, setOpen] = useState(false);
  // Inside the New bot dialog the panel hands focus back here as it closes
  // (ComposerPopover); elsewhere the popover's own focus scope does.
  const triggerRef = useRef<HTMLButtonElement>(null);
  const menu = useBotModelMenu(value, onChange, inHome);
  const model = menu.list.selectedModel;
  const provider = model ? menu.list.metadata?.[model]?.provider : undefined;
  const level = menu.hasLevels ? effortLabelFor(t, menu.tuning.reasoningEffort) : null;
  return (
    <>
      <PickerTrigger
        id={id}
        ref={triggerRef}
        labelledBy={labelledBy}
        open={open}
        // Until the list arrives every model reads as reachable.
        disabled={menu.loading}
        invalid={invalid}
        describedBy={describedBy}
        onPress={() => setOpen(!open)}
      >
        <MarkedModelName
          provider={provider}
          name={model ? getModelDisplayName(model, menu.list.metadata) : t('bots:model.default')}
          nameClassName="min-w-0 truncate font-medium"
          short
        />
        {level && <span className="flex-none text-(--color-text-tertiary)">{level}</span>}
      </PickerTrigger>
      <ModelPicker
        {...menu.list}
        triggerRef={triggerRef}
        isOpen={open}
        onOpenChange={setOpen}
        direction="down"
        onPick={menu.pick}
        onManage={() => {
          onLeave?.();
          navigate('/settings?tab=model');
        }}
        tuning={menu.tuning}
      />
    </>
  );
}

/**
 * Where a bot works: all workspaces or one, from the composer's workspace
 * menu, its first row standing for all of them.
 */
export function BotWorkspaceMenu({ id, labelledBy, value, onChange, describedBy }: {
  id?: string;
  labelledBy?: string;
  value: string | null;
  onChange: (workspaceId: string | null) => void;
  describedBy?: string;
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  // Inside the New bot dialog the panel hands focus back here as it closes
  // (ComposerPopover); elsewhere the popover's own focus scope does.
  const triggerRef = useRef<HTMLButtonElement>(null);
  const [creating, setCreating] = useState(false);
  const createWorkspace = useCreateWorkspace();
  const queryClient = useQueryClient();
  const workspaces = useBotWorkspaces();
  // Keep the current workspace checked even if the first page omits it.
  const listed = workspaces.find((w) => w.workspace_id === value);
  const { data: picked } = useWorkspace(listed ? null : value);
  const name = listed?.name ?? picked?.name;
  const Icon = value ? FolderOpen : Layers;
  return (
    <>
      <PickerTrigger id={id} ref={triggerRef} open={open} labelledBy={labelledBy} describedBy={describedBy} onPress={() => setOpen(!open)}>
        <Icon aria-hidden className="h-4 w-4 flex-none" style={{ color: 'var(--color-text-tertiary)' }} />
        <span className="min-w-0 truncate font-medium">
          {value ? name ?? t('bots:settings.handsToCurrent') : t('bots:create.whereAll')}
        </span>
      </PickerTrigger>
      <WorkspacePicker
        triggerRef={triggerRef}
        isOpen={open}
        onOpenChange={setOpen}
        workspaces={picked && !listed ? [picked, ...workspaces] : workspaces}
        onCreate={() => setCreating(true)}
        selectedKey={value ?? ALL_WORKSPACES_KEY}
        onPick={(key) => onChange(key === ALL_WORKSPACES_KEY ? null : key)}
        direction="down"
        label={t('bots:create.whereLabel')}
        allRow={{ label: t('bots:create.whereAll'), hint: t('bots:create.whereAllHint') }}
      />
      {creating && (
        <CreateWorkspaceDialog
          isOpen
          pickerTrigger={triggerRef}
          onClose={() => setCreating(false)}
          onCreate={createWorkspace}
          onComplete={(workspace) => {
            // Show the selection immediately, even before the list refreshes.
            queryClient.setQueryData(queryKeys.workspaces.detail(workspace.workspace_id), workspace);
            onChange(workspace.workspace_id);
          }}
        />
      )}
    </>
  );
}
