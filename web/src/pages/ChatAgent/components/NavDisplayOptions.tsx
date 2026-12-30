import { useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { SlidersHorizontal } from 'lucide-react';
import { Popover, PopoverTrigger, PopoverContent } from '@/components/ui/popover';
import { useNavPrefs, setNavPrefs, type BotThreadsOrder, type BotThreadsPlace, type NavOrderBy } from '../utils/navPrefs';
import '@/components/Sidebar/Sidebar.css';

const WORKSPACE_CHOICES: readonly (number | 'all')[] = [5, 10, 'all'];
const THREAD_CHOICES: readonly number[] = [5, 10, 20];
const ORDER_CHOICES: readonly NavOrderBy[] = ['activity', 'name', 'custom'];
const BOT_THREADS_CHOICES: readonly BotThreadsPlace[] = ['bot', 'workspace', 'both'];
const BOT_ORDER_CHOICES: readonly BotThreadsOrder[] = ['activity', 'created'];
const BOT_START_CHOICES = ['open', 'folded'] as const;

interface ChoiceGroupProps<T extends string | number> {
  label: string;
  choices: readonly T[];
  value: T;
  format: (choice: T) => string;
  onSelect: (choice: T) => void;
}

function ChoiceGroup<T extends string | number>({ label, choices, value, format, onSelect }: ChoiceGroupProps<T>) {
  const labelId = useId();
  return (
    <div role="group" aria-labelledby={labelId}>
      <div id={labelId} className="text-xs font-medium mb-1.5" style={{ color: 'var(--color-text-secondary)' }}>
        {label}
      </div>
      <div
        className="flex rounded-lg overflow-hidden"
        style={{ border: '1px solid var(--color-border-muted)' }}
      >
        {choices.map((choice) => (
          <button
            type="button"
            key={String(choice)}
            onClick={() => onSelect(choice)}
            aria-pressed={value === choice}
            className="flex-1 flex items-center justify-center px-2 py-1.5 text-xs font-medium transition-colors"
            style={{
              backgroundColor: value === choice ? 'var(--color-graphite-soft)' : 'transparent',
              color: value === choice ? 'var(--color-graphite)' : 'var(--color-text-tertiary)',
            }}
          >
            {format(choice)}
          </button>
        ))}
      </div>
    </div>
  );
}

/** A section's display options, behind the sliders button in its header. */
function DisplayOptions({ label, children }: { label: string; children: ReactNode }) {
  return (
    <Popover>
      <PopoverTrigger asChild>
        <button type="button" className="nav-panel-dismiss-btn sidebar-section-action-btn tap-target" title={label} aria-label={label}>
          <SlidersHorizontal className="h-4 w-4" style={{ color: 'var(--color-text-tertiary)' }} />
        </button>
      </PopoverTrigger>
      <PopoverContent align="start" sideOffset={6} className="w-56 p-3 space-y-3">
        {children}
      </PopoverContent>
    </Popover>
  );
}

/**
 * Display options for the workspace tree: its order, how many workspaces stay
 * visible, and the thread page size per workspace. Persisted via navPrefs.
 */
export default function NavDisplayOptions() {
  const { t } = useTranslation();
  const { workspaceLimit, threadPageSize, orderBy } = useNavPrefs();
  return (
    <DisplayOptions label={t('nav.displayOptions')}>
      <ChoiceGroup
        label={t('nav.orderBy')}
        choices={ORDER_CHOICES}
        value={orderBy}
        format={(c) => (c === 'activity' ? t('workspace.activity') : c === 'name' ? t('common.name') : t('workspace.custom'))}
        onSelect={(c) => setNavPrefs({ orderBy: c })}
      />
      <ChoiceGroup
        label={t('nav.workspacesShown')}
        choices={WORKSPACE_CHOICES}
        value={workspaceLimit}
        format={(c) => (c === 'all' ? t('nav.all') : String(c))}
        onSelect={(c) => setNavPrefs({ workspaceLimit: c })}
      />
      <ChoiceGroup
        label={t('nav.threadsPerWorkspace')}
        choices={THREAD_CHOICES}
        value={threadPageSize}
        format={(c) => String(c)}
        onSelect={(c) => setNavPrefs({ threadPageSize: c })}
      />
    </DisplayOptions>
  );
}

/** Display options for the threads the bots handed work to: where they are
 *  listed and, under their bots, in what order and whether they start open. */
export function BotDisplayOptions() {
  const { t } = useTranslation();
  const { botThreadsIn, botThreadsOrder, botThreadsOpen } = useNavPrefs();
  return (
    <DisplayOptions label={t('nav.bots.displayOptions')}>
      <ChoiceGroup
        label={t('nav.bots.threadsIn')}
        choices={BOT_THREADS_CHOICES}
        value={botThreadsIn}
        format={(c) => (c === 'bot' ? t('nav.bots.underBot') : c === 'workspace' ? t('nav.bots.inWorkspace') : t('nav.bots.inBoth'))}
        onSelect={(c) => setNavPrefs({ botThreadsIn: c })}
      />
      {/* Both are of the lists under the bots, which "Workspace" has none of. */}
      {botThreadsIn !== 'workspace' && (<>
        <ChoiceGroup
          label={t('nav.bots.threadsOrder')}
          choices={BOT_ORDER_CHOICES}
          value={botThreadsOrder}
          format={(c) => (c === 'created' ? t('nav.bots.orderCreated') : t('workspace.activity'))}
          onSelect={(c) => setNavPrefs({ botThreadsOrder: c })}
        />
        <ChoiceGroup
          label={t('nav.bots.threadsStart')}
          choices={BOT_START_CHOICES}
          value={botThreadsOpen ? 'open' : 'folded'}
          format={(c) => (c === 'open' ? t('nav.bots.startOpen') : t('nav.bots.startFolded'))}
          onSelect={(c) => setNavPrefs({ botThreadsOpen: c === 'open' })}
        />
      </>)}
    </DisplayOptions>
  );
}
