import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Link, Navigate, useParams } from 'react-router';
import { Bell, CalendarDays, FileText, Video, type LucideIcon } from 'lucide-react';
import { cn } from '@/lib/utils';
import Briefings from './tools/Briefings';
import CallCalendar from './tools/CallCalendar';
import CallSummarizer from './tools/CallSummarizer';
import MeetingAgent from './tools/MeetingAgent';

export type ToolId = 'meeting-agent' | 'calendar' | 'summarizer' | 'briefings';

interface ToolEntry {
  id: ToolId;
  icon: LucideIcon;
  labelKey: string;
  Page: () => ReactNode;
}

const TOOLS: readonly ToolEntry[] = [
  { id: 'meeting-agent', icon: Video, labelKey: 'calls:tools.meetingAgent', Page: MeetingAgent },
  { id: 'calendar', icon: CalendarDays, labelKey: 'calls:tools.calendar', Page: CallCalendar },
  { id: 'summarizer', icon: FileText, labelKey: 'calls:tools.summarizer', Page: CallSummarizer },
  { id: 'briefings', icon: Bell, labelKey: 'calls:tools.briefings', Page: Briefings },
];

const toolPath = (id: ToolId) => `/calls/${id}`;

function ToolMenu({ active }: { active: ToolId }) {
  const { t } = useTranslation();
  return (
    <nav aria-label={t('calls:tools.heading')} className="flex flex-col gap-0.5">
      <h2 className="mb-2 px-3 text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('calls:tools.heading')}
      </h2>
      {TOOLS.map(({ id, icon: Icon, labelKey }) => {
        const selected = id === active;
        return (
          <Link
            key={id}
            to={toolPath(id)}
            aria-current={selected ? 'page' : undefined}
            className={cn(
              'flex items-center gap-3 rounded-lg px-3 py-2 text-sm transition-colors',
              selected ? 'bg-(--color-bg-hover) font-medium' : 'hover:bg-(--color-bg-hover)',
            )}
            style={{ color: selected ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
          >
            <Icon aria-hidden="true" className="h-4 w-4 shrink-0" />
            {t(labelKey)}
          </Link>
        );
      })}
    </nav>
  );
}

/** The narrow screen's tool picker: the same entries as a row of chips. */
function ToolChips({ active }: { active: ToolId }) {
  const { t } = useTranslation();
  return (
    <nav aria-label={t('calls:tools.heading')} className="flex gap-1.5 overflow-x-auto px-4 pb-2 md:hidden">
      {TOOLS.map(({ id, icon: Icon, labelKey }) => (
        <Link
          key={id}
          to={toolPath(id)}
          aria-current={id === active ? 'page' : undefined}
          className={cn(
            'flex shrink-0 items-center gap-1.5 rounded-full border px-3 py-1.5 text-xs transition-colors',
            id === active ? 'bg-(--color-bg-hover)' : 'hover:bg-(--color-bg-hover)',
          )}
          style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}
        >
          <Icon aria-hidden="true" className="h-3.5 w-3.5" />
          {t(labelKey)}
        </Link>
      ))}
    </nav>
  );
}

/** /calls and /calls/:tool: the call tools, one at a time, beside their menu. */
function CallsPage() {
  const { t } = useTranslation();
  const { tool } = useParams<{ tool?: string }>();
  const entry = TOOLS.find((candidate) => candidate.id === tool);
  if (!entry) return <Navigate to={toolPath('calendar')} replace />;
  const { Page } = entry;
  return (
    <div className="flex h-full flex-col bg-(--color-bg-page)">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div className="flex min-h-0 flex-1 pt-(--page-top)">
        <aside
          className="hidden w-60 shrink-0 border-r px-3 py-4 md:block"
          style={{ borderColor: 'var(--color-border-muted)' }}
          aria-label={t('calls:title')}
        >
          <ToolMenu active={entry.id} />
        </aside>
        <div className="flex min-w-0 flex-1 flex-col">
          <ToolChips active={entry.id} />
          <Page />
        </div>
      </div>
    </div>
  );
}

export default CallsPage;
