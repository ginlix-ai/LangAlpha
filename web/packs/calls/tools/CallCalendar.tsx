import { useId, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { Building2, ChevronLeft, ChevronRight, ExternalLink, ListFilter, Plus, Video, X } from 'lucide-react';
import { formatApiErrorDetail } from '@/api/errors';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { Select } from '@/components/ui/select';
import { ToggleSwitch } from '@/components/ui/switch';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { clockTime, compactNumber, createDateFormatter, fixed2, shortWeekday } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { EarningsEvent, Meeting, Preferences } from '../api';
import { ToolHeader, ToolTabs } from '../components/chrome';
import { TickerPicker } from '../components/TickerPicker';
import { MONO } from '../components/constants';
import { ErrorText, FieldLabel, GuideField, LanguageField, Notice, ToolCard } from '../components/ui';
import { useCalendar, useCallsStatus, usePreferences, useSavePreferences } from '../hooks';

type View = 'week' | 'month';
type Tab = 'calendar' | 'preferences';

const monthTitle = createDateFormatter({ month: 'long' });
const monthDayTitle = createDateFormatter({ month: 'long', day: 'numeric' });
const yearTitle = createDateFormatter({ year: 'numeric' });

const DAY = 86_400_000;

/** `YYYY-MM-DD` of a local date. */
function dayKey(d: Date): string {
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

function startOfDay(d: Date): Date {
  return new Date(d.getFullYear(), d.getMonth(), d.getDate());
}

function addDays(d: Date, n: number): Date {
  return new Date(d.getFullYear(), d.getMonth(), d.getDate() + n);
}

function startOfWeek(d: Date, weekStartsOn: 0 | 1): Date {
  const day = startOfDay(d);
  return addDays(day, -((day.getDay() - weekStartsOn + 7) % 7));
}

/** The days a view draws: one week, or the weeks that cover the month. */
function visibleDays(anchor: Date, view: View, weekStartsOn: 0 | 1): Date[] {
  if (view === 'week') {
    const first = startOfWeek(anchor, weekStartsOn);
    return Array.from({ length: 7 }, (_, i) => addDays(first, i));
  }
  const first = startOfWeek(new Date(anchor.getFullYear(), anchor.getMonth(), 1), weekStartsOn);
  const last = new Date(anchor.getFullYear(), anchor.getMonth() + 1, 0);
  const weeks = Math.ceil((Math.round((last.getTime() - first.getTime()) / DAY) + 1) / 7);
  return Array.from({ length: weeks * 7 }, (_, i) => addDays(first, i));
}

function rangeTitle(days: Date[], view: View, anchor: Date, locale: string): { main: string; year: string } {
  const first = days[0];
  const last = days[days.length - 1];
  if (view === 'month') return { main: monthTitle(anchor, locale), year: yearTitle(anchor, locale) };
  const sameMonth = first.getMonth() === last.getMonth();
  const main = sameMonth
    ? `${monthDayTitle(first, locale)}–${last.getDate()}`
    : `${monthDayTitle(first, locale)} – ${monthDayTitle(last, locale)}`;
  return { main, year: yearTitle(last, locale) };
}

function EarningsChip({ event, compact }: { event: EarningsEvent; compact: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const reported = event.eps_actual !== null;
  return (
    <div
      className="flex items-center gap-1.5 rounded-md border px-2 py-1 text-xs"
      style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
      title={t('calls:calendar.earningsTitle', { symbol: event.symbol })}
    >
      <Building2 aria-hidden="true" className="h-3 w-3 shrink-0" style={{ color: 'var(--color-accent-primary)' }} />
      <span className="font-medium" style={{ ...MONO, color: 'var(--color-text-primary)' }}>
        {event.symbol}
      </span>
      {!compact ? (
        <span className="truncate" style={{ ...MONO, color: 'var(--color-text-tertiary)' }}>
          {reported
            ? t('calls:calendar.epsActual', { value: fixed2(event.eps_actual ?? 0, locale) })
            : event.eps_estimated !== null
              ? t('calls:calendar.epsEstimate', { value: fixed2(event.eps_estimated, locale) })
              : event.revenue_estimated !== null
                ? t('calls:calendar.revenueEstimate', { value: compactNumber(event.revenue_estimated, locale) })
                : t('calls:calendar.earnings')}
        </span>
      ) : null}
    </div>
  );
}

function MeetingChip({ meeting, onOpen }: { meeting: Meeting; onOpen: () => void }) {
  const locale = useLocale();
  return (
    <button
      type="button"
      onClick={onOpen}
      className="flex w-full items-center gap-1.5 rounded-md border px-2 py-1 text-left text-xs transition-colors hover:bg-(--color-bg-hover)"
      style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
      title={meeting.title}
    >
      <Video aria-hidden="true" className="h-3 w-3 shrink-0" style={{ color: 'var(--color-text-secondary)' }} />
      <span className="shrink-0" style={{ ...MONO, color: 'var(--color-text-tertiary)' }}>
        {clockTime(new Date(meeting.starts_at), locale)}
      </span>
      <span
        className={cn('truncate', meeting.status === 'cancelled' && 'line-through')}
        style={{ color: 'var(--color-text-primary)' }}
      >
        {meeting.title}
      </span>
    </button>
  );
}

function Grid({
  days,
  view,
  anchor,
  earnings,
  meetings,
}: {
  days: Date[];
  view: View;
  anchor: Date;
  earnings: EarningsEvent[];
  meetings: Meeting[];
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const navigate = useNavigate();
  const today = dayKey(new Date(now));
  const byDay = useMemo(() => {
    const map = new Map<string, { earnings: EarningsEvent[]; meetings: Meeting[] }>();
    for (const e of earnings) {
      const entry = map.get(e.date) ?? { earnings: [], meetings: [] };
      entry.earnings.push(e);
      map.set(e.date, entry);
    }
    for (const m of meetings) {
      const key = dayKey(new Date(m.starts_at));
      const entry = map.get(key) ?? { earnings: [], meetings: [] };
      entry.meetings.push(m);
      map.set(key, entry);
    }
    return map;
  }, [earnings, meetings]);
  const month = view === 'month';
  const limit = month ? 3 : 50;

  return (
    <div className="min-w-[700px]">
      <div className="grid grid-cols-7 border-b" style={{ borderColor: 'var(--color-border-muted)' }}>
        {days.slice(0, 7).map((d) => (
          <div key={d.getDay()} className="px-3 py-2 text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>
            {shortWeekday(d, locale)}
          </div>
        ))}
      </div>
      <div className={cn('grid grid-cols-7', month ? 'auto-rows-[minmax(120px,1fr)]' : 'min-h-[60vh]')}>
        {days.map((d, index) => {
          const key = dayKey(d);
          const items = byDay.get(key);
          const isToday = key === today;
          const outside = month && d.getMonth() !== anchor.getMonth();
          const all = [
            ...(items?.earnings.map((e) => ({ kind: 'e' as const, e })) ?? []),
            ...(items?.meetings.map((m) => ({ kind: 'm' as const, m })) ?? []),
          ];
          return (
            <div
              key={key}
              className={cn('flex min-w-0 flex-col gap-1.5 px-2 py-2', index % 7 !== 0 && 'border-l', month && 'border-b')}
              style={{ borderColor: 'var(--color-border-muted)', opacity: outside ? 0.45 : 1 }}
            >
              <span
                className="grid h-7 w-7 place-items-center rounded-full text-sm"
                style={
                  isToday
                    ? { ...MONO, background: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }
                    : { ...MONO, color: 'var(--color-text-tertiary)' }
                }
                aria-current={isToday ? 'date' : undefined}
              >
                {d.getDate()}
              </span>
              {all.slice(0, limit).map((item) =>
                item.kind === 'e' ? (
                  <EarningsChip key={`e-${item.e.symbol}`} event={item.e} compact={month} />
                ) : (
                  <MeetingChip key={`m-${item.m.meeting_id}`} meeting={item.m} onOpen={() => navigate('/calls/meeting-agent', { state: { meetingId: item.m.meeting_id } })} />
                ),
              )}
              {all.length > limit ? (
                <span className="px-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                  {t('calls:calendar.more', { count: all.length - limit })}
                </span>
              ) : null}
            </div>
          );
        })}
      </div>
    </div>
  );
}

function BookMenu({ onManageTickers }: { onManageTickers: () => void }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button size="sm" className="gap-1.5">
          <Plus aria-hidden="true" className="h-4 w-4" />
          {t('calls:calendar.bookManage')}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-72">
        <DropdownMenuLabel className="flex items-center gap-2 text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>
          <Video aria-hidden="true" className="h-3.5 w-3.5" />
          {t('calls:tools.meetingAgent')}
        </DropdownMenuLabel>
        <DropdownMenuItem onSelect={() => navigate('/calls/meeting-agent')} className="justify-between">
          {t('calls:calendar.bookMeeting')}
          <Plus aria-hidden="true" className="h-4 w-4" />
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <DropdownMenuLabel className="flex items-center gap-2 text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>
          <Building2 aria-hidden="true" className="h-3.5 w-3.5" />
          {t('calls:calendar.earningsManager')}
        </DropdownMenuLabel>
        <DropdownMenuItem onSelect={onManageTickers} className="justify-between">
          {t('calls:calendar.manageTickers')}
          <ExternalLink aria-hidden="true" className="h-4 w-4" />
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <div className="px-2.5 py-2 text-xs leading-5" style={{ color: 'var(--color-text-secondary)' }}>
          <span
            className="mb-1.5 inline-block rounded px-1.5 py-0.5 text-[11px] font-medium"
            style={{ background: 'var(--color-bg-hover)', color: 'var(--color-text-primary)' }}
          >
            {t('calls:calendar.tip')}
          </span>
          <p>{t('calls:calendar.tipBody')}</p>
        </div>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

function CalendarTab({ prefs, onManageTickers }: { prefs: Preferences; onManageTickers: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const [view, setView] = useState<View>('week');
  const [anchor, setAnchor] = useState(() => startOfDay(new Date(now)));
  const save = useSavePreferences();
  const days = useMemo(() => visibleDays(anchor, view, prefs.week_starts_on), [anchor, view, prefs.week_starts_on]);
  const start = dayKey(days[0]);
  const end = dayKey(days[days.length - 1]);
  const { data, error, isFetching } = useCalendar(start, end);
  const title = rangeTitle(days, view, anchor, locale);
  const step = (direction: -1 | 1) =>
    setAnchor((a) => (view === 'week' ? addDays(a, 7 * direction) : new Date(a.getFullYear(), a.getMonth() + direction, 1)));
  const toggle = (field: 'show_earnings' | 'show_meetings', value: boolean) =>
    save.mutate({ ...prefs, [field]: value }, { onError: (e) => toast({ variant: 'destructive', title: formatApiErrorDetail(e, t) }) });

  return (
    <>
      <div className="flex flex-wrap items-center gap-2 px-4 py-3 sm:px-6">
        <Button variant="outline" size="sm" aria-label={t('calls:calendar.previous')} onClick={() => step(-1)}>
          <ChevronLeft aria-hidden="true" className="h-4 w-4" />
        </Button>
        <Button variant="outline" size="sm" onClick={() => setAnchor(startOfDay(new Date(now)))}>
          {t('calls:calendar.today')}
        </Button>
        <Button variant="outline" size="sm" aria-label={t('calls:calendar.next')} onClick={() => step(1)}>
          <ChevronRight aria-hidden="true" className="h-4 w-4" />
        </Button>
        <h2 className="title-font ml-2 text-lg font-semibold" aria-live="polite" style={{ color: 'var(--color-text-primary)' }}>
          {title.main}, <span style={{ color: 'var(--color-text-tertiary)' }}>{title.year}</span>
        </h2>
        <div className="ml-auto flex flex-wrap items-center gap-2">
          <Select
            value={view}
            onChange={(e) => setView(e.target.value as View)}
            aria-label={t('calls:calendar.view')}
            className="w-32"
          >
            <option value="week">{t('calls:calendar.week')}</option>
            <option value="month">{t('calls:calendar.month')}</option>
          </Select>
          <span aria-hidden="true" className="mx-1 hidden h-6 w-px sm:block" style={{ background: 'var(--color-border-muted)' }} />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="outline" size="sm" className="gap-1.5">
                <ListFilter aria-hidden="true" className="h-4 w-4" />
                {t('calls:calendar.filter')}
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuCheckboxItem checked={prefs.show_earnings} onCheckedChange={(v) => toggle('show_earnings', v === true)}>
                {t('calls:calendar.showEarnings')}
              </DropdownMenuCheckboxItem>
              <DropdownMenuCheckboxItem checked={prefs.show_meetings} onCheckedChange={(v) => toggle('show_meetings', v === true)}>
                {t('calls:calendar.showMeetings')}
              </DropdownMenuCheckboxItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <BookMenu onManageTickers={onManageTickers} />
        </div>
      </div>
      {error ? (
        <div className="px-6 pb-3">
          <ErrorText>{formatApiErrorDetail(error, t)}</ErrorText>
        </div>
      ) : null}
      {data?.earnings_note ? (
        <div className="px-6 pb-3">
          <Notice tone="neutral">{t('calls:calendar.noSource')}</Notice>
        </div>
      ) : null}
      {prefs.show_earnings && prefs.tickers.length === 0 ? (
        <div className="px-6 pb-3">
          <Notice tone="neutral">
            {t('calls:calendar.noTickers')}{' '}
            <button type="button" className="tap-target underline underline-offset-2" onClick={onManageTickers}>
              {t('calls:calendar.manageTickers')}
            </button>
          </Notice>
        </div>
      ) : null}
      <div
        className={cn('min-h-0 flex-1 overflow-auto border-t transition-opacity', isFetching && !data && 'opacity-60')}
        style={{ borderColor: 'var(--color-border-muted)' }}
        aria-busy={isFetching}
      >
        <Grid days={days} view={view} anchor={anchor} earnings={data?.earnings ?? []} meetings={data?.meetings ?? []} />
      </div>
    </>
  );
}

function PreferencesTab({ prefs }: { prefs: Preferences }) {
  const { t } = useTranslation();
  const base = useId();
  const status = useCallsStatus();
  const save = useSavePreferences();
  const [draft, setDraft] = useState<Preferences>(prefs);
  // Saved here or in another tab: the form starts again from what is stored.
  const [stored, setStored] = useState(prefs);
  if (stored !== prefs) {
    setStored(prefs);
    setDraft(prefs);
  }
  const dirty = JSON.stringify(draft) !== JSON.stringify(prefs);

  return (
    <div className="min-h-0 flex-1 overflow-y-auto px-[clamp(16px,3vw,32px)] pb-12 pt-8">
      <ToolCard
        icon={Building2}
        title={t('calls:prefs.title')}
        footer={
          <>
            <Button variant="ghost" disabled={!dirty || save.isPending} onClick={() => setDraft(prefs)}>
              {t('calls:common.cancel')}
            </Button>
            <Button
              disabled={!dirty || save.isPending}
              onClick={() =>
                save.mutate(draft, { onSuccess: () => toast({ title: t('calls:prefs.saved') }) })
              }
            >
              {save.isPending ? t('calls:common.saving') : t('calls:common.save')}
            </Button>
          </>
        }
      >
        <div>
          <FieldLabel htmlFor={`${base}-tickers`}>{t('calls:prefs.tickers')}</FieldLabel>
          <p className="mb-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('calls:prefs.tickersHint')}
          </p>
          {status.data && !status.data.earnings_source ? (
            <Notice tone="neutral">{t('calls:calendar.noSource')}</Notice>
          ) : (
            <TickerPicker
              id={`${base}-tickers`}
              value={null}
              keepText={false}
              placeholder={t('calls:prefs.addTicker')}
              onChange={(company) => {
                if (company && !draft.tickers.includes(company.symbol)) {
                  setDraft({ ...draft, tickers: [...draft.tickers, company.symbol] });
                }
              }}
            />
          )}
          {draft.tickers.length > 0 ? (
            <ul className="mt-3 flex flex-wrap gap-1.5" aria-label={t('calls:prefs.tickers')}>
              {draft.tickers.map((symbol) => (
                <li
                  key={symbol}
                  className="flex items-center gap-1 rounded-full border py-0.5 pl-2.5 pr-1 text-xs"
                  style={{ ...MONO, borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}
                >
                  {symbol}
                  <button
                    type="button"
                    aria-label={t('calls:prefs.removeTicker', { symbol })}
                    className="tap-target rounded-full p-0.5 hover:bg-(--color-bg-hover)"
                    onClick={() => setDraft({ ...draft, tickers: draft.tickers.filter((s) => s !== symbol) })}
                  >
                    <X aria-hidden="true" className="h-3 w-3" />
                  </button>
                </li>
              ))}
            </ul>
          ) : null}
        </div>
        <LanguageField value={draft.default_language} onChange={(v) => setDraft({ ...draft, default_language: v })} />
        <GuideField value={draft.custom_guide ?? ''} onChange={(v) => setDraft({ ...draft, custom_guide: v || null })} />
        <div className="flex flex-col gap-3">
          <div className="flex items-center justify-between gap-4">
            <label htmlFor={`${base}-earn`} className="text-sm" style={{ color: 'var(--color-text-primary)' }}>
              {t('calls:calendar.showEarnings')}
            </label>
            <ToggleSwitch id={`${base}-earn`} checked={draft.show_earnings} onChange={() => setDraft({ ...draft, show_earnings: !draft.show_earnings })} />
          </div>
          <div className="flex items-center justify-between gap-4">
            <label htmlFor={`${base}-meet`} className="text-sm" style={{ color: 'var(--color-text-primary)' }}>
              {t('calls:calendar.showMeetings')}
            </label>
            <ToggleSwitch id={`${base}-meet`} checked={draft.show_meetings} onChange={() => setDraft({ ...draft, show_meetings: !draft.show_meetings })} />
          </div>
          <div className="flex items-center justify-between gap-4">
            <span id={`${base}-week`} className="text-sm" style={{ color: 'var(--color-text-primary)' }}>
              {t('calls:prefs.weekStarts')}
            </span>
            <SegmentedControl
              labelledBy={`${base}-week`}
              value={String(draft.week_starts_on) as '0' | '1'}
              onChange={(v) => setDraft({ ...draft, week_starts_on: v === '1' ? 1 : 0 })}
              options={[
                { value: '0', label: t('calls:prefs.sunday') },
                { value: '1', label: t('calls:prefs.monday') },
              ]}
            />
          </div>
        </div>
        {save.error ? <ErrorText>{formatApiErrorDetail(save.error, t)}</ErrorText> : null}
      </ToolCard>
    </div>
  );
}

/** Call Calendar: booked calls and the tracked tickers' earnings, by week or month. */
function CallCalendar() {
  const { t } = useTranslation();
  const [tab, setTab] = useState<Tab>('calendar');
  const { data: prefs, error } = usePreferences();
  return (
    <>
      <ToolHeader
        title={t('calls:tools.calendar')}
        tabs={
          <ToolTabs
            label={t('calls:tools.calendar')}
            value={tab}
            onChange={setTab}
            options={[
              { value: 'calendar', label: t('calls:calendar.tab') },
              { value: 'preferences', label: t('calls:prefs.tab') },
            ]}
          />
        }
      />
      {error ? (
        <div className="p-6">
          <ErrorText>{formatApiErrorDetail(error, t)}</ErrorText>
        </div>
      ) : !prefs ? null : tab === 'calendar' ? (
        <CalendarTab prefs={prefs} onManageTickers={() => setTab('preferences')} />
      ) : (
        <PreferencesTab prefs={prefs} />
      )}
    </>
  );
}

export default CallCalendar;
