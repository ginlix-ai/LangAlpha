import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { Link } from 'react-router';
import { Bell, Pause, Play, Trash2, X, Zap } from 'lucide-react';
import { formatApiErrorDetail } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { Select } from '@/components/ui/select';
import { SkeletonBar } from '@/components/ui/skeleton';
import { ToggleSwitch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { toast } from '@/components/ui/use-toast';
import { resolveChatWorkspace } from '@/hooks/useHomeWorkspace';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { createDateFormatter, relativeTime } from '@/lib/format';
import type { Automation } from '@/types/automation';
import { BRIEFING_TAG, KIND_DEFAULTS, cronOf, instructionOf, type BriefingKind, type BriefingSpec, type Cadence } from '../briefings';
import { ToolHeader } from '../components/chrome';
import { TickerPicker } from '../components/TickerPicker';
import { LANGUAGES, MONO, browserZone } from '../components/constants';
import { Empty, ErrorText, FieldLabel, ToolCard } from '../components/ui';
import {
  briefingSpec,
  useBriefings,
  useCallsStatus,
  useCreateBriefing,
  useDeleteBriefing,
  usePauseBriefing,
  usePreferences,
  useRunBriefing,
} from '../hooks';

const KINDS: readonly BriefingKind[] = ['morning', 'earnings_recap', 'week_ahead', 'alert'];
const WEEKDAYS = [0, 1, 2, 3, 4, 5, 6] as const;
const longWeekday = createDateFormatter({ weekday: 'long' });
/** 2026-01-04 is a Sunday, so day n of the week is the 4th plus n. */
const weekdayName = (day: number, locale: string) => longWeekday(new Date(2026, 0, 4 + day), locale);

function newSpec(kind: BriefingKind, tickers: string[]): BriefingSpec {
  return { kind, tickers, topics: '', language: 'auto', ...KIND_DEFAULTS[kind] };
}

function BriefingForm() {
  const { t } = useTranslation();
  const base = useId();
  const queryClient = useQueryClient();
  const prefs = usePreferences();
  const status = useCallsStatus();
  const create = useCreateBriefing();
  const locale = useLocale();
  const [spec, setSpec] = useState<BriefingSpec>(() => newSpec('morning', []));
  const set = (patch: Partial<BriefingSpec>) => setSpec((s) => ({ ...s, ...patch }));

  // Open with the calendar's tickers, which most briefings are about.
  const tracked = prefs.data?.tickers;
  const [seededFrom, setSeededFrom] = useState<string[] | undefined>(undefined);
  if (tracked && seededFrom === undefined) {
    setSeededFrom(tracked);
    if (spec.tickers.length === 0) setSpec({ ...spec, tickers: tracked });
  }


  const submit = async () => {
    let workspaceId: string;
    try {
      workspaceId = await resolveChatWorkspace(queryClient, 'all');
    } catch {
      toast({ variant: 'destructive', title: t('calls:common.chatUnavailable') });
      return;
    }
    const label = t(`calls:briefings.kinds.${spec.kind}.name`);
    const scope = spec.tickers.length > 0 ? ` · ${spec.tickers.slice(0, 4).join(', ')}${spec.tickers.length > 4 ? '…' : ''}` : '';
    create.mutate(
      {
        name: `${label}${scope}`.slice(0, 255),
        description: t(`calls:briefings.kinds.${spec.kind}.body`),
        trigger_type: 'cron',
        cron_expression: cronOf(spec),
        timezone: browserZone(),
        instruction: instructionOf(spec),
        workspace_id: workspaceId,
        thread_strategy: 'new',
        max_failures: 3,
        delivery_config: { methods: [] },
        metadata: { [BRIEFING_TAG]: spec },
      },
      {
        onSuccess: () => {
          toast({ title: t('calls:briefings.created'), description: label });
          setSpec(newSpec(spec.kind, tracked ?? []));
        },
      },
    );
  };

  return (
    <ToolCard
      icon={Bell}
      title={t('calls:briefings.new')}
      footer={
        <>
          <Button variant="ghost" onClick={() => setSpec(newSpec(spec.kind, tracked ?? []))}>
            {t('calls:common.reset')}
          </Button>
          <Button onClick={() => void submit()} disabled={create.isPending || (spec.kind === 'alert' && !spec.topics.trim() && spec.tickers.length === 0)}>
            {create.isPending ? t('calls:common.saving') : t('calls:briefings.create')}
          </Button>
        </>
      }
    >
      <div role="radiogroup" aria-label={t('calls:briefings.kind')} className="grid gap-2 sm:grid-cols-2">
        {KINDS.map((kind) => {
          const selected = spec.kind === kind;
          return (
            <button
              key={kind}
              type="button"
              role="radio"
              aria-checked={selected}
              onClick={() => setSpec((s) => ({ ...s, kind, ...KIND_DEFAULTS[kind] }))}
              className="rounded-lg border px-4 py-3 text-left transition-colors hover:bg-(--color-bg-hover)"
              style={{
                borderColor: selected ? 'var(--color-text-primary)' : 'var(--color-border-muted)',
                background: selected ? 'var(--color-bg-hover)' : undefined,
              }}
            >
              <div className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
                {t(`calls:briefings.kinds.${kind}.name`)}
              </div>
              <div className="mt-0.5 text-xs leading-5" style={{ color: 'var(--color-text-tertiary)' }}>
                {t(`calls:briefings.kinds.${kind}.body`)}
              </div>
            </button>
          );
        })}
      </div>

      <div>
        <FieldLabel htmlFor={`${base}-tickers`} optional>
          {t('calls:briefings.tickers')}
        </FieldLabel>
        {status.data?.earnings_source !== false ? (
          <TickerPicker
            id={`${base}-tickers`}
            value={null}
            keepText={false}
            placeholder={t('calls:prefs.addTicker')}
            onChange={(company) => {
              if (company && !spec.tickers.includes(company.symbol)) set({ tickers: [...spec.tickers, company.symbol] });
            }}
          />
        ) : null}
        {spec.tickers.length > 0 ? (
          <ul className="mt-3 flex flex-wrap gap-1.5">
            {spec.tickers.map((symbol) => (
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
                  onClick={() => set({ tickers: spec.tickers.filter((s) => s !== symbol) })}
                >
                  <X aria-hidden="true" className="h-3 w-3" />
                </button>
              </li>
            ))}
          </ul>
        ) : (
          <p className="mt-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('calls:briefings.tickersHint')}
          </p>
        )}
      </div>

      <div>
        <FieldLabel htmlFor={`${base}-topics`} required={spec.kind === 'alert'} optional={spec.kind !== 'alert'}>
          {t('calls:briefings.topics')}
        </FieldLabel>
        <Textarea
          id={`${base}-topics`}
          value={spec.topics}
          onChange={(e) => set({ topics: e.target.value })}
          placeholder={t(`calls:briefings.topicsPlaceholder.${spec.kind}`)}
          rows={3}
          maxLength={2000}
        />
      </div>

      <div className="grid gap-5 sm:grid-cols-3">
        <div>
          <FieldLabel htmlFor={`${base}-cadence`}>{t('calls:briefings.cadence')}</FieldLabel>
          <Select id={`${base}-cadence`} value={spec.cadence} onChange={(e) => set({ cadence: e.target.value as Cadence })} style={{ height: 40 }}>
            <option value="weekdays">{t('calls:briefings.weekdays')}</option>
            <option value="daily">{t('calls:briefings.daily')}</option>
            <option value="weekly">{t('calls:briefings.weekly')}</option>
          </Select>
        </div>
        {spec.cadence === 'weekly' ? (
          <div>
            <FieldLabel htmlFor={`${base}-day`}>{t('calls:briefings.day')}</FieldLabel>
            <Select id={`${base}-day`} value={String(spec.weekday)} onChange={(e) => set({ weekday: Number(e.target.value) })} style={{ height: 40 }}>
              {WEEKDAYS.map((d) => (
                <option key={d} value={d}>
                  {weekdayName(d, locale)}
                </option>
              ))}
            </Select>
          </div>
        ) : null}
        <div>
          <FieldLabel htmlFor={`${base}-time`}>{t('calls:briefings.time')}</FieldLabel>
          <Input id={`${base}-time`} type="time" value={spec.time} onChange={(e) => set({ time: e.target.value })} className="h-10" style={MONO} />
        </div>
      </div>
      <p className="-mt-3 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('calls:meeting.inZone', { zone: browserZone() })}
      </p>

      <div className="grid gap-5 sm:grid-cols-2">
        <div>
          <FieldLabel htmlFor={`${base}-lang`}>{t('calls:common.language')}</FieldLabel>
          <Select id={`${base}-lang`} value={spec.language} onChange={(e) => set({ language: e.target.value })} style={{ height: 40 }}>
            {LANGUAGES.map((code) => (
              <option key={code} value={code}>
                {t(`calls:languages.${code}`)}
              </option>
            ))}
          </Select>
        </div>
        <div className="flex items-end justify-between gap-4 pb-2">
          <label htmlFor={`${base}-quiet`} className="text-sm" style={{ color: 'var(--color-text-primary)' }}>
            {t('calls:briefings.quiet')}
          </label>
          <ToggleSwitch id={`${base}-quiet`} checked={spec.quiet} onChange={() => set({ quiet: !spec.quiet })} />
        </div>
      </div>
      {create.error ? <ErrorText>{formatApiErrorDetail(create.error, t)}</ErrorText> : null}
    </ToolCard>
  );
}

function scheduleText(
  automation: Automation,
  t: (key: string, options?: Record<string, unknown>) => string,
  locale: string,
): string {
  const spec = briefingSpec(automation);
  if (!spec) return automation.cron_expression ?? '';
  const day = weekdayName(spec.weekday, locale);
  return t(`calls:briefings.schedule.${spec.cadence}`, { time: spec.time, day });
}

function BriefingRow({ automation }: { automation: Automation }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const pause = usePauseBriefing();
  const run = useRunBriefing();
  const remove = useDeleteBriefing();
  const [confirming, setConfirming] = useState(false);
  const paused = automation.status === 'paused';
  const onError = (error: unknown) => toast({ variant: 'destructive', title: formatApiErrorDetail(error, t) });
  return (
    <li
      className="flex flex-wrap items-center gap-3 rounded-lg border px-4 py-3"
      style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
    >
      <div className="min-w-0 flex-1">
        <div className="truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {automation.name}
        </div>
        <div className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {scheduleText(automation, t, locale)}
          {paused
            ? ` · ${t('calls:briefings.paused')}`
            : automation.next_run_at
              ? ` · ${t('calls:briefings.next', { when: relativeTime(automation.next_run_at, locale, now) })}`
              : ''}
        </div>
      </div>
      <div className="flex items-center gap-1">
        <Button
          variant="ghost"
          size="sm"
          aria-label={t('calls:briefings.runNow')}
          title={t('calls:briefings.runNow')}
          disabled={run.isPending}
          onClick={() => run.mutate(automation.automation_id, { onSuccess: () => toast({ title: t('calls:briefings.started') }), onError })}
        >
          <Zap aria-hidden="true" className="h-4 w-4" />
        </Button>
        <Button
          variant="ghost"
          size="sm"
          aria-label={paused ? t('calls:briefings.resume') : t('calls:briefings.pause')}
          title={paused ? t('calls:briefings.resume') : t('calls:briefings.pause')}
          disabled={pause.isPending}
          onClick={() => pause.mutate({ id: automation.automation_id, paused: !paused }, { onError })}
        >
          {paused ? <Play aria-hidden="true" className="h-4 w-4" /> : <Pause aria-hidden="true" className="h-4 w-4" />}
        </Button>
        {confirming ? (
          <>
            <Button variant="ghost" size="sm" onClick={() => setConfirming(false)}>
              {t('calls:common.cancel')}
            </Button>
            <Button
              variant="destructive"
              size="sm"
              disabled={remove.isPending}
              onClick={() => remove.mutate(automation.automation_id, { onError })}
            >
              {t('calls:briefings.delete')}
            </Button>
          </>
        ) : (
          <Button variant="ghost" size="sm" aria-label={t('calls:briefings.delete')} onClick={() => setConfirming(true)}>
            <Trash2 aria-hidden="true" className="h-4 w-4" />
          </Button>
        )}
      </div>
    </li>
  );
}

/** Briefings & Alerts: scheduled briefings on the user's tickers, run as automations. */
function Briefings() {
  const { t } = useTranslation();
  const base = useId();
  const { data, isLoading, error } = useBriefings();
  const [filter, setFilter] = useState<'all' | 'active' | 'paused'>('all');
  const shown = (data ?? []).filter((a) => filter === 'all' || (filter === 'paused') === (a.status === 'paused'));
  return (
    <>
      <ToolHeader
        title={t('calls:tools.briefings')}
        actions={
          <Link to="/automations" className="text-sm underline-offset-2 hover:underline" style={{ color: 'var(--color-text-secondary)' }}>
            {t('calls:briefings.openAutomations')}
          </Link>
        }
      />
      <div className="min-h-0 flex-1 overflow-y-auto px-[clamp(16px,3vw,32px)] pb-12 pt-8">
        <div className="mx-auto flex max-w-[760px] flex-col gap-8">
          <BriefingForm />
          <section aria-labelledby={`${base}-list`} className="flex flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <h2 id={`${base}-list`} className="title-font text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
                {t('calls:briefings.yours')}
              </h2>
              <SegmentedControl
                size="compact"
                label={t('calls:briefings.filter')}
                value={filter}
                onChange={setFilter}
                options={[
                  { value: 'all', label: t('calls:briefings.all') },
                  { value: 'active', label: t('calls:briefings.active') },
                  { value: 'paused', label: t('calls:briefings.pausedFilter') },
                ]}
              />
            </div>
            {error ? (
              <ErrorText>{formatApiErrorDetail(error, t)}</ErrorText>
            ) : isLoading ? (
              <SkeletonBar className="block h-16 w-full rounded-lg" />
            ) : shown.length === 0 ? (
              <Empty>{t('calls:briefings.empty')}</Empty>
            ) : (
              <ul className="flex flex-col gap-2">
                {shown.map((a) => (
                  <BriefingRow key={a.automation_id} automation={a} />
                ))}
              </ul>
            )}
          </section>
        </div>
      </div>
    </>
  );
}

export default Briefings;
