import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { createFormatter, formatCalendarMonthDay, formatSpendUsd } from '@/lib/format';
import { SettingRow, SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import type { Usage, UsageRange } from './api';
import { fillDays, rangeStart, todayIn } from './days';
import { useUsage } from './hooks';

const RANGES: readonly UsageRange[] = [7, 30, 90, 0];
const formatCount = createFormatter({ maximumFractionDigits: 0 });
const formatTokens = createFormatter({ notation: 'compact', maximumFractionDigits: 1 });
const formatShare = createFormatter({ style: 'percent', maximumFractionDigits: 0 });

/** A service id as recorded (`tavily_search`), read as words. */
function serviceName(id: string): string {
  const words = id.replace(/[_-]+/g, ' ').trim();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

function Figure({ label, value, note }: { label: string; value: string; note?: string }) {
  return (
    <div className="min-w-0">
      <div className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{label}</div>
      <div className="font-mono tabular-nums text-xl leading-tight" style={{ color: 'var(--color-text-primary)' }}>{value}</div>
      {note && <div className="text-xs tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>{note}</div>}
    </div>
  );
}

function DailyBars({ usage, now }: { usage: Usage; now: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const today = todayIn(usage.timezone, now);
  const first = usage.days
    ? rangeStart(today, usage.days)
    : (usage.daily[0]?.day ?? today);
  const days = fillDays(usage.daily, first, today);
  const peak = Math.max(...days.map((d) => d.cost_usd), 0);
  if (!days.length) return null;
  return (
    <SettingsCardBody>
      <div
        role="img"
        aria-label={t('settings:usagePage.dailyLabel')}
        className="flex items-end gap-px h-28"
      >
        {days.map((d) => {
          const share = peak > 0 ? d.cost_usd / peak : 0;
          return (
            <div
              key={d.day}
              className="flex-1 min-w-0 h-full flex items-end"
              title={`${formatCalendarMonthDay(d.day, locale)} · ${formatSpendUsd(d.cost_usd, locale)} · ${t('settings:usagePage.turnCount', { count: d.turns })}`}
            >
              <div
                className="w-full rounded-t-sm"
                style={{
                  height: d.turns ? `${Math.max(share * 100, 3)}%` : '1px',
                  background: d.turns ? 'var(--color-text-secondary)' : 'var(--color-border-muted)',
                  opacity: d.turns ? 0.85 : 1,
                }}
              />
            </div>
          );
        })}
      </div>
      <div className="mt-1.5 flex justify-between text-xs tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>
        <span>{formatCalendarMonthDay(days[0].day, locale)}</span>
        <span>{t('settings:usagePage.peak', { value: formatSpendUsd(peak, locale) })}</span>
        <span>{formatCalendarMonthDay(days[days.length - 1].day, locale)}</span>
      </div>
    </SettingsCardBody>
  );
}

/** Usage: what the person's own turns cost, by day, model, workspace and service. */
export function UsagePanel() {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const [range, setRange] = useState<UsageRange>(30);
  const { data: usage, isPending, isError } = useUsage(range);

  const picker = (
    <SegmentedControl
      size="compact"
      label={t('settings:usagePage.range')}
      value={String(range)}
      onChange={(v) => setRange(Number(v) as UsageRange)}
      options={RANGES.map((value) => ({
        value: String(value),
        label: value ? t('settings:usagePage.lastDays', { count: value }) : t('settings:usagePage.allTime'),
      }))}
    />
  );

  if (isError) {
    return (
      <SettingsGroup action={picker}>
        <SettingRow label={t('settings:usagePage.failed')} />
      </SettingsGroup>
    );
  }
  if (isPending || !usage) {
    return (
      <SettingsGroup action={picker}>
        <SettingRow label={t('settings:usagePage.loading')} />
      </SettingsGroup>
    );
  }

  const { totals } = usage;
  const ownShare = totals.cost_usd > 0 ? totals.own_key_cost_usd / totals.cost_usd : null;

  return (
    <>
      <SettingsGroup
        title={t('settings:usagePage.spend')}
        description={t('settings:usagePage.estimate')}
        action={picker}
      >
        {totals.turns === 0 ? (
          <SettingRow label={t('settings:usagePage.empty')} />
        ) : (
          <>
            <SettingsCardBody>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
                <Figure
                  label={t('settings:usagePage.cost')}
                  value={formatSpendUsd(totals.cost_usd, locale)}
                  note={ownShare === null ? undefined : t('settings:usagePage.ownKeys', { share: formatShare(ownShare, locale) })}
                />
                <Figure label={t('settings:usagePage.turns')} value={formatCount(totals.turns, locale)} />
                <Figure
                  label={t('settings:usagePage.input')}
                  value={formatTokens(totals.input_tokens, locale)}
                  note={totals.input_tokens > 0
                    ? t('settings:usagePage.cached', { share: formatShare(totals.cached_tokens / totals.input_tokens, locale) })
                    : undefined}
                />
                <Figure label={t('settings:usagePage.output')} value={formatTokens(totals.output_tokens, locale)} />
              </div>
            </SettingsCardBody>
            <DailyBars usage={usage} now={now} />
          </>
        )}
      </SettingsGroup>

      {usage.models.length > 0 && (
        <SettingsGroup title={t('settings:usagePage.byModel')}>
          {usage.models.map((m) => (
            <SettingRow
              key={m.model}
              label={<span className="font-mono">{m.model}</span>}
              description={t('settings:usagePage.modelLine', {
                calls: formatCount(m.calls, locale),
                input: formatTokens(m.input_tokens, locale),
                output: formatTokens(m.output_tokens, locale),
              })}
            >
              <span className="font-mono tabular-nums text-sm">{formatSpendUsd(m.cost_usd, locale)}</span>
            </SettingRow>
          ))}
        </SettingsGroup>
      )}

      {usage.workspaces.length > 0 && (
        <SettingsGroup title={t('settings:usagePage.byWorkspace')}>
          {usage.workspaces.map((w) => (
            <SettingRow
              key={w.workspace_id ?? 'none'}
              label={w.name ?? t('settings:usagePage.unnamed')}
              description={[
                t('settings:usagePage.turnCount', { count: w.turns }),
                w.deleted ? t('settings:usagePage.deleted') : null,
              ].filter(Boolean).join(' · ')}
            >
              <span className="font-mono tabular-nums text-sm">{formatSpendUsd(w.cost_usd, locale)}</span>
            </SettingRow>
          ))}
        </SettingsGroup>
      )}

      {usage.services.length > 0 && (
        <SettingsGroup title={t('settings:usagePage.byService')}>
          {usage.services.map((s) => (
            <SettingRow key={s.service} label={serviceName(s.service)}>
              <span className="font-mono tabular-nums text-sm">
                {t('settings:usagePage.callCount', { count: s.count, value: formatCount(s.count, locale) })}
              </span>
            </SettingRow>
          ))}
        </SettingsGroup>
      )}
    </>
  );
}
