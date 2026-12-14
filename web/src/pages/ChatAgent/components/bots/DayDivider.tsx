import React from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { localDayStart, mediumDate, weekdayMonthDay } from '@/lib/format';
import './botSurface.css';
import './BotTurn.css';

/**
 * The day the messages under it were sent, between two days of a bot's
 * conversation, which runs for weeks: "Today", "Yesterday", then the date,
 * with the year only when it is not this one. The clock ticks on quarter
 * hours, so "Today" turns into "Yesterday" at local midnight (MessageTime).
 */
export function DayDivider({ day }: { day: number }): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow(15 * 60_000);
  // Rounded: a day across a DST change is 23 or 25 hours.
  const daysAgo = Math.round((localDayStart(now) - day) / 86_400_000);
  const label = daysAgo === 0 ? t('bots:turn.today')
    : daysAgo === 1 ? t('bots:turn.yesterday')
      : new Date(day).getFullYear() === new Date(now).getFullYear() ? weekdayMonthDay(day, locale) : mediumDate(day, locale);
  const d = new Date(day);
  const iso = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
  return (
    <div className="bot-day" role="separator" aria-label={label}>
      <time dateTime={iso}>{label}</time>
    </div>
  );
}
