import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { isSameDay, type CalendarDate } from '@internationalized/date';
import { CalendarDays } from 'lucide-react';
import { Button as AriaButton } from 'react-aria-components';
import {
  Calendar,
  CalendarCell,
  CalendarGrid,
  CalendarGridBody,
  CalendarGridHeader,
  CalendarHeaderCell,
  CalendarHeading,
} from '@/components/ui/aria-calendar';
import { Popover, PopoverDialog, PopoverTrigger } from '@/components/ui/aria-popover';
import { useLocale } from '@/hooks/useLocale';
import { formatTimezoneName } from '@/lib/format';
import { dayIn, instantAt, nextOnDay, nextSlot, timeIn } from '../utils/moments';
import { useServerPacks } from '@/hooks/useServerPacks';
import { quickPicks } from '../utils/quickPicks';
import { MORNING, type TimeOfDay } from '../utils/timeOfDay';
import { formatMoment, formatUpcoming, toDate } from '../utils/time';
import { TimeInput, TimeSlotList } from './TimeField';
import './DateTimePicker.css';

interface DateTimePickerProps {
  /** An ISO instant, or '' while nothing is chosen. */
  value: string;
  onChange: (iso: string) => void;
  /** The IANA zone whose clock the days and times are read on. */
  timeZone: string;
  /** The moment set has gone, so the panel asks for a later one. */
  passed?: boolean;
  labelledBy?: string;
}

/**
 * One moment in the future, on the clock of the zone the automation is set
 * in: a few common moments to take in one click, a month to pick the day
 * from, and the quarter hours (or any typed time) for the time. It holds an
 * instant rather than a wall-clock string, so what is shown is what gets
 * saved.
 *
 * Choosing never closes the panel; Done, Enter in the time field, Escape or
 * a click outside do. It stays to show what the choice set, in the typed
 * field above the list most of all: closing on a quarter hour would hide
 * that any time can be typed there.
 */
export default function DateTimePicker({ value, onChange, timeZone, passed, labelledBy }: DateTimePickerProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const valueId = useId();
  const at = toDate(value);
  const [open, setOpen] = useState(false);
  const [now, setNow] = useState(() => new Date());
  const offered = useServerPacks();
  // Days and times as the zone's clock reads them; instants only at the edges.
  const today = dayIn(now, timeZone);
  const atDay = at ? dayIn(at, timeZone) : null;
  const atTime = at ? timeIn(at, timeZone) : null;
  // The day the calendar's cursor is on; the page shown is its month.
  const [focused, setFocused] = useState(atDay ?? today);

  const onOpenChange = (next: boolean) => {
    if (next) {
      const fresh = new Date();
      setNow(fresh);
      setFocused(atDay ?? dayIn(fresh, timeZone));
    }
    setOpen(next);
  };

  const commit = (d: Date) => {
    setFocused(dayIn(d, timeZone));
    onChange(d.toISOString());
  };

  // Both read the clock as they are clicked: the panel may have been open a while.
  // A day keeps the time already set (nine in the morning before there is
  // one); today with that hour gone takes the next quarter hour instead.
  const pickDay = (day: CalendarDate) => {
    const clicked = new Date();
    commit(nextOnDay(day, atTime ?? MORNING, timeZone, clicked) ?? nextSlot(clicked));
  };

  // A time keeps the day already set, even one it has passed on: the reader
  // chose that day, so `passed` says so rather than the day moving. Before a
  // day is set it is the next time the clock reads it, today or tomorrow.
  const pickTime = (time: TimeOfDay) => {
    const clicked = new Date();
    const clickedDay = dayIn(clicked, timeZone);
    commit(
      nextOnDay(atDay ?? clickedDay, time, timeZone, clicked) ??
        instantAt(atDay ?? clickedDay.add({ days: 1 }), time, timeZone),
    );
  };

  const firstOpen = nextSlot(now, 1);
  const slotFloor: TimeOfDay | null =
    atDay && isSameDay(atDay, today)
      ? isSameDay(dayIn(firstOpen, timeZone), today) ? timeIn(firstOpen, timeZone) : { hour: 24, minute: 0 }
      : null;

  return (
    <PopoverTrigger isOpen={open} onOpenChange={onOpenChange}>
      <AriaButton
        className="automation-moment-field flex h-9 w-full max-w-64 items-center gap-2 rounded-md border px-3 text-sm"
        data-empty={at ? undefined : ''}
        aria-labelledby={labelledBy ? `${labelledBy} ${valueId}` : undefined}
      >
        <CalendarDays aria-hidden="true" />
        <span id={valueId}>{at ? formatMoment(at, locale, timeZone) : t('automation:pickMoment')}</span>
      </AriaButton>
      <Popover placement="bottom start" offset={6} containerPadding={16} className="automation-moment-popover">
        <PopoverDialog aria-label={t('automation:pickMoment')} className="p-0">
          <div className="automation-moment-picks">
            {quickPicks(now, timeZone, offered).map((p) => (
              <button
                key={p.id}
                type="button"
                className="automation-moment-pick"
                aria-pressed={at?.getTime() === p.at.getTime()}
                onClick={() => commit(p.at)}
              >
                <span className="automation-moment-pick-name">{t(p.labelKey)}</span>
                <span className="automation-mono automation-moment-pick-when">{formatUpcoming(p.at, locale, now.getTime(), timeZone)}</span>
              </button>
            ))}
          </div>
          <div className="automation-moment-body">
            {/* Monday first, like the schedule's weekday strip. Days before
                today stay in place but cannot be chosen. */}
            <Calendar
              value={atDay}
              onChange={pickDay}
              minValue={today}
              today={today}
              focusedValue={focused}
              onFocusChange={setFocused}
              firstDayOfWeek="mon"
              autoFocus
              className="automation-calendar"
            >
              <CalendarHeading previousLabel={t('automation:prevMonth')} nextLabel={t('automation:nextMonth')} />
              <CalendarGrid>
                <CalendarGridHeader>{(day) => <CalendarHeaderCell>{day}</CalendarHeaderCell>}</CalendarGridHeader>
                <CalendarGridBody>{(date) => <CalendarCell date={date} />}</CalendarGridBody>
              </CalendarGrid>
            </Calendar>
            <div className="automation-moment-times">
              <TimeInput
                value={atTime}
                onCommit={pickTime}
                onEnter={() => setOpen(false)}
                placeholder={t('automation:time')}
                aria-label={t('automation:time')}
              />
              <TimeSlotList value={atTime} min={slotFloor} onPick={pickTime} />
            </div>
          </div>
          <div className="automation-moment-foot">
            {/* The panel covers the form's own line, so it says it here too. */}
            {passed ? (
              <span role="alert" className="automation-moment-passed">{t('automation:oncePassed')}</span>
            ) : (
              <span className="automation-mono automation-moment-zone">{formatTimezoneName(timeZone, locale)}</span>
            )}
            <button type="button" className="automation-moment-done" onClick={() => setOpen(false)}>
              {t('common.done')}
            </button>
          </div>
        </PopoverDialog>
      </Popover>
    </PopoverTrigger>
  );
}
