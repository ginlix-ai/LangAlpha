import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import TimezonePicker from '@/components/TimezonePicker';
import { useHomeTimezone } from '@/hooks/useHomeTimezone';
import { useLocale } from '@/hooks/useLocale';
import { formatTimezoneName } from '@/lib/format';
import type { TriggerType } from '@/types/automation';
import { triggerView } from '../triggerViews';
import { cronToHuman, DEFAULT_CRON, parseSchedule, scheduleDays } from '../utils/cron';
import type { FormPatch, FormState } from '../utils/form';
import { formatDateTimeShort } from '../utils/time';
import { useServerPacks } from '@/hooks/useServerPacks';
import { TRIGGER_CHOICES, isBaseTriggerType, triggerChoicesFor, type TriggerChoice } from '../utils/triggerKinds';
import { OnceMark, UnsetMark, WeekStrip } from './CadenceMarks';
import CronScheduleBuilder from './CronScheduleBuilder';
import DateTimePicker from './DateTimePicker';
import FormRow from './FormRow';

function ChoiceMark({ id, cron }: { id: string; cron: string }) {
  if (id === 'cron') return <WeekStrip days={scheduleDays(parseSchedule(cron || DEFAULT_CRON))} />;
  if (id === 'once') return <OnceMark />;
  const Mark = triggerView(id)?.Mark ?? UnsetMark;
  return <Mark />;
}

/** The ways an automation can start, each drawn with the mark the rest of
 *  the page uses for it. The schedule's week follows the schedule being
 *  built below it.
 *
 *  An edit shows only the kind it has, fixed: the server keeps an
 *  automation's kind for its life, so the others are not choices. A kind
 *  nothing in this build claims shows as its name. */
function TriggerChoice({
  value,
  cron,
  labelledBy,
  locked,
  onChange,
}: {
  value: TriggerType;
  cron: string;
  labelledBy: string;
  locked: boolean;
  onChange: (value: TriggerType) => void;
}) {
  const { t } = useTranslation();
  const offered = useServerPacks();
  const own = TRIGGER_CHOICES.filter((tr) => tr.id === value);
  const shown: readonly TriggerChoice[] = locked ? (own.length ? own : [{ id: value, labelKey: '' }]) : triggerChoicesFor(offered);
  return (
    <div className="automation-trigger-choice" role="group" aria-labelledby={labelledBy}>
      {shown.map((tr) => (
        <button
          key={tr.id}
          type="button"
          aria-pressed={value === tr.id}
          disabled={locked}
          data-locked={locked || undefined}
          className="automation-trigger-option"
          onClick={() => onChange(tr.id)}
        >
          <ChoiceMark id={tr.id} cron={cron} />
          <span className="automation-trigger-label">{tr.labelKey ? t(tr.labelKey) : tr.id}</span>
        </button>
      ))}
    </div>
  );
}

/** What the trigger as set would do, in words: the schedule and its time
 *  zone, the moment of a one-time run, or what a pack's trigger is set to. */
function TriggerReadout({ form, passed }: { form: FormState; passed: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const Readout = triggerView(form.trigger_type)?.Readout;
  if (Readout) return <Readout form={form} />;
  if (!isBaseTriggerType(form.trigger_type)) return null;
  if (form.trigger_type === 'once') {
    if (passed) return <p className="automation-form-readout automation-form-problem">{t('automation:oncePassed')}</p>;
    // Until a moment is picked the field's own placeholder asks for one.
    const when = formatDateTimeShort(form.next_run_at, locale, form.timezone);
    if (!when) return null;
    return <p className="automation-form-readout">{[when, formatTimezoneName(form.timezone, locale)].join(' · ')}</p>;
  }
  if (!form.cron_expression) return null;
  return (
    <p className="automation-form-readout">
      {[cronToHuman(form.cron_expression, t, locale), formatTimezoneName(form.timezone, locale)].filter(Boolean).join(' · ')}
    </p>
  );
}

interface TriggerSectionProps {
  form: FormState;
  patch: FormPatch;
  /** Editing an automation, whose kind of trigger cannot change. */
  isEdit: boolean;
  /** The one-time moment the form set has gone. */
  passed: boolean;
  /** A zone change moves more than the zone (see `withZone`), so it is the
   *  form's to apply. */
  onZone: (timezone: string) => void;
}

/** The "When" row: which kind of trigger, its settings, and a line saying
 *  what they add up to. */
export default function TriggerSection({ form, patch, isEdit, passed, onZone }: TriggerSectionProps) {
  const { t } = useTranslation();
  const labelId = useId();
  const homeZone = useHomeTimezone();
  const Fields = triggerView(form.trigger_type)?.Fields;
  const zoneSelect = (
    <TimezonePicker
      value={form.timezone}
      onChange={onZone}
      home={{ zone: homeZone, label: t('timezone.yours') }}
      className="min-w-40 max-w-64"
    />
  );

  return (
    <FormRow label={t('automation:fieldWhen')} labelId={labelId}>
      <TriggerChoice
        value={form.trigger_type}
        cron={form.cron_expression}
        labelledBy={labelId}
        locked={isEdit}
        onChange={(type) => patch('trigger_type', type)}
      />

      <div className="automation-form-trigger">
        {form.trigger_type === 'cron' && (
          <CronScheduleBuilder
            value={form.cron_expression}
            onChange={(cron) => patch('cron_expression', cron)}
            zone={zoneSelect}
            labelledBy={labelId}
          />
        )}

        {form.trigger_type === 'once' && (
          <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
            <DateTimePicker
              value={form.next_run_at}
              onChange={(iso) => patch('next_run_at', iso)}
              timeZone={form.timezone}
              passed={passed}
              labelledBy={labelId}
            />
            <div className="flex items-center gap-2">
              <span className="automation-form-joiner">{t('automation:inZone')}</span>
              {zoneSelect}
            </div>
          </div>
        )}

        {Fields && <Fields form={form} patch={patch} />}

        <TriggerReadout form={form} passed={passed} />
      </div>
    </FormRow>
  );
}
