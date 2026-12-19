/** The settings page's shared row pieces: a refused save's line, and a
 *  row of radio choices. */
import { useId, type ReactNode } from 'react';
import type { TFunction } from 'i18next';
import { RadioChoice } from '@/components/ui/choice';
import { botRefusal } from '@/api/botRefusal';
import { apiErrorDetailMessage, apiErrorObject } from '@/api/errors';
import { SettingRow, SettingsCardBody } from '@/pages/Settings/components/SettingsLayout';

/** What a row says when its save is refused: the server's reason when it
 *  gave one meant for the person (a workspace it cannot take, a model it
 *  cannot run, a description it needs), else the plain line. */
export function refusalLine(err: unknown, t: TFunction): string {
  const refusal = botRefusal(err);
  const reason = (refusal && 'message' in refusal ? refusal.message : null)
    ?? (apiErrorObject(err) ? apiErrorDetailMessage(err, t) : null);
  return reason ? `${reason} ${t('bots:settings.valueBack')}` : t('bots:settings.saveFailed');
}

export function RowError({ message }: { message: string }) {
  return <p role="alert" className="mt-1 text-xs" style={{ color: 'var(--color-loss)' }}>{message}</p>;
}

export interface Choice<T extends string> {
  value: T;
  label: string;
  desc?: string;
}

/** A row whose choices are listed under it, one picked; picking another
 *  saves it. */
export function ChoiceRow<T extends string>({ label, description, choices, value, error, note, onSave }: {
  label: string;
  description: string;
  choices: readonly Choice<T>[];
  value: T;
  error: string | null;
  /** A line under the choices. */
  note?: ReactNode;
  onSave: (value: T) => void;
}) {
  const labelId = useId();
  const name = useId();
  return (
    <>
      <SettingRow label={label} description={description} labelId={labelId} />
      <SettingsCardBody className="pb-3">
        <div role="radiogroup" aria-labelledby={labelId} className="flex flex-col gap-1">
          {choices.map((choice) => (
            <RadioChoice
              key={choice.value}
              name={name}
              value={choice.value}
              checked={value === choice.value}
              onSelect={(next) => { if (next !== value) onSave(next as T); }}
              className="items-start gap-2.5 rounded-md px-2 py-1.5 hover:bg-(--color-bg-hover)"
              markClassName="mt-0.5"
            >
              <span className="flex flex-col">
                <span className="text-[0.8125rem] font-medium" style={{ color: 'var(--color-text-primary)' }}>{choice.label}</span>
                {choice.desc && <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{choice.desc}</span>}
              </span>
            </RadioChoice>
          ))}
        </div>
        {note && <p className="mt-2 px-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{note}</p>}
        {error && <RowError message={error} />}
      </SettingsCardBody>
    </>
  );
}
