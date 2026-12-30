import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { usePreferences } from '@/hooks/usePreferences';
import { READINESS, readinessPatch, readReadiness } from '@/lib/computerReadiness';
import { createFormatter } from '@/lib/format';
import type { IdleStayMinutes, IdleStopProfiles } from '@/types/computers';
import { SettingsCardBody, SettingsGroup } from '../components/SettingsLayout';
import { useSettingCopy } from '../components/useSettingCopy';
import { SETTINGS } from '../sections';
import { ModeCard } from './modelAccess/ModeCard';
import { usePreferenceWrite } from './usePreferenceWrite';

/** The likeliest return first. */
const STAYS: readonly (keyof IdleStayMinutes)[] = ['inactive', 'warm', 'unattended'];

const inHours = createFormatter({ style: 'unit', unit: 'hour', unitDisplay: 'short' });
const inMinutes = createFormatter({ style: 'unit', unit: 'minute', unitDisplay: 'short' });
const stay = (minutes: number, locale: string) =>
  minutes % 60 === 0 ? inHours(minutes / 60, locale) : inMinutes(minutes, locale);

/**
 * The profile for how long the user's hosted computers stay up unused. The
 * minutes are the server's own, since a deployment sets them and its provider
 * may cap them.
 */
export function ReadinessSetting({ profiles }: { profiles: IdleStopProfiles }) {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const locale = useLocale();
  const groupName = useId();
  const { preferences, isLoaded } = usePreferences();
  const write = usePreferenceWrite();
  const picked = readReadiness(preferences);
  const setting = copy(SETTINGS.computerReadiness);

  return (
    <SettingsGroup
      id={setting.id}
      title={setting.label}
      description={setting.description}
    >
      <SettingsCardBody>
        <div role="radiogroup" aria-label={setting.label} className="grid grid-cols-1 gap-2 sm:grid-cols-3">
          {READINESS.map((level) => (
            <ModeCard
              key={level}
              name={groupName}
              mode={level}
              checked={isLoaded && picked === level}
              label={t(`settings:computers.readiness.${level}`)}
              detail={(
                <>
                  {t(`settings:computers.readiness.${level}Detail`)}
                  {STAYS.map((use) => (
                    <span key={use} className="mt-1.5 flex justify-between gap-2">
                      <span>{t(`settings:computers.readiness.${use}`)}</span>{' '}
                      <span className="shrink-0 tabular-nums" style={{ color: 'var(--color-text-secondary)' }}>
                        {stay(profiles[level][use], locale)}
                      </span>
                    </span>
                  ))}
                </>
              )}
              onSelect={(next) => void write(readinessPatch(next))}
            />
          ))}
        </div>
      </SettingsCardBody>
    </SettingsGroup>
  );
}
