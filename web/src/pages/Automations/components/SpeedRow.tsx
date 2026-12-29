import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useDefaultModel } from '@/hooks/useSlotDefaultModels';
import { useEffectiveTuning } from '@/hooks/useModelProfile';
import { usePreferences } from '@/hooks/usePreferences';
import { useSpeedFacts } from '@/hooks/useSpeedFacts';
import { modelPrefs } from '@/lib/modelPreferences';
import { SPEEDS, SPEED_LABELS } from '@/lib/modelTuning';
import type { Speed } from '@/types/api';
import FormRow from './FormRow';

const FROM_SETTINGS = 'settings';

/** The automation's own speed, and a line saying what the pick means on the
 *  model it runs: its own, else the account's default. */
export default function SpeedRow({ value, onChange, llmModel }: {
  /** Null follows the account's setting for automations. */
  value: Speed | null;
  onChange: (speed: Speed | null) => void;
  llmModel: string | null;
}) {
  const { t } = useTranslation();
  const labelId = useId();
  const defaultModel = useDefaultModel();
  const model = llmModel ?? defaultModel;
  const facts = useSpeedFacts(model);
  const { preferences, isLoaded } = usePreferences();
  const { effective } = useEffectiveTuning(model);
  const setting = modelPrefs(preferences).automation_speed ?? 'standard';

  /** What running at `speed` means there; none for Standard. */
  const meaning = (speed: Speed): string | null => {
    if (speed === 'standard') return null;
    const fact = facts?.[speed];
    const names = { model: facts?.model, speed: t(SPEED_LABELS[speed]) };
    if (fact?.lacks) return t('automation:speedLacks', names);
    if (fact?.offPlan) return t('automation:speedNeedsPlan', names);
    // Settings names Flex's cost; here the line has room for what it means
    // for a run.
    if (speed === 'flex' && !value) return t('automation:speedFlexSlower');
    if (speed === 'flex') return fact?.cost ? t('automation:speedFlexCost', { ...names, cost: fact.cost }) : t('automation:speedFlex');
    return fact?.cost ? t('automation:speedFastCost', { ...names, cost: fact.cost }) : t('automation:speedFast');
  };

  const readout = () => {
    if (value === 'standard') return t('automation:speedAlwaysStandard');
    if (value) return meaning(value);
    // Until the account's setting is read there is none to name.
    if (!isLoaded) return null;
    const speed = setting === 'chat' ? effective.speed : setting;
    const said = t(setting === 'chat' ? 'automation:speedSettingAsChat' : 'automation:speedSetting', { speed: t(SPEED_LABELS[speed]) });
    return [said, meaning(speed)].filter(Boolean).join(' ');
  };

  return (
    <FormRow label={t('automation:speed')} labelId={labelId}>
      <SegmentedControl<Speed | typeof FROM_SETTINGS>
        labelledBy={labelId}
        value={value ?? FROM_SETTINGS}
        onChange={(picked) => onChange(picked === FROM_SETTINGS ? null : picked)}
        options={[
          { value: FROM_SETTINGS, label: t('automation:speedFromSettings') },
          ...SPEEDS.map((speed) => ({ value: speed, label: t(SPEED_LABELS[speed]) })),
        ]}
      />
      <p className="automation-form-readout">{readout()}</p>
    </FormRow>
  );
}
