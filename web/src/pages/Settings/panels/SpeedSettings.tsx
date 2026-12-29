import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { useDefaultModel, useSlotDefaultModels } from '@/hooks/useSlotDefaultModels';
import { useModelProfileWriter } from '@/hooks/useModelProfile';
import { usePreferences } from '@/hooks/usePreferences';
import { useSpeedFacts, type SpeedFacts } from '@/hooks/useSpeedFacts';
import { modelPrefs } from '@/lib/modelPreferences';
import { SPEEDS, SPEED_LABELS, type AccountTuning, type FollowingSpeed } from '@/lib/modelTuning';
import { SegmentedRow, SettingsGroup } from '../components/SettingsLayout';
import { useSettingCopy } from '../components/useSettingCopy';
import { SETTINGS, type SettingEntry } from '../sections';

type SpeedField = 'speed' | 'wakeup_speed' | 'automation_speed' | 'background_speed';

interface SpeedRow {
  field: SpeedField;
  setting: SettingEntry;
  /** The row's name in the card, whose title already says speed. */
  labelKey: string;
  options: readonly FollowingSpeed[];
  /** What the server runs with the key absent. Picking it deletes the key. */
  unset: FollowingSpeed;
}

const ANY: readonly FollowingSpeed[] = ['chat', ...SPEEDS];

const ROWS: readonly SpeedRow[] = [
  { field: 'speed', setting: SETTINGS.chatSpeed, labelKey: 'settings:speed.chat', options: SPEEDS, unset: 'standard' },
  { field: 'wakeup_speed', setting: SETTINGS.wakeupSpeed, labelKey: 'settings:speed.wakeups', options: ANY, unset: 'chat' },
  { field: 'automation_speed', setting: SETTINGS.automationSpeed, labelKey: 'settings:speed.automations', options: ANY, unset: 'standard' },
  { field: 'background_speed', setting: SETTINGS.backgroundSpeed, labelKey: 'settings:speed.background', options: ['flex', 'standard'], unset: 'standard' },
];

/** What Fast and Flex cost on the default model, and which of them it runs at
 *  Standard instead. Says nothing of a cost the catalog does not state. */
function factSentences(t: TFunction, { model, fast, flex }: SpeedFacts): string[] {
  if (fast.lacks && flex.lacks) return [t('settings:speed.lacksBoth', { model })];
  const names = { fast: t(SPEED_LABELS.fast), flex: t(SPEED_LABELS.flex) };
  const both = [{ speed: names.fast, ...fast }, { speed: names.flex, ...flex }];
  const priced = both.filter((s) => s.cost && !s.offPlan);
  const sentences = priced.length === 2
    ? [t('settings:speed.costBoth', { model, fast: fast.cost, flex: flex.cost })]
    : priced.map(({ speed, cost }) => t('settings:speed.costOne', { model, speed, cost }));
  for (const { speed, lacks, offPlan } of both) {
    if (offPlan) sentences.push(t('settings:speed.needsPlan', { model, speed }));
    else if (lacks) sentences.push(t(sentences.length ? 'settings:speed.lacksToo' : 'settings:speed.lacks', { model, speed }));
  }
  return sentences;
}

/** Background work runs a model of its own, so what the group says of the
 *  default model may not hold for it: a line for a Flex it cannot run. */
function backgroundNote(t: TFunction, facts: SpeedFacts | null): string | null {
  if (!facts || !(facts.flex.lacks || facts.flex.offPlan)) return null;
  return t(facts.flex.offPlan ? 'settings:speed.needsPlan' : 'settings:speed.lacks', {
    model: facts.model, speed: t(SPEED_LABELS.flex),
  });
}

/** The speed each kind of run takes unless something nearer it says: a chat
 *  and an automation can each hold their own. */
export function SpeedSettings() {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const { preferences } = usePreferences();
  const { writeAccountDefault } = useModelProfileWriter();
  const defaultModel = useDefaultModel();
  const facts = useSpeedFacts(defaultModel);
  const { background } = useSlotDefaultModels();
  const backgroundFacts = useSpeedFacts(background === defaultModel ? null : background);
  const account = modelPrefs(preferences);
  const label = (speed: FollowingSpeed) => t(speed === 'chat' ? 'settings:speed.sameAsChat' : SPEED_LABELS[speed]);

  return (
    <SettingsGroup
      title={t('settings:speed.title')}
      description={(
        <>
          {t('settings:speed.desc')}
          {facts && <span className="block">{factSentences(t, facts).join(' ')}</span>}
        </>
      )}
    >
      {ROWS.map(({ field, setting, labelKey, options, unset }) => {
        const { description, ...row } = copy(setting);
        const note = field === 'background_speed' && account[field] === 'flex' ? backgroundNote(t, backgroundFacts) : null;
        return (
          <SegmentedRow
            key={field}
            {...row}
            description={note ? <>{description} {note}</> : description}
            label={t(labelKey)}
            value={account[field] ?? unset}
            onChange={(speed) => writeAccountDefault({ [field]: speed === unset ? null : speed } satisfies AccountTuning)}
            options={options.map((value) => ({ value, label: label(value) }))}
          />
        );
      })}
    </SettingsGroup>
  );
}
