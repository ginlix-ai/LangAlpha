/**
 * The settings page's Brief and Tools groups: the profile a bot is built
 * from and its tone, and a switch for each tool its profile offers. What
 * can be picked is the server's (`useBotOptions`); a server with one
 * profile shows no Profile row, and none shows until the options are read.
 */
import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { ToggleSwitch } from '@/components/ui/switch';
import type { Bot, BotOptions, BotPatch, BotTone, BotTools } from '@/types/bots';
import { SettingRow, SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import {
  BOT_TONES, botTone, effectiveProfile, nextTools, profileDesc, profileLabel, profileValue,
  toolSwitchDesc, toolSwitchLabel, toolSwitches, toolWordDesc, toolWordLabel, type ToolChange,
} from './botBrief';
import { ChoiceRow, RowError, type Choice } from './rowParts';

type Save = (row: string, patch: BotPatch) => Promise<boolean>;

const NO_TONE = 'default';
type ToneChoice = BotTone | typeof NO_TONE;

function toneChoices(t: TFunction): Choice<ToneChoice>[] {
  const tones: ToneChoice[] = [NO_TONE, ...BOT_TONES];
  return tones.map((tone) => ({
    value: tone,
    label: t(`bots:settings.tone.${tone}`),
    desc: t(`bots:settings.tone.${tone}Desc`),
  }));
}

export function BriefGroup({ bot, options, save, errorFor }: {
  bot: Bot;
  options: BotOptions | undefined;
  save: Save;
  errorFor: (row: string) => string | null;
}) {
  const { t } = useTranslation();
  const current = effectiveProfile(options, bot.settings.profile);
  const choices = (options?.profiles ?? []).map((p) => ({
    value: p.name,
    label: profileLabel(p.name, t),
    desc: profileDesc(p.name, t) || undefined,
  }));
  return (
    <SettingsGroup title={t('bots:settings.brief')} description={t('bots:settings.briefDesc')}>
      {current && choices.length > 1 && (
        <ChoiceRow
          label={t('bots:settings.profile.label')}
          description={t('bots:settings.profile.desc')}
          choices={choices}
          value={current.name}
          error={errorFor('profile')}
          note={t('bots:settings.profile.rebuildNote')}
          // What is off stays as it is: a name the new profile lacks does
          // nothing there, and holds again if the bot comes back.
          onSave={(name) => void save('profile', { settings: { profile: profileValue(options, name) } })}
        />
      )}
      <ChoiceRow
        label={t('bots:settings.tone.label')}
        description={t('bots:settings.tone.desc')}
        choices={toneChoices(t)}
        value={botTone(bot.settings) ?? NO_TONE}
        error={errorFor('tone')}
        onSave={(tone) => void save('tone', { settings: { tone: tone === NO_TONE ? null : tone } })}
      />
    </SettingsGroup>
  );
}

export function ToolsGroup({ bot, options, save, errorFor }: {
  bot: Bot;
  options: BotOptions | undefined;
  save: Save;
  errorFor: (row: string) => string | null;
}) {
  const { t } = useTranslation();
  // What the switches were last set to, until the save of it lands: a
  // change builds on the one before it, never on a value a save still on
  // its way has not reached the list with yet.
  const [intended, setIntended] = useState<{ tools: BotTools | null } | null>(null);
  const profile = effectiveProfile(options, bot.settings.profile);
  if (!profile) return null;
  const latest = intended ? intended.tools : bot.settings.tools;
  const now = toolSwitches(profile, latest);
  const change = (c: ToolChange) => {
    const tools = nextTools(latest, c);
    const mark = { tools };
    setIntended(mark);
    void save('tools', { settings: { tools } }).then((saved) => {
      // A refused save puts back what the server holds: follow it again.
      setIntended((cur) => (cur === mark || !saved ? null : cur));
    });
  };
  const error = errorFor('tools');
  return (
    <SettingsGroup title={t('bots:settings.tools')} description={t('bots:settings.toolsDesc')}>
      {now.words.map(({ word, on }) => (
        <ToolRow
          key={word}
          label={toolWordLabel(word, t)}
          desc={toolWordDesc(word, t)}
          on={on}
          onChange={() => change({ word, on: !on })}
        />
      ))}
      {now.switches.map(({ name, on }) => (
        <ToolRow
          key={name}
          label={toolSwitchLabel(name, t)}
          desc={toolSwitchDesc(name, t)}
          on={on}
          onChange={() => change({ switch: name, on: !on })}
        />
      ))}
      {error && <SettingsCardBody><RowError message={error} /></SettingsCardBody>}
    </SettingsGroup>
  );
}

function ToolRow({ label, desc, on, onChange }: { label: string; desc: string; on: boolean; onChange: () => void }) {
  const id = useId();
  return (
    <SettingRow label={label} description={desc || undefined} htmlFor={id} inline>
      <ToggleSwitch id={id} checked={on} onChange={onChange} />
    </SettingRow>
  );
}
