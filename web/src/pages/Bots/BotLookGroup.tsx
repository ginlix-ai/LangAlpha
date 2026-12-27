/**
 * The settings page's Look group: the studio, which saves the bot's look as
 * it changes. A run of quick picks (a few colours tried in a row) goes out
 * as one save once they stop; the studio shows each pick at once, and the
 * list takes the saved one as the save goes out. A photo upload drops a
 * pick still waiting, so the wait cannot save over the photo; a bot's saves
 * go out in order (`useUpdateBot`), so one already sent lands first.
 */
import { useEffect, useEffectEvent, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { readLook, seededLook, type BotLook, type CharacterLook } from '@/components/botCharacter';
import { BotStudio } from '@/components/botCharacter/BotStudio';
import { apiErrorDetailMessage, apiErrorObject } from '@/api/errors';
import { useUploadBotPhoto } from '@/hooks/useBots';
import type { Bot, BotOptions, BotPatch } from '@/types/bots';
import { SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import { RowError } from './rowParts';

/** How long the studio waits after a pick for another before saving. */
export const LOOK_SAVE_DELAY_MS = 600;

/** Why `file` cannot be the photo here, or null: the server's type and size
 *  limits, checked before the bytes go up. */
function photoRefusal(file: File, options: BotOptions, t: TFunction): string | null {
  if (!options.photo_types.includes(file.type)) return t('bots:settings.photoType');
  if (file.size > options.photo_max_bytes) {
    return t('bots:settings.photoTooLarge', { size: Math.floor(options.photo_max_bytes / (1024 * 1024)) });
  }
  return null;
}

export function LookGroup({ bot, options, save, errorFor, uploadPhoto }: {
  bot: Bot;
  /** The server's options; until they come no photo can be uploaded. */
  options: BotOptions | undefined;
  save: (row: string, patch: BotPatch) => Promise<boolean>;
  errorFor: (row: string) => string | null;
  /** Stores a photo for a bot that is not the person's own (a shared one);
   *  absent, the person's bot's upload. */
  uploadPhoto?: (file: File) => Promise<unknown>;
}) {
  const { t } = useTranslation();
  const ownUpload = useUploadBotPhoto(bot.bot_id);
  const upload = uploadPhoto ?? ownUpload.mutateAsync;
  const [photoError, setPhotoError] = useState<string | null>(null);
  // Which appearance action spoke last, so one error shows at a time, and
  // the count that lets an older photo failure find it was overtaken.
  const [lastAction, setLastAction] = useState<'look' | 'photo'>('look');
  const actions = useRef(0);
  // The pick not yet sent, shown over the saved look until it goes out;
  // the ref is what goes out, read when the wait ends or the page closes.
  const [pending, setPending] = useState<CharacterLook | null>(null);
  const unsent = useRef<CharacterLook | null>(null);
  const stored = readLook(bot.settings.avatar, bot.name) ?? seededLook(bot.name);
  const shown: BotLook = pending ?? stored;

  const send = useEffectEvent(() => {
    const look = unsent.current;
    unsent.current = null;
    if (!look) return;
    actions.current += 1;
    setPhotoError(null);
    setLastAction('look');
    // The list shows it from here (useUpdateBot), and puts the last saved
    // look back if the server refuses it.
    void save('look', { settings: { avatar: look } });
    setPending(null);
  });
  useEffect(() => {
    if (!pending) return;
    const wait = setTimeout(() => send(), LOOK_SAVE_DELAY_MS);
    return () => clearTimeout(wait);
  }, [pending]);
  // A pick still waiting when the page closes is saved then.
  useEffect(() => () => send(), []);

  const change = (look: CharacterLook) => {
    unsent.current = look;
    setPending(look);
  };

  const photoFailed = (run: number) => (err: unknown) => {
    if (run !== actions.current) return;
    setPhotoError((apiErrorObject(err) ? apiErrorDetailMessage(err, t) : null) ?? t('bots:settings.photoFailed'));
  };
  const error = lastAction === 'photo' ? photoError : errorFor('look');
  return (
    <SettingsGroup title={t('bots:settings.look')}>
      <SettingsCardBody className="py-3">
        <BotStudio
          look={shown}
          name={bot.name}
          onChange={change}
          photoUpload={{
            enabled: !!options?.photo_upload,
            types: options?.photo_types,
            // Answers when it lands, so the studio shows it working.
            onUpload: (file: File) => {
              const refused = options ? photoRefusal(file, options, t) : null;
              const run = ++actions.current;
              setLastAction('photo');
              setPhotoError(refused);
              if (refused) return;
              unsent.current = null;
              setPending(null);
              return upload(file).then(() => undefined, photoFailed(run));
            },
          }}
        />
        {error && <RowError message={error} />}
      </SettingsCardBody>
    </SettingsGroup>
  );
}
