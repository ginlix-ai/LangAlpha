import { useTranslation } from 'react-i18next';
import { firstLine } from '@/lib/bots';
import type { StoredBotLook } from '@/types/bots';
import { BotAvatar } from './BotAvatar';

/**
 * A bot's conversation before anything is said in it: who it is and what it
 * is for, in the place an empty chat's prompt to type sits (the transcript's
 * middle). A bot with no description yet works one out as the person talks,
 * so it asks them to just start. With no name yet (its record still on its
 * way) it holds the place blank rather than show the ordinary prompt and then
 * swap.
 */
export function BotChatEmpty({ name, description, look }: {
  name: string;
  /** Undefined while the bot's record is on its way. */
  description: string | undefined;
  /** `bot.settings.avatar`; absent draws the look seeded from the name. */
  look?: StoredBotLook;
}) {
  const { t } = useTranslation();
  if (!name) return <div data-testid="bot-chat-empty" />;
  const what = firstLine(description ?? '');
  const learns = description !== undefined && !what;
  return (
    <div data-testid="bot-chat-empty" className="flex flex-col items-center gap-3 px-6 text-center">
      <BotAvatar name={name} size={64} look={look} motion="live" />
      <div className="flex flex-col items-center gap-1">
        <h2 className="title-font text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>{name}</h2>
        {what && (
          <p className="max-w-md text-sm leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>{what}</p>
        )}
      </div>
      {learns ? (
        <p className="max-w-sm text-sm leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>
          {t('bots:chat.emptyLearns', { name })}
        </p>
      ) : (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('bots:chat.emptyHint', { name })}
        </p>
      )}
    </div>
  );
}
