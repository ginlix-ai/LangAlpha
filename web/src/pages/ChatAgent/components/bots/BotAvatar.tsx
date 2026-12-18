import type { CSSProperties } from 'react';
import { botInitial } from '@/lib/bots';

const FILLED: CSSProperties = {
  backgroundColor: 'var(--color-btn-primary-bg)',
  color: 'var(--color-btn-primary-text)',
};
const QUIET: CSSProperties = {
  backgroundColor: 'var(--color-bg-elevated)',
  color: 'var(--color-text-primary)',
  border: '1px solid var(--color-border-default)',
};

/**
 * A bot's round avatar: the first letter of its name. Filled where the bot is
 * the subject (its chat, its settings, the one open in the sidebar) and where
 * the viewer's own sits among other people's (`OwnedBotAvatar`), quiet beside
 * other rows. Decorative: the name always sits beside it.
 */
export function BotAvatar({ name, size = 22, filled = true }: { name: string; size?: number; filled?: boolean }) {
  return (
    <span
      aria-hidden="true"
      data-testid="bot-avatar"
      className="inline-grid shrink-0 place-items-center rounded-full font-semibold leading-none select-none"
      style={{ width: size, height: size, fontSize: Math.round(size * 0.48), ...(filled ? FILLED : QUIET) }}
    >
      {botInitial(name)}
    </span>
  );
}
