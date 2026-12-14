import type { ReactNode } from 'react';
import { useIsMobile } from '@/hooks/useIsMobile';
import { cn } from '@/lib/utils';
import './botSurface.css';

/** One run of a bot's words, drawn as a chat bubble. Its Markdown (lists,
 *  tables, code) renders inside unchanged. */
export function BotReplyBubble({ hidden = false, children }: { hidden?: boolean; children: ReactNode }) {
  const isMobile = useIsMobile();
  return (
    <div data-bot-bubble="" hidden={hidden} className={cn('bot-bubble', isMobile ? 'px-3 py-2' : 'px-4 py-2.5')}>
      {children}
    </div>
  );
}
