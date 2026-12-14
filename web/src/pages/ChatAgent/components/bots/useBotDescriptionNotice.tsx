import { useEffect, useRef } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { toast } from '@/components/ui/use-toast';
import { ToastAction } from '@/components/ui/toast';
import { firstLine, keepsDescription } from '@/lib/bots';
import { queryKeys } from '@/lib/queryKeys';
import { botSettingsPath } from '../../utils/chatRoutes';
import type { BotChat } from './useBotChat';

/** When to read the bot again after a turn ends. The server writes the
 *  description after the turn, in a background model call of its own, so it
 *  can land some seconds later. */
const REREAD_AFTER_MS = [0, 5_000, 15_000, 30_000];

/**
 * The moment a bot that keeps its own description first writes one, said
 * once, quietly, in its chat: a toast naming it, with Review opening its
 * settings. While its description is still empty, each turn's end reads the
 * bot again a few times over the next half minute, since that is when it
 * writes.
 */
export function useBotDescriptionNotice(chat: BotChat | null, running: boolean): void {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const bot = chat?.bot;
  const botId = bot?.bot_id ?? null;
  const waiting = !!bot && keepsDescription(bot) && !bot.description.trim();
  // The bot this view saw with no description yet: only its arrival is news.
  const waitingFor = useRef<string | null>(null);
  const wasRunning = useRef(running);

  useEffect(() => {
    if (waiting && botId) waitingFor.current = botId;
  }, [waiting, botId]);

  useEffect(() => {
    const ended = wasRunning.current && !running;
    wasRunning.current = running;
    if (!ended || !waiting) return;
    const reread = () => void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
    // Cleared once it arrives (no longer waiting) or a new turn starts.
    const timers = REREAD_AFTER_MS.map((ms) => setTimeout(reread, ms));
    return () => timers.forEach(clearTimeout);
  }, [running, waiting, queryClient]);

  useEffect(() => {
    if (!bot || waiting || waitingFor.current !== bot.bot_id) return;
    waitingFor.current = null;
    // Written by the person meanwhile (their own words turn keeping off): not news.
    if (!keepsDescription(bot) || !bot.description.trim()) return;
    const review = t('bots:chat.review');
    toast({
      title: t('bots:chat.wroteDescription', { name: bot.name }),
      description: firstLine(bot.description, 120),
      duration: 10_000,
      action: (
        <ToastAction altText={review} onClick={() => navigate(botSettingsPath(bot.bot_id))}>
          {review}
        </ToastAction>
      ),
    });
  }, [bot, waiting, t, navigate]);
}
