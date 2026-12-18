/**
 * One layout for another sender's message in a shared chat, a person's or a
 * bot's: their picture and name on one line over the bubble, all three
 * starting at the column's edge, the composer's, so the picture takes no
 * width from the messages. Comments are listed flat, with the picture in a
 * column of its own (`useSenderPicturePx`).
 */
import { useIsMobile } from '@/hooks/useIsMobile';

/** The picture on the name's line, over a bubble. */
export const SENDER_PICTURE_PX = 28;
/** The line over a bubble: the picture, then the name. */
export const SENDER_LINE = 'flex min-w-0 max-w-full items-center gap-2';
/** The picture beside a comment. */
export function useSenderPicturePx(): number {
  return useIsMobile() ? 32 : 36;
}
/** Between a comment's picture and its words. */
export const SENDER_GAP = 'gap-2.5';
/** The sender's name, a person's or a bot's. */
export const SENDER_NAME = 'min-w-0 truncate text-sm leading-5 font-medium text-(--color-text-primary)';
