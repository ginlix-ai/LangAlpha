import { createContext } from 'react';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';

/**
 * Where a post's file chip opens the file. A group chat opens it in a tab of
 * its workspace panel; with none, as in a bot's own chat, the chip opens it
 * in a new browser tab or saves it (`openPostFile`).
 */
export const PostFileOpenContext = createContext<((post: ThreadPost, file: ThreadPostFile) => void) | null>(null);
