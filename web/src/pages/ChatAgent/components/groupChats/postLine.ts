/** A group chat post in one line. */
import type { TFunction } from 'i18next';
import type { ThreadPost } from '@/types/bots';
import { fileNamesLine } from '../threadPosts/postFileLinks';

/** Its words, or for a message of files alone their names. */
export function postLine(post: Pick<ThreadPost, 'text' | 'files'>, t: TFunction, locale: string): string {
  const words = post.text.replace(/\s+/g, ' ').trim();
  if (words || !post.files?.length) return words;
  const names = post.files.map((f) => f.name);
  return fileNamesLine(names, names.length, t, locale);
}
