/** How the files a bot keeps read to a person: a title and a line for each,
 *  in place of its path and header. */
import type { TFunction } from 'i18next';
import type { BotMemoryFile } from '@/types/botMemory';

export const OPEN_WORK_KEY = 'open_work.md';
export const LIST_KEY = 'memory/memory.md';

const FRONTMATTER = /^---[ \t]*\r?\n([\s\S]*?)\r?\n---[ \t]*(?:\r?\n|$)/;

export function hasHeader(content: string): boolean {
  return FRONTMATTER.test(content);
}

/** The text without its header. */
export function memoryBody(content: string): string {
  return content.replace(FRONTMATTER, '').trim();
}

/** One plain value of the header: it labels the row, so not a YAML parse. */
function headerValue(content: string, field: 'name' | 'description'): string {
  const header = FRONTMATTER.exec(content)?.[1] ?? '';
  const raw = new RegExp(`^${field}[ \\t]*:(.*)$`, 'm').exec(header)?.[1].trim() ?? '';
  // A block's marker, whose words are on the lines after it.
  if (/^[|>][+-]?$/.test(raw)) return '';
  return (/^(['"])(.*)\1$/.exec(raw)?.[2] ?? raw).trim();
}

/** The kinds the bot files a lesson under, as its file's name starts. */
const KIND = /^(?:user|feedback|project|reference)[_-]+/i;

/** `feedback_brief_timing` as "Brief timing". */
function unslug(slug: string): string {
  const words = slug.replace(KIND, '').replace(/[_-]+/g, ' ').trim() || slug;
  return words.charAt(0).toUpperCase() + words.slice(1);
}

const SLUG = /^[a-z0-9]+(?:[_-][a-z0-9]+)+$/;

export function memoryTitle({ key, content }: BotMemoryFile, t: TFunction): string {
  if (key === OPEN_WORK_KEY) return t('bots:memory.openWork');
  if (key === LIST_KEY) return t('bots:memory.list');
  const name = headerValue(content, 'name');
  if (name) return SLUG.test(name) ? unslug(name) : name;
  return unslug(key.split('/').pop()!.replace(/\.(?:md|markdown)$/i, ''));
}

export function memoryLine({ key, content }: BotMemoryFile, t: TFunction): string {
  if (key === OPEN_WORK_KEY) return t('bots:memory.openWorkDesc');
  if (key === LIST_KEY) return t('bots:memory.listDesc');
  return headerValue(content, 'description');
}

/** The file a link in `from` names, as a key; what is not a path beside it
 *  (a web address, an anchor) names none. */
export function linkedKey(from: string, href: string | undefined): string | null {
  if (!href || /^(?:[a-z][a-z0-9+.-]*:|\/|#)/i.test(href)) return null;
  try {
    return decodeURIComponent(new URL(href, `https://memory.invalid/${from}`).pathname.slice(1));
  } catch {
    return null;
  }
}
