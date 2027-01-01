import { api } from '@/api/client';
import type {
  KnowledgeEntriesPage,
  KnowledgeEntry,
  KnowledgePublication,
  KnowledgePublishedIn,
  KnowledgeSourceIn,
  KnowledgeTarget,
  PublishBody,
  PublishResult,
} from '@/types/knowledge';

const BASE = '/api/v1/knowledge';

/** An entry's route; `root` is its id or its path in the knowledge base. */
const entryAt = (space: string, root: string, route = '') =>
  `${BASE}/${encodeURIComponent(space)}/entries/${encodeURIComponent(root)}${route}`;

/** A knowledge base's live entries, newest publish first; `limit` past the server's default page, up to 200. */
export async function listKnowledgeEntries(space: string, cursor?: string | null, limit?: number): Promise<KnowledgeEntriesPage> {
  const { data } = await api.get<KnowledgeEntriesPage>(`${BASE}/${encodeURIComponent(space)}/entries`, {
    params: { ...(cursor ? { cursor } : {}), ...(limit ? { limit } : {}) },
  });
  return data;
}

/** One live entry, by its id or its path. */
export async function getKnowledgeEntry(space: string, root: string): Promise<KnowledgeEntry> {
  const { data } = await api.get<KnowledgeEntry>(entryAt(space, root));
  return data;
}

/** An entry's publishes, newest first. */
export async function getKnowledgeHistory(space: string, root: string): Promise<KnowledgePublication[]> {
  const { data } = await api.get<{ publications: KnowledgePublication[] }>(entryAt(space, root, '/history'));
  return data.publications;
}

/** What a Drive item or a thread was last published as, in each knowledge base that holds it. */
export async function getPublishedAs(target: KnowledgeTarget): Promise<KnowledgePublishedIn[]> {
  const params = target.kind === 'drive'
    ? { space: target.space, entry_id: target.entryId }
    : { thread_id: target.threadId };
  const { data } = await api.get<{ knowledge_bases: KnowledgePublishedIn[] }>(`${BASE}/published-as`, { params });
  return data.knowledge_bases;
}

/** The source a publish reads, as the server names it. */
export function sourceOf(target: KnowledgeTarget): KnowledgeSourceIn {
  return target.kind === 'drive'
    ? { kind: 'drive', space: target.space, path: target.path, entry_id: target.entryId }
    : { kind: 'thread', thread_id: target.threadId };
}

/** Publish a new entry, or with `entry` an update of one: from `source`, or without it from the entry's own. */
export async function publishToKnowledge(space: string, body: PublishBody): Promise<PublishResult> {
  const { data } = await api.post<PublishResult>(`${BASE}/${encodeURIComponent(space)}/publish`, body);
  return data;
}

/** Unpublish an entry: it goes to the knowledge base's trash. */
export async function unpublishKnowledgeEntry(space: string, root: string): Promise<void> {
  await api.delete(entryAt(space, root));
}
