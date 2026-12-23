import { api } from '@/api/client';
import type { FilePlace } from '@/api/linkOpens';

/** A file shared by link, as what acts on it knows it: its link's code, and what to call it. */
export interface SharedFileRef {
  code: string;
  name: string;
}

/** A file someone else shared by link: with the person's team, or one they opened themselves. */
export interface SharedWithMe extends SharedFileRef {
  audience: 'public' | 'organization' | 'team';
  /** The organization's or team's name; null for a public link. */
  audience_name: string | null;
  /** Said only for a link that opens to members. */
  shared_by: string | null;
  updated_at: string;
  /** Null until the person opens it. */
  opened_at: string | null;
}

export interface SharedWithMeList {
  files: SharedWithMe[];
  /** More than one read brings back. */
  truncated: boolean;
}

const BASE = '/api/v1/shared-with-me';
const of = (code: string) => `${BASE}/${encodeURIComponent(code)}`;

export async function getSharedWithMe(): Promise<SharedWithMeList> {
  return (await api.get<SharedWithMeList>(BASE)).data;
}

/** Notes that the person opened the link, which puts it on their list. */
export async function noteSharedOpened(code: string): Promise<void> {
  await api.put(of(code));
}

/** Takes the link off the person's list; it still opens for them. */
export async function removeSharedWithMe(code: string): Promise<void> {
  await api.delete(of(code));
}

/** Where a copy of a shared file is saved: a folder of a Drive space (by its ref), or the top of a workspace. */
export type CopyTo =
  | { kind: 'drive'; space: string; folder: string }
  | { kind: 'workspace'; workspace_id: string };

/** Saves a copy of the file behind a link, with all it uses; answers where it is. */
export async function copySharedFile(code: string, to: CopyTo): Promise<FilePlace> {
  return (await api.post<FilePlace>(`/api/v1/share-links/${encodeURIComponent(code)}/copy`, { to })).data;
}
