/**
 * A group chat's messages (posts): a member's, which may call one of their
 * bots, and a bot's answer. None starts a turn. Every route answers 404 while
 * the deployment has `bots_in_shared_workspaces` off.
 */
import { api } from '@/api/client';
import type {
  ThreadCommentsResponse, ThreadPost, ThreadPostCall, ThreadPostCreate, ThreadPostFileLink, ThreadPostFileSaved, ThreadPostFileSpotsResponse,
  ThreadPostsResponse, UnseenComments,
} from '@/types/bots';
import { withCalledBots } from '@/lib/threadPosts';

const posts = (threadId: string) => `/api/v1/threads/${encodeURIComponent(threadId)}/posts`;

export interface PostsPage {
  posts: ThreadPost[];
  /** Older posts are left to read, `before` the oldest of these. */
  hasMore: boolean;
  /** The newest page's messages with comments the reader has not seen. */
  unseenComments?: UnseenComments[];
}

/** A page of a message's comments, with the message. */
export interface CommentsPage extends PostsPage {
  post: ThreadPost;
}

/** The newest page of the chat's posts, or with `before` the page older than
 *  that post. */
export async function listThreadPosts(
  threadId: string,
  { before, limit, signal }: { before?: string; limit?: number; signal?: AbortSignal } = {},
): Promise<PostsPage> {
  const params: Record<string, string | number> = {};
  if (before) params.before = before;
  if (limit) params.limit = limit;
  const { data } = await api.get<ThreadPostsResponse>(posts(threadId), { params, signal });
  return { posts: (data.posts ?? []).map(withCalledBots), hasMore: !!data.has_more, unseenComments: data.unseen_comments ?? [] };
}

/** The chat's calls whose bots are still at work, oldest first. */
export async function listOpenCalls(threadId: string, signal?: AbortSignal): Promise<ThreadPostCall[]> {
  const { data } = await api.get<{ calls?: ThreadPostCall[] }>(`/api/v1/threads/${encodeURIComponent(threadId)}/post-calls`, { signal });
  return data.calls ?? [];
}

/** The newest page of a message's comments, or with `before` the page older
 *  than that comment. 404 `post_not_found` for a message not in the chat or
 *  itself a comment. */
export async function listPostComments(
  threadId: string,
  postId: string,
  { before, limit, signal }: { before?: string; limit?: number; signal?: AbortSignal } = {},
): Promise<CommentsPage> {
  const params: Record<string, string | number> = {};
  if (before) params.before = before;
  if (limit) params.limit = limit;
  const { data } = await api.get<ThreadCommentsResponse>(`${posts(threadId)}/${encodeURIComponent(postId)}/comments`, { params, signal });
  return { post: data.post && withCalledBots(data.post), posts: (data.posts ?? []).map(withCalledBots), hasMore: !!data.has_more };
}

/** A message to the chat, or with `parent_id` a comment under one, calling
 *  the bots it names (`bot_id`, or `bot_ids` for two or more) or none. */
export async function createThreadPost(threadId: string, body: ThreadPostCreate): Promise<ThreadPost> {
  const { data } = await api.post<ThreadPost>(posts(threadId), body);
  return withCalledBots(data);
}

const fileRoute = (threadId: string, postId: string, fileId: string) =>
  `${posts(threadId)}/${encodeURIComponent(postId)}/files/${encodeURIComponent(fileId)}`;

/** A short-lived link to a post's file, `download` naming it as an attachment;
 *  `url: null` where the server holds the bytes (`getPostFileContent`). */
export async function getPostFileLink(
  threadId: string,
  postId: string,
  fileId: string,
  { download = false, signal }: { download?: boolean; signal?: AbortSignal } = {},
): Promise<ThreadPostFileLink> {
  const { data } = await api.get<ThreadPostFileLink>(`${fileRoute(threadId, postId, fileId)}/link`, {
    params: { download: download ? 'true' : 'false' },
    signal,
  });
  return { url: data?.url ?? null, expires_at: data?.expires_at ?? null };
}

/** A post's file's bytes, where its link has no URL. */
export async function getPostFileContent(threadId: string, postId: string, fileId: string, signal?: AbortSignal): Promise<Blob> {
  const { data } = await api.get<Blob>(`${fileRoute(threadId, postId, fileId)}/content`, { responseType: 'blob', signal });
  return data;
}

/** An HTML file's text with the page bridge spliced in, served inert, as a
 *  Drive page's is: `comments` where the layer draws over it, else `view`. */
export async function getPostFilePage(
  threadId: string,
  postId: string,
  fileId: string,
  { inject, signal }: { inject: 'comments' | 'view'; signal?: AbortSignal },
): Promise<string> {
  const { data } = await api.get<string>(`${fileRoute(threadId, postId, fileId)}/page`, { params: { inject }, responseType: 'text', signal });
  return data;
}

/** Every post of every spot chain on a file of `postId`, oldest first. */
export async function listPostFileSpots(threadId: string, postId: string, fileId: string, signal?: AbortSignal): Promise<ThreadPost[]> {
  const { data } = await api.get<ThreadPostFileSpotsResponse>(`${fileRoute(threadId, postId, fileId)}/spots`, { signal });
  return (data?.posts ?? []).map(withCalledBots);
}

/** Writes the file into the shared workspace's folder, beside any file of
 *  its name rather than over it; resolves the path it took. */
export async function savePostFile(threadId: string, postId: string, fileId: string): Promise<ThreadPostFileSaved> {
  const { data } = await api.post<ThreadPostFileSaved>(`${fileRoute(threadId, postId, fileId)}/save`);
  return data;
}
