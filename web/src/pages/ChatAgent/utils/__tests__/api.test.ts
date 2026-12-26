import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import type { Mock } from 'vitest';
import { reloadHeld } from '@/lib/reloadHolds';

vi.mock('@/api/client', () => {
  const mockGet = vi.fn().mockResolvedValue({ data: {} });
  const mockPost = vi.fn().mockResolvedValue({ data: {} });
  const mockPut = vi.fn().mockResolvedValue({ data: {} });
  const mockDelete = vi.fn().mockResolvedValue({ data: {} });
  const mockPatch = vi.fn().mockResolvedValue({ data: {} });
  return {
    api: {
      get: mockGet,
      post: mockPost,
      put: mockPut,
      delete: mockDelete,
      patch: mockPatch,
      defaults: { baseURL: 'http://localhost:8000' },
    },
  };
});

vi.mock('@/lib/supabase', () => ({
  supabase: null,
}));

// The watch loop rotates its own token on a 401, so these have to be steerable.
// Defaults match the unmocked behaviour under `supabase: null`: no header, and
// nothing to rotate to.
const authMocks = vi.hoisted(() => ({
  getAuthHeaders: vi.fn<() => Promise<Record<string, string>>>(async () => ({})),
  refreshAccessToken: vi.fn<(refused: string | null) => Promise<string | null>>(async () => null),
}));
// `bearerTokenOf` comes from the real module: it is the pure header parser the
// 401 path hands its argument through, so a stub here would only be asserting
// this file's own idea of what a Bearer header looks like.
vi.mock('@/lib/authToken', async (importActual) => ({
  ...(await importActual<typeof import('@/lib/authToken')>()),
  getAuthHeaders: () => authMocks.getAuthHeaders(),
  refreshAccessToken: (refused: string | null) => authMocks.refreshAccessToken(refused),
  getAccessToken: async () => null,
  publishSession: () => {},
  clearAuthToken: () => {},
}));

import { api } from '@/api/client';
import {
  getWorkspaces,
  getHomeWorkspace,
  createThreadWithTitle,
  createWorkspace,
  deleteWorkspace,
  getWorkspace,
  getThread,
  deleteThread,
  sendHitlResponse,
  sendChatMessageStream,
  replayThreadHistory,
  fetchMarketWatch,
  streamWorkspaceEvents,
  watchThread,
  reconnectToWorkflowStream,
  getReportBackStatus,
  getHandoffLiveness,
  // Re-exported by the API boundary from ../reportBackSignal — importing them here
  // pins that the boundary surface exposes the decoded signal.
  decodeReportBackSignal,
  shouldArmReportBack,
  formatApiErrorDetail,
  apiErrorDetailMessage,
} from '../api';

const mockGet = api.get as Mock;
const mockPost = api.post as Mock;
const mockDelete = api.delete as Mock;

describe('ChatAgent API utilities', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    // `clearAllMocks` clears calls but keeps implementations, so a test that
    // steers these would otherwise steer every test after it. Back to the
    // unmocked behaviour under `supabase: null`: no header, nothing to rotate to.
    authMocks.getAuthHeaders.mockResolvedValue({});
    authMocks.refreshAccessToken.mockResolvedValue(null);
  });

  describe('getWorkspaces', () => {
    it('calls api.get with default params', async () => {
      const mockData = { workspaces: [], total: 0 };
      mockGet.mockResolvedValue({ data: mockData });

      const result = await getWorkspaces();
      expect(mockGet).toHaveBeenCalledWith('/api/v1/workspaces', {
        params: { limit: 20, offset: 0, sort_by: 'custom' },
      });
      expect(result).toEqual(mockData);
    });

    it('passes custom limit, offset, and sortBy', async () => {
      mockGet.mockResolvedValue({ data: {} });

      await getWorkspaces(10, 5, 'name');
      expect(mockGet).toHaveBeenCalledWith('/api/v1/workspaces', {
        params: { limit: 10, offset: 5, sort_by: 'name' },
      });
    });

    it('asks for Home only when the caller includes it', async () => {
      mockGet.mockResolvedValue({ data: {} });

      await getWorkspaces(20, 0, 'custom', true);
      expect(mockGet).toHaveBeenCalledWith('/api/v1/workspaces', {
        params: { limit: 20, offset: 0, sort_by: 'custom', include_home: true },
      });
    });
  });

  describe('getHomeWorkspace', () => {
    const refusal = (status: number) => Object.assign(new Error(`status ${status}`), { response: { status } });

    it("posts to Home's endpoint and returns the row", async () => {
      const home = { workspace_id: 'home-1', is_home: true, status: 'unbound' };
      mockPost.mockResolvedValue({ data: home });

      const result = await getHomeWorkspace();
      expect(mockPost).toHaveBeenCalledTimes(1);
      expect(mockPost).toHaveBeenCalledWith('/api/v1/workspaces/home');
      expect(result).toEqual(home);
    });

    it.each([404, 500])('passes a %i refusal through, with no second endpoint to ask', async (status) => {
      mockPost.mockRejectedValueOnce(refusal(status));

      await expect(getHomeWorkspace()).rejects.toThrow(`status ${status}`);
      expect(mockPost).toHaveBeenCalledTimes(1);
    });
  });

  describe('createThreadWithTitle', () => {
    it('names the workspace and no agent mode', async () => {
      mockPost.mockResolvedValue({ data: { thread_id: 't-1' } });

      await createThreadWithTitle({ workspaceId: 'ws-1', firstQuery: 'hi' });
      const [url, body] = mockPost.mock.calls[0];
      expect(url).toBe('/api/v1/threads');
      expect(body).toEqual({ first_query: 'hi', workspace_id: 'ws-1' });
    });

    it('sends the title a caller names, beside an empty first query', async () => {
      mockPost.mockResolvedValue({ data: { thread_id: 't-1' } });

      await createThreadWithTitle({ workspaceId: 'ws-1', firstQuery: '', title: 'Getting started' });
      const [, body] = mockPost.mock.calls[0];
      expect(body).toEqual({ first_query: '', title: 'Getting started', workspace_id: 'ws-1' });
    });

    it('asks for a thread shared with its workspace only when the switch says so', async () => {
      mockPost.mockResolvedValue({ data: { thread_id: 't-1' } });

      await createThreadWithTitle({ workspaceId: 'ws-1', firstQuery: 'hi', sharedWithWorkspace: true });
      await createThreadWithTitle({ workspaceId: 'ws-1', firstQuery: 'hi', sharedWithWorkspace: false });
      expect(mockPost.mock.calls[0][1]).toEqual({ first_query: 'hi', workspace_id: 'ws-1', shared_with_workspace: true });
      // Private is the server's default, so a private or personal thread's request is unchanged.
      expect(mockPost.mock.calls[1][1]).toEqual({ first_query: 'hi', workspace_id: 'ws-1' });
    });

    it("stores the thread's own effort and fast mode only when picked", async () => {
      mockPost.mockResolvedValue({ data: { thread_id: 't-1' } });

      await createThreadWithTitle({ workspaceId: 'ws-1', firstQuery: 'hi', reasoningEffort: 'high', fastMode: false });
      expect(mockPost.mock.calls[0][1]).toMatchObject({ reasoning_effort: 'high', fast_mode: false });
    });
  });

  describe('createWorkspace', () => {
    it('posts workspace data and returns response', async () => {
      const mockWs = { workspace_id: 'ws-new', name: 'My Workspace' };
      mockPost.mockResolvedValue({ data: mockWs });

      const result = await createWorkspace('My Workspace', 'desc', { mode: 'ptc' });
      expect(mockPost).toHaveBeenCalledWith('/api/v1/workspaces', {
        name: 'My Workspace',
        description: 'desc',
        config: { mode: 'ptc' },
      });
      expect(result).toEqual(mockWs);
    });
  });

  describe('deleteWorkspace', () => {
    it('throws when workspaceId is falsy', async () => {
      await expect(deleteWorkspace(null as unknown as string)).rejects.toThrow('Workspace ID is required');
      await expect(deleteWorkspace('')).rejects.toThrow('Workspace ID is required');
    });

    it('calls api.delete with trimmed workspace id', async () => {
      mockDelete.mockResolvedValue({});

      await deleteWorkspace('  ws-123  ');
      expect(mockDelete).toHaveBeenCalledWith('/api/v1/workspaces/ws-123');
    });

    it('asks for the folder to go only when told to', async () => {
      mockDelete.mockResolvedValue({});

      await deleteWorkspace('ws-123', { deleteFiles: true });
      expect(mockDelete).toHaveBeenLastCalledWith('/api/v1/workspaces/ws-123', { params: { delete_files: true } });

      await deleteWorkspace('ws-123', { deleteFiles: false });
      expect(mockDelete).toHaveBeenLastCalledWith('/api/v1/workspaces/ws-123');
    });
  });

  describe('getWorkspace', () => {
    it('throws when workspaceId is falsy', async () => {
      await expect(getWorkspace(null as unknown as string)).rejects.toThrow('Workspace ID is required');
    });

    it('returns workspace data', async () => {
      const mockWs = { workspace_id: 'ws-1', name: 'Test' };
      mockGet.mockResolvedValue({ data: mockWs });

      const result = await getWorkspace('ws-1');
      expect(result).toEqual(mockWs);
    });
  });

  describe('getThread', () => {
    it('throws when threadId is falsy', async () => {
      await expect(getThread(null as unknown as string)).rejects.toThrow('Thread ID is required');
    });

    it('fetches thread by id', async () => {
      const mockThread = { thread_id: 't-1', title: 'Thread 1' };
      mockGet.mockResolvedValue({ data: mockThread });

      const result = await getThread('t-1');
      expect(mockGet).toHaveBeenCalledWith('/api/v1/threads/t-1');
      expect(result).toEqual(mockThread);
    });
  });

  describe('deleteThread', () => {
    it('throws when threadId is falsy', async () => {
      await expect(deleteThread(null as unknown as string)).rejects.toThrow('Thread ID is required');
    });

    it('calls api.delete and returns response data', async () => {
      const mockResp = { success: true, thread_id: 't-1' };
      mockDelete.mockResolvedValue({ data: mockResp });

      const result = await deleteThread('t-1');
      expect(mockDelete).toHaveBeenCalledWith('/api/v1/threads/t-1');
      expect(result).toEqual(mockResp);
    });
  });

  describe('sendHitlResponse', () => {
    let originalFetch: typeof global.fetch;

    beforeEach(() => {
      originalFetch = global.fetch;
      // Mock fetch to return a readable stream that ends immediately
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers(),
        body: {
          getReader: () => ({
            read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
          }),
        },
      });
    });

    afterEach(() => {
      global.fetch = originalFetch;
    });

    it('names the workspace and no agent mode in the request body', async () => {
      await sendHitlResponse({ int1: { decisions: [{ type: 'approve' }] } }, 'ws-1', 't-1', { onEvent: () => {} });

      const fetchMock = global.fetch as Mock;
      expect(fetchMock).toHaveBeenCalledTimes(1);
      const [, opts] = fetchMock.mock.calls[0];
      const body = JSON.parse(opts.body);
      expect(body.workspace_id).toBe('ws-1');
      expect(body).not.toHaveProperty('agent_mode');
    });

    it('includes model options when provided', async () => {
      await sendHitlResponse(
        { int1: { decisions: [{ type: 'approve' }] } },
        'ws-1', 't-1',
        { onEvent: () => {}, llmModel: 'gpt-4o', reasoningEffort: 'high', fastMode: true },
      );

      const fetchMock = global.fetch as Mock;
      const [, opts] = fetchMock.mock.calls[0];
      const body = JSON.parse(opts.body);
      expect(body.llm_model).toBe('gpt-4o');
      expect(body.reasoning_effort).toBe('high');
      expect(body.fast_mode).toBe(true);
    });

    it('names the run from Content-Location with the first frame, not the headers or a keepalive', async () => {
      // The server beats through setup, so its headers precede admission and the
      // run they name may never start.
      const encoder = new TextEncoder();
      const chunks = [':keepalive\n\n', 'event: metadata\ndata: {"run_id": "abc-123"}\n\n'];
      const callOrder: string[] = [];
      const readMock = vi.fn().mockImplementation(() => {
        const next = chunks.shift();
        callOrder.push(next ? `read:${next.slice(0, 6)}` : 'read:end');
        return Promise.resolve(next ? { done: false, value: encoder.encode(next) } : { done: true, value: undefined });
      });
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers({
          'Content-Location': '/api/v1/threads/t-1/messages/stream?run_id=abc-123',
        }),
        body: {
          getReader: () => ({ read: readMock }),
        },
      });

      const onRunIdResolved = vi.fn().mockImplementation((rid: string) => {
        callOrder.push(`run-id:${rid}`);
      });
      const onEvent = vi.fn().mockImplementation(() => {
        callOrder.push('event');
      });

      await sendHitlResponse(
        { int1: { decisions: [{ type: 'approve' }] } },
        'ws-1', 't-1',
        { onEvent, onRunIdResolved },
      );

      expect(onRunIdResolved).toHaveBeenCalledTimes(1);
      // Carries the server-assigned thread_id parsed from the same
      // Content-Location path, so an early stop can hard-cancel the run.
      expect(onRunIdResolved).toHaveBeenCalledWith('abc-123', 't-1');
      expect(callOrder).toEqual(['read::keepa', 'read:event:', 'run-id:abc-123', 'event', 'read:end']);
    });

    it.each([
      ['a hold, which comes ahead of the run row', 'turn_held', false],
      ['a cold start, which comes after it', 'workspace_status', true],
    ])('names the run or not on %s', async (_case, event, named) => {
      const encoder = new TextEncoder();
      const chunks = [`id: 0\nevent: ${event}\ndata: {"status": "x"}\n\n`];
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers({
          'Content-Location': '/api/v1/threads/t-1/messages/stream?run_id=abc-123',
        }),
        body: {
          getReader: () => ({
            read: () => {
              const next = chunks.shift();
              return Promise.resolve(next ? { done: false, value: encoder.encode(next) } : { done: true, value: undefined });
            },
          }),
        },
      });

      const onRunIdResolved = vi.fn();
      await sendHitlResponse({ int1: { decisions: [{ type: 'approve' }] } }, 'ws-1', 't-1', { onEvent: () => {}, onRunIdResolved });

      expect(onRunIdResolved).toHaveBeenCalledTimes(named ? 1 : 0);
    });

    it('holds the stale-build reload through setup frames until the run speaks', async () => {
      const encoder = new TextEncoder();
      const chunks = [
        ':keepalive\n\n',
        'id: 0\nevent: turn_held\ndata: {"status": "held"}\n\n',
        'id: 1\nevent: metadata\ndata: {"run_id": "abc-123"}\n\n',
      ];
      const heldAtEachRead: boolean[] = [];
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers(),
        body: {
          getReader: () => ({
            read: () => {
              heldAtEachRead.push(reloadHeld());
              const next = chunks.shift();
              return Promise.resolve(next ? { done: false, value: encoder.encode(next) } : { done: true, value: undefined });
            },
          }),
        },
      });

      await sendHitlResponse({ int1: { decisions: [{ type: 'approve' }] } }, 'ws-1', 't-1', { onEvent: () => {} });

      expect(heldAtEachRead).toEqual([true, true, true, false]);
      expect(reloadHeld()).toBe(false);
    });

    it('does NOT invoke onRunIdResolved when Content-Location lacks run_id', async () => {
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers({ 'Content-Location': '/api/v1/threads/t-1/messages/stream' }),
        body: {
          getReader: () => ({ read: vi.fn().mockResolvedValue({ done: true, value: undefined }) }),
        },
      });

      const onRunIdResolved = vi.fn();
      await sendHitlResponse(
        { int1: { decisions: [{ type: 'approve' }] } },
        'ws-1', 't-1',
        { onEvent: () => {}, onRunIdResolved },
      );
      expect(onRunIdResolved).not.toHaveBeenCalled();
    });
  });

  describe('streamWorkspaceEvents', () => {
    let originalFetch: typeof global.fetch;

    beforeEach(() => {
      originalFetch = global.fetch;
    });

    afterEach(() => {
      global.fetch = originalFetch;
    });

    /** Build a fetch mock whose body streams the given SSE text chunks. */
    function mockSSEResponse(chunks: string[], { ok = true } = {}) {
      const encoder = new TextEncoder();
      const queue = [...chunks];
      const reader = {
        read: vi.fn(async () => {
          if (queue.length === 0) return { done: true, value: undefined };
          return { done: false, value: encoder.encode(queue.shift()!) };
        }),
        cancel: vi.fn(async () => {}),
      };
      const fetchMock = vi.fn().mockResolvedValue({
        ok,
        status: ok ? 200 : 503,
        body: ok ? { getReader: () => reader } : null,
      });
      global.fetch = fetchMock as unknown as typeof fetch;
      return { fetchMock, reader };
    }

    const ctrl = () => new AbortController().signal;

    it('parses a status event and passes status + sandbox_state + computer_id', async () => {
      mockSSEResponse([
        'event: status\ndata: {"workspace_id":"ws-1","computer_id":"comp-1","status":"starting","sandbox_state":"archived"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledWith('starting', 'archived', 'comp-1');
    });

    it('omits sandbox_state when the payload has none', async () => {
      mockSSEResponse([
        'event: status\ndata: {"workspace_id":"ws-1","computer_id":"comp-1","status":"running"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledWith('running', undefined, 'comp-1');
    });

    it('passes computer_id as undefined when the workspace has no machine', async () => {
      // Home before its first start frames computer_id: null rather than
      // dropping the key.
      mockSSEResponse([
        'event: status\ndata: {"workspace_id":"ws-1","computer_id":null,"status":"running"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledWith('running', undefined, undefined);
    });

    it('handles an event split across read() chunks', async () => {
      // The "data:" line arrives in a separate read than "event:".
      mockSSEResponse([
        'event: status\n',
        'data: {"status":"starting"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledWith('starting', undefined, undefined);
    });

    it('stops on a timeout event without emitting further statuses', async () => {
      mockSSEResponse([
        'event: status\ndata: {"status":"starting"}\n\n',
        'event: timeout\ndata: {}\n\n',
        'event: status\ndata: {"status":"running"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledTimes(1);
      expect(onStatus).toHaveBeenCalledWith('starting', undefined, undefined);
    });

    it('skips a malformed payload but keeps consuming the stream', async () => {
      mockSSEResponse([
        'event: status\ndata: {not json}\n\n',
        'event: status\ndata: {"status":"running"}\n\n',
      ]);
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).toHaveBeenCalledTimes(1);
      expect(onStatus).toHaveBeenCalledWith('running', undefined, undefined);
    });

    it('returns without emitting when the response is not ok', async () => {
      mockSSEResponse(['event: status\ndata: {"status":"running"}\n\n'], { ok: false });
      const onStatus = vi.fn();
      await streamWorkspaceEvents('ws-1', onStatus, ctrl());
      expect(onStatus).not.toHaveBeenCalled();
    });

    it('no-ops with an empty workspace id and never fetches', async () => {
      const fetchMock = vi.fn();
      global.fetch = fetchMock as unknown as typeof fetch;
      const onStatus = vi.fn();
      await streamWorkspaceEvents('', onStatus, ctrl());
      expect(fetchMock).not.toHaveBeenCalled();
      expect(onStatus).not.toHaveBeenCalled();
    });

    it('swallows a network error and resolves (best-effort)', async () => {
      global.fetch = vi.fn().mockRejectedValue(new Error('network down')) as unknown as typeof fetch;
      const onStatus = vi.fn();
      await expect(
        streamWorkspaceEvents('ws-1', onStatus, ctrl()),
      ).resolves.toBeUndefined();
      expect(onStatus).not.toHaveBeenCalled();
    });

    it('cancels the reader on close to release the stream', async () => {
      const { reader } = mockSSEResponse([
        'event: status\ndata: {"status":"running"}\n\n',
      ]);
      await streamWorkspaceEvents('ws-1', vi.fn(), ctrl());
      expect(reader.cancel).toHaveBeenCalled();
    });
  });

  describe('watchThread', () => {
    let originalFetch: typeof global.fetch;

    beforeEach(() => {
      originalFetch = global.fetch;
    });

    afterEach(() => {
      global.fetch = originalFetch;
    });

    /** Build a fetch mock whose /watch body streams the given SSE text chunks. */
    function mockWatchResponse(chunks: string[], { ok = true } = {}) {
      const encoder = new TextEncoder();
      const queue = [...chunks];
      const reader = {
        read: vi.fn(async () => {
          if (queue.length === 0) return { done: true, value: undefined };
          return { done: false, value: encoder.encode(queue.shift()!) };
        }),
        cancel: vi.fn(async () => {}),
      };
      const fetchMock = vi.fn().mockResolvedValue({
        ok,
        status: ok ? 200 : 503,
        body: ok ? { getReader: () => reader } : null,
      });
      global.fetch = fetchMock as unknown as typeof fetch;
      return { fetchMock, reader };
    }

    /** Run watchThread and resolve with the payload it reports (one-shot). */
    function runWatch(): Promise<{ run_id?: string | null } | undefined> {
      return new Promise((resolve) => {
        watchThread('th-home', resolve);
      });
    }

    it('parses the run_id from a wake delivered as a single frame', async () => {
      mockWatchResponse([
        'event: workflow_started\ndata: {"thread_id":"th-home","run_id":"rb-1"}\n\n',
      ]);
      expect(await runWatch()).toEqual({ run_id: 'rb-1', needs_input: null, cleared: false });
    });

    it('parses the run_id when the data line arrives in a later read() chunk', async () => {
      // Regression: the wake frame is split mid-`data:` across reads. Reacting on
      // first sight of the event name parsed partial JSON and lost the run_id,
      // forcing a /status fallback that a fast report-back has already torn down.
      mockWatchResponse([
        'event: workflow_started\ndata: {"thread_id":"th-home","ru',
        'n_id":"rb-1"}\n\n',
      ]);
      expect(await runWatch()).toEqual({ run_id: 'rb-1', needs_input: null, cleared: false });
    });

    it('skips keepalive pings before reporting the wake run_id', async () => {
      mockWatchResponse([
        ': ping\n\n',
        ': ping\n\n',
        'event: workflow_started\ndata: {"run_id":"rb-9"}\n\n',
      ]);
      expect(await runWatch()).toEqual({ run_id: 'rb-9', needs_input: null, cleared: false });
    });

    it('reports a null run_id for a malformed wake (caller falls back to /status)', async () => {
      mockWatchResponse(['event: workflow_started\ndata: {not json}\n\n']);
      expect(await runWatch()).toEqual({ run_id: null, needs_input: null, cleared: false });
    });

    it('joins multiple data: lines per the SSE spec before parsing', async () => {
      // A wake whose JSON spans multiple data: lines must concatenate with a
      // newline (SSE spec). The old single-line regex captured only the first
      // line, truncating the JSON and forcing a /status fallback.
      mockWatchResponse([
        'event: workflow_started\ndata: {"thread_id":"th-home",\ndata: "run_id":"rb-7"}\n\n',
      ]);
      expect(await runWatch()).toEqual({ run_id: 'rb-7', needs_input: null, cleared: false });
    });

    it('delivers the watch_snapshot frame to onSnapshot, then wakes to onWorkflowStarted', async () => {
      // The state-on-attach frame (backend SNAPSHOT_EVENT contract) carries the
      // report-back status slice; it must route to onSnapshot — never be
      // mistaken for a wake — and wakes after it must still deliver.
      mockWatchResponse([
        'event: watch_snapshot\ndata: {"thread_id":"th-home","pending_report_back":true,"report_back_run_id":"rb-s","active_tasks":["t1"]}\n\n',
        'event: workflow_started\ndata: {"run_id":"rb-1"}\n\n',
      ]);
      const snapshots: unknown[] = [];
      const payloads: Array<{ run_id?: string | null } | undefined> = [];
      await new Promise<void>((resolve) => {
        watchThread(
          'th-home',
          (p) => { payloads.push(p); },
          resolve,
          undefined,
          (s) => { snapshots.push(s); },
        );
      });
      expect(snapshots).toEqual([
        { thread_id: 'th-home', pending_report_back: true, report_back_run_id: 'rb-s', active_tasks: ['t1'] },
      ]);
      expect(payloads).toEqual([{ run_id: 'rb-1', needs_input: null, cleared: false }]);
    });

    it('keeps reading and delivers EVERY wake on one persistent connection (no cancel mid-stream)', async () => {
      // A Chief of Staff thread can hand off to N analysts whose report-backs arrive as
      // separate runs. The watch must forward every wake on a single connection:
      // the old one-shot behavior (cancel + return after wake #1) dropped wake #2+, so
      // only the first report-back streamed and the rest needed a page refresh.
      const { reader } = mockWatchResponse([
        'event: workflow_started\ndata: {"run_id":"rb-1"}\n\n',
        'event: workflow_started\ndata: {"run_id":"rb-2"}\n\n',
      ]);
      const payloads: Array<{ run_id?: string | null } | undefined> = [];
      const onResubscribed = vi.fn();
      await new Promise<void>((resolve) => {
        // onClosed (3rd arg) fires when the backend ends the stream — resolve then.
        watchThread('th-home', (p) => { payloads.push(p); }, resolve, onResubscribed);
      });
      expect(payloads).toEqual([
        { run_id: 'rb-1', needs_input: null, cleared: false },
        { run_id: 'rb-2', needs_input: null, cleared: false },
      ]);
      expect(reader.cancel).not.toHaveBeenCalled();
      // The initial (non-retry) subscription is not a recovery.
      expect(onResubscribed).not.toHaveBeenCalled();
    });

    it('invokes onClosed when the backend closes the stream without a deliberate abort', async () => {
      // A backend-side close (30-min cap / drop) must signal the caller so it can
      // null its abort ref and let a future re-arm re-subscribe a fresh watch.
      mockWatchResponse(['event: workflow_started\ndata: {"run_id":"rb-1"}\n\n']);
      const onClosed = vi.fn();
      await new Promise<void>((resolve) => {
        watchThread('th-home', () => {}, () => { onClosed(); resolve(); });
      });
      expect(onClosed).toHaveBeenCalledTimes(1);
    });

    it('rotates the token a 401 refused, then re-subscribes with the new one', async () => {
      // `fetch` does not throw on an HTTP status, so a 401 never reaches the
      // loop's catch and never spends one of its retries. Without this branch
      // the subscription ends on the first auth failure and the caller's paced
      // re-subscribe re-presents the same refused token every cycle.
      const encoder = new TextEncoder();
      const queue = ['event: workflow_started\ndata: {"run_id":"rb-1"}\n\n'];
      const reader = {
        read: vi.fn(async () => queue.length === 0
          ? { done: true, value: undefined }
          : { done: false, value: encoder.encode(queue.shift()!) }),
        cancel: vi.fn(async () => {}),
      };
      const fetchMock = vi.fn()
        .mockResolvedValueOnce({ ok: false, status: 401, body: null })
        .mockResolvedValue({ ok: true, status: 200, body: { getReader: () => reader } });
      global.fetch = fetchMock as unknown as typeof fetch;
      authMocks.getAuthHeaders
        .mockResolvedValueOnce({ Authorization: 'Bearer T' })
        .mockResolvedValue({ Authorization: 'Bearer U' });
      authMocks.refreshAccessToken.mockResolvedValue('U');

      const onResubscribed = vi.fn();
      const payload = await new Promise<{ run_id?: string | null } | undefined>((resolve) => {
        watchThread('th-home', resolve, undefined, onResubscribed);
      });

      // Rotated against the token that request actually carried, not whatever
      // the cache holds by the time the 401 lands.
      expect(authMocks.refreshAccessToken).toHaveBeenCalledTimes(1);
      expect(authMocks.refreshAccessToken).toHaveBeenCalledWith('T');
      expect(fetchMock).toHaveBeenCalledTimes(2);
      expect(payload).toEqual({ run_id: 'rb-1', needs_input: null, cleared: false });
      // The re-subscribe is a recovery, so the caller gets its catch-up signal.
      expect(onResubscribed).toHaveBeenCalledTimes(1);
    });

    it('does not spend a network retry on the token rotation', async () => {
      // The rotation rides the same loop, so without an allowance for it a
      // subscription that hit one 401 would face a flaky network with one retry
      // instead of MAX_RETRIES. `authRetried` caps the allowance at one.
      vi.useFakeTimers();
      try {
        const fetchMock = vi.fn()
          .mockResolvedValueOnce({ ok: false, status: 401, body: null })
          .mockRejectedValue(new Error('network down'));
        global.fetch = fetchMock as unknown as typeof fetch;
        authMocks.getAuthHeaders.mockResolvedValue({ Authorization: 'Bearer T' });
        authMocks.refreshAccessToken.mockResolvedValue('U');

        const closed = new Promise<void>((resolve) => {
          watchThread('th-home', () => {}, () => resolve());
        });
        await vi.advanceTimersByTimeAsync(30_000);
        await closed;

        // The refused subscribe, then the full MAX_RETRIES + 1 network attempts.
        expect(fetchMock).toHaveBeenCalledTimes(4);
      } finally {
        vi.useRealTimers();
      }
    });

    it('ends the subscription when the 401 cannot be rotated away', async () => {
      // Cooling down after a rate limit, signed out, or the force floor. Retrying
      // in-loop would re-present the refused token; ending lets the caller's
      // paced re-subscribe own the backoff instead.
      const fetchMock = vi.fn().mockResolvedValue({ ok: false, status: 401, body: null });
      global.fetch = fetchMock as unknown as typeof fetch;
      authMocks.getAuthHeaders.mockResolvedValue({ Authorization: 'Bearer T' });
      authMocks.refreshAccessToken.mockResolvedValue(null);

      const onClosed = vi.fn();
      await new Promise<void>((resolve) => {
        watchThread('th-home', () => {}, () => { onClosed(); resolve(); });
      });

      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(onClosed).toHaveBeenCalledTimes(1);
    });

    it('spends at most one rotation per subscription', async () => {
      // A token the server keeps refusing must not turn the retry budget into a
      // burst of rotations.
      const fetchMock = vi.fn().mockResolvedValue({ ok: false, status: 401, body: null });
      global.fetch = fetchMock as unknown as typeof fetch;
      authMocks.getAuthHeaders.mockResolvedValue({ Authorization: 'Bearer T' });
      authMocks.refreshAccessToken.mockResolvedValue('still-refused');

      await new Promise<void>((resolve) => {
        watchThread('th-home', () => {}, resolve);
      });

      expect(authMocks.refreshAccessToken).toHaveBeenCalledTimes(1);
      expect(fetchMock).toHaveBeenCalledTimes(2);
    });

    it('does NOT invoke onClosed after a caller-initiated abort', async () => {
      // A deliberate teardown (stopReportBackWatch .abort()) already cleaned up;
      // firing onClosed there would clobber a freshly re-armed watch's abort ref.
      let rejectRead: ((e: unknown) => void) | null = null;
      const reader = {
        read: vi.fn(() => new Promise((_res, rej) => { rejectRead = rej; })),
        cancel: vi.fn(async () => {}),
      };
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        body: { getReader: () => reader },
      }) as unknown as typeof fetch;

      const onClosed = vi.fn();
      const { abort } = watchThread('th-home', () => {}, onClosed);
      // Simulate fetch: aborting the signal rejects the in-flight read() with
      // an AbortError, which is exactly how the watch loop unwinds on teardown.
      abort.signal.addEventListener('abort', () =>
        rejectRead?.(Object.assign(new Error('aborted'), { name: 'AbortError' })),
      );
      // Let fetch resolve and the first read() begin before we abort.
      await Promise.resolve();
      await Promise.resolve();
      abort.abort();
      await new Promise((r) => setTimeout(r, 0));
      expect(onClosed).not.toHaveBeenCalled();
    });

    it('fires onResubscribed when the in-loop retry lands a fresh subscription, without double-firing onClosed', async () => {
      // A transient error drops the connection; the internal retry re-subscribes.
      // Wakes published during that gap are lost (pub/sub, no replay), so the
      // caller must be told to run a catch-up — that is onResubscribed. It is a
      // recovery signal, NOT a close: onClosed still fires exactly once, at the
      // eventual final close.
      vi.useFakeTimers();
      try {
        const encoder = new TextEncoder();
        const chunks = ['event: workflow_started\ndata: {"run_id":"rb-after-gap"}\n\n'];
        const reader = {
          read: vi.fn(async () =>
            chunks.length
              ? { done: false, value: encoder.encode(chunks.shift()!) }
              : { done: true, value: undefined },
          ),
          cancel: vi.fn(async () => {}),
        };
        global.fetch = vi
          .fn()
          .mockRejectedValueOnce(new TypeError('network dropped'))
          .mockResolvedValue({ ok: true, status: 200, body: { getReader: () => reader } }) as unknown as typeof fetch;

        const onResubscribed = vi.fn();
        const onClosed = vi.fn();
        const payloads: Array<{ run_id?: string | null } | undefined> = [];
        const done = new Promise<void>((resolve) => {
          watchThread(
            'th-home',
            (p) => { payloads.push(p); },
            () => { onClosed(); resolve(); },
            onResubscribed,
          );
        });
        // Attempt 0 rejects → the loop backs off 1s → attempt 1 re-subscribes.
        await vi.advanceTimersByTimeAsync(1000);
        await done;

        expect(onResubscribed).toHaveBeenCalledTimes(1);
        // The wake buffered on the fresh connection was still delivered.
        expect(payloads).toEqual([{ run_id: 'rb-after-gap', needs_input: null, cleared: false }]);
        // Final close signalled exactly once — the recovery didn't double-fire it.
        expect(onClosed).toHaveBeenCalledTimes(1);
      } finally {
        vi.useRealTimers();
      }
    });

    it('does NOT fire onResubscribed for a hard-failing endpoint (non-ok response is a final close, not a recovery)', async () => {
      // A non-ok response returns immediately (no retry loop): there is no fresh
      // subscription to catch up from, so signalling a recovery would make the
      // caller reconcile against a dead endpoint. onClosed still fires once.
      mockWatchResponse([], { ok: false });
      const onResubscribed = vi.fn();
      const onClosed = vi.fn();
      await new Promise<void>((resolve) => {
        watchThread('th-home', () => {}, () => { onClosed(); resolve(); }, onResubscribed);
      });
      expect(onResubscribed).not.toHaveBeenCalled();
      expect(onClosed).toHaveBeenCalledTimes(1);
    });
  });

  describe('sendChatMessageStream — market-watch skill via additional_context', () => {
    // The market_watch body flag was retired: the Watch toggle now rides as a
    // `market-watch` skills item in additional_context (ChatView appends it).
    // These pin the send-path body contract — the skill item is forwarded
    // verbatim, and no market_watch key is ever emitted.
    let originalFetch: typeof global.fetch;

    beforeEach(() => {
      originalFetch = global.fetch;
      global.fetch = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers(),
        body: {
          getReader: () => ({
            read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
          }),
        },
      });
    });

    afterEach(() => {
      global.fetch = originalFetch;
    });

    const bodyOfLastSend = () => {
      const fetchMock = global.fetch as Mock;
      const [, opts] = fetchMock.mock.calls[0];
      return JSON.parse(opts.body) as Record<string, unknown>;
    };

    // Watch ON: additional_context carries the market-watch skills item.
    it('forwards the market-watch skills item and sets no market_watch flag', async () => {
      const skillItem = {
        type: 'skills',
        name: 'market-watch',
        instruction:
          'Market watch mode is on for this message. If the central tickers are not yet registered, register them with watch_market.',
      };
      await sendChatMessageStream(
        'hi', 'ws-1', 't-1', { onEvent: () => {}, additionalContext: [skillItem] },
      );

      const body = bodyOfLastSend();
      expect(body.market_watch).toBeUndefined();
      const item = (body.additional_context as Array<Record<string, unknown>>).find(
        (c) => c.type === 'skills' && c.name === 'market-watch',
      );
      expect(item).toBeDefined();
      expect(item!.instruction).toBe(skillItem.instruction);
    });

    // The workspace names where the turn runs; no agent mode rides along.
    it('names the workspace and no agent mode', async () => {
      await sendChatMessageStream('hi', 'ws-1', 't-1', { onEvent: () => {} });

      const body = bodyOfLastSend();
      expect(body.workspace_id).toBe('ws-1');
      expect(body).not.toHaveProperty('agent_mode');
    });

    // A send of file comments names them by id, with where the person reads;
    // the server claims them under the request key, so a retransmit carries
    // the same ids.
    it('carries file comment ids and where the person reads, and none when the send has none', async () => {
      await sendChatMessageStream('', 'ws-1', 't-1', {
        onEvent: () => {}, artifactComments: { ids: ['c-2', 'c-1'], reading: 'file' }, requestKey: 'rk-1',
      });
      const body = bodyOfLastSend();
      expect(body.artifact_comment_ids).toEqual(['c-2', 'c-1']);
      expect(body.reading).toBe('file');
      expect(body.request_key).toBe('rk-1');

      (global.fetch as Mock).mockClear();
      await sendChatMessageStream('hi', 'ws-1', 't-1', { onEvent: () => {}, artifactComments: { ids: [], reading: 'chat' } });
      expect(bodyOfLastSend()).not.toHaveProperty('artifact_comment_ids');
      expect(bodyOfLastSend()).not.toHaveProperty('reading');
    });

    // Watch OFF: no skills item, no market_watch key.
    it('sends no market-watch skill and no market_watch flag when off', async () => {
      await sendChatMessageStream('hi', 'ws-1', 't-1', { onEvent: () => {} });

      const body = bodyOfLastSend();
      expect(body.market_watch).toBeUndefined();
      expect(body.additional_context).toBeUndefined();
    });
  });

  describe('fetchMarketWatch', () => {
    it('throws when threadId is falsy', async () => {
      await expect(fetchMarketWatch('')).rejects.toThrow('Thread ID is required');
    });

    it('GETs the thread market-watch endpoint and returns the payload', async () => {
      const payload = { thread_id: 't-1', symbols: ['NVDA', 'TSLA'] };
      mockGet.mockResolvedValue({ data: payload });

      const result = await fetchMarketWatch('t-1');
      expect(mockGet).toHaveBeenCalledWith('/api/v1/threads/t-1/market-watch');
      expect(result).toEqual(payload);
    });
  });

  describe('reconnectToWorkflowStream transport-error classification (Prong A)', () => {
    let originalFetch: typeof global.fetch;

    beforeEach(() => {
      originalFetch = global.fetch;
    });

    afterEach(() => {
      global.fetch = originalFetch;
    });

    /** Build a fetch mock whose reader.read() rejects with the given error. */
    function mockRejectingReader(error: Error) {
      const reader = {
        read: vi.fn().mockRejectedValue(error),
        cancel: vi.fn(async () => {}),
      };
      const fetchMock = vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        headers: new Headers(),
        body: { getReader: () => reader },
      });
      global.fetch = fetchMock as unknown as typeof fetch;
      return { fetchMock, reader };
    }

    it('classifies a TypeError("Load failed") read rejection as a disconnect (iOS Safari background-kill)', async () => {
      // The fail-first proof: "Load failed" contains no "network" substring, so
      // the old classifier re-threw it (error banner, no reconnect). After Prong
      // A, any TypeError out of the read loop resolves as a disconnect.
      mockRejectingReader(new TypeError('Load failed'));
      const result = await reconnectToWorkflowStream('t-1');
      expect(result.disconnected).toBe(true);
      expect(result.aborted).toBe(false);
    });

    it('classifies a TypeError("The network connection was lost.") read rejection as a disconnect', async () => {
      // Forward-looking guard for the other iOS Safari string. (This literal
      // already contains "network", so the old classifier handled it too; this
      // test pins it down regardless of the substring.)
      mockRejectingReader(new TypeError('The network connection was lost.'));
      const result = await reconnectToWorkflowStream('t-1');
      expect(result.disconnected).toBe(true);
      expect(result.aborted).toBe(false);
    });
  });

  describe('report-back signal decoding', () => {
    // The backend's `pending_report_back` is a TRI-STATE wire value; the decoder
    // is the single place it's converted into an explicit domain signal so raw
    // `boolean | null | undefined` never reaches UI control flow.
    it('decodeReportBackSignal maps every wire value to its signal', () => {
      expect(decodeReportBackSignal(true)).toBe('pending');
      expect(decodeReportBackSignal(false)).toBe('idle');
      expect(decodeReportBackSignal(null)).toBe('unknown');
      expect(decodeReportBackSignal(undefined)).toBe('none');
    });

    it('shouldArmReportBack arms on pending|unknown, not on idle|none (arm↔drain asymmetry)', () => {
      // Arm on an explicit pending AND on unknown (the backend's own Redis read
      // failed — keep watching), but never on a drained `idle` or an absent `none`.
      expect(shouldArmReportBack('pending')).toBe(true);
      expect(shouldArmReportBack('unknown')).toBe(true);
      expect(shouldArmReportBack('idle')).toBe(false);
      expect(shouldArmReportBack('none')).toBe(false);
    });

    it('getReportBackStatus returns the raw report-back slice for the decoder', async () => {
      mockGet.mockResolvedValueOnce({
        data: { thread_id: 't-1', pending_report_back: null, report_back_run_id: 'rb-1' },
      });
      const res = await getReportBackStatus('t-1');
      expect(mockGet).toHaveBeenCalledWith('/api/v1/threads/t-1/status', {
        params: { fields: 'report_back' },
      });
      expect(decodeReportBackSignal(res.pending_report_back)).toBe('unknown');
      expect(res.report_back_run_id).toBe('rb-1');
    });
  });

  describe('getHandoffLiveness', () => {
    it('asks for threads, runs and steers in one request, leaving out an empty kind', async () => {
      mockGet.mockResolvedValueOnce({
        data: { liveness: [{ thread_id: 't-1' }], runs: [{ run_id: 'r-1' }], steers: [{ steer_id: 's-1' }] },
      });
      const res = await getHandoffLiveness({ threads: ['t-1'], runs: ['r-1'], steers: ['s-1'] });
      expect(mockGet).toHaveBeenCalledWith('/api/v1/threads/dispatches/liveness', { params: { ids: 't-1', runs: 'r-1', steers: 's-1' } });
      expect(res).toEqual({ liveness: [{ thread_id: 't-1' }], runs: [{ run_id: 'r-1' }], steers: [{ steer_id: 's-1' }] });

      mockGet.mockResolvedValueOnce({ data: { liveness: [] } });
      // A server from before runs and steers answers without the keys.
      expect(await getHandoffLiveness({ threads: [], runs: ['r-1'], steers: [] })).toEqual({ liveness: [], runs: [], steers: [] });
      expect(mockGet).toHaveBeenLastCalledWith('/api/v1/threads/dispatches/liveness', { params: { runs: 'r-1' } });
    });

    it('makes no request when nothing is asked', async () => {
      expect(await getHandoffLiveness({ threads: [], runs: [], steers: [] })).toEqual({ liveness: [], runs: [], steers: [] });
      expect(mockGet).not.toHaveBeenCalled();
    });

    it('reads more thread ids than the route takes in batches it does', async () => {
      const ids = Array.from({ length: 150 }, (_, i) => `t-${i}`);
      mockGet.mockImplementation((_url: string, { params }: { params: { ids: string } }) =>
        Promise.resolve({ data: { liveness: params.ids.split(',').map((thread_id) => ({ thread_id })) } }));
      const res = await getHandoffLiveness({ threads: ids, runs: [], steers: [] });
      expect(mockGet.mock.calls.map(([, { params }]) => params.ids.split(',').length)).toEqual([100, 50]);
      expect(res.liveness.map((row) => row.thread_id)).toEqual(ids);
    });

    it('answers with no rows when the body omits them', async () => {
      mockGet.mockResolvedValueOnce({ data: {} });
      expect(await getHandoffLiveness({ threads: ['t-1', 't-2'], runs: [], steers: [] })).toEqual({ liveness: [], runs: [], steers: [] });
      expect(mockGet).toHaveBeenCalledWith('/api/v1/threads/dispatches/liveness', { params: { ids: 't-1,t-2' } });
    });

    it('batches each kind to what the route takes', async () => {
      const runs = Array.from({ length: 120 }, (_, i) => `r-${i}`);
      mockGet.mockImplementation((_url: string, { params }: { params: { ids?: string; runs?: string } }) =>
        Promise.resolve({ data: { liveness: [], runs: (params.runs ?? '').split(',').filter(Boolean).map((run_id) => ({ run_id })) } }));
      const res = await getHandoffLiveness({ threads: ['t-1'], runs, steers: [] });
      expect(mockGet.mock.calls.map(([, { params }]) => [params.ids, params.runs?.split(',').length])).toEqual([['t-1', 100], [undefined, 20]]);
      expect(res.runs.map((row) => row.run_id)).toEqual(runs);
    });
  });

  describe('apiErrorDetailMessage', () => {
    it('returns the message from a structured object detail (platform 429 quota)', () => {
      const err = {
        response: {
          data: {
            detail: { message: 'Performance workspace limit reached', type: 'spec_performance', current: 2, limit: 2, remaining: 0 },
          },
        },
      };
      expect(apiErrorDetailMessage(err)).toBe('Performance workspace limit reached');
    });

    it('returns null for string, array, or absent details', () => {
      expect(apiErrorDetailMessage({ response: { data: { detail: 'plain string' } } })).toBeNull();
      expect(apiErrorDetailMessage({ response: { data: { detail: [{ loc: ['body'], msg: 'bad' }] } } })).toBeNull();
      expect(apiErrorDetailMessage({ response: { data: {} } })).toBeNull();
      expect(apiErrorDetailMessage(new Error('boom'))).toBeNull();
    });

    it('returns null when the object detail has no string message', () => {
      expect(apiErrorDetailMessage({ response: { data: { detail: { type: 'spec_max' } } } })).toBeNull();
    });
  });

  describe('formatApiErrorDetail', () => {
    it('surfaces a structured object detail message', () => {
      const err = { response: { data: { detail: { message: 'Quota exhausted', limit: 0 } } } };
      expect(formatApiErrorDetail(err)).toBe('Quota exhausted');
    });

    it('flattens FastAPI validation arrays', () => {
      const err = { response: { data: { detail: [{ loc: ['body', 'tier'], msg: 'invalid' }] } } };
      expect(formatApiErrorDetail(err)).toBe('body.tier: invalid');
    });

    it('passes through a plain string detail', () => {
      expect(formatApiErrorDetail({ response: { data: { detail: 'nope' } } })).toBe('nope');
    });

    it('falls back to err.message then a generic label', () => {
      expect(formatApiErrorDetail(new Error('network'))).toBe('network');
      expect(formatApiErrorDetail({})).toBe('Request failed');
    });
  });
});

// The composer sends the tuning it is displaying, not the raw stored override,
// because a tuning write is optimistic and not awaited. `false` and a cleared
// level are answers, so the builder has to emit them: `resolve_turn_tuning`
// reads `fast_mode if fast_mode is not None else tuning.fast_mode`, and an
// omitted key sends the turn back to the row the pending write is replacing.
describe('sendChatMessageStream — per-turn tuning is explicit', () => {
  let originalFetch: typeof global.fetch;

  beforeEach(() => {
    originalFetch = global.fetch;
    global.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      headers: new Headers(),
      body: {
        getReader: () => ({
          read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
        }),
      },
    });
  });

  afterEach(() => {
    global.fetch = originalFetch;
  });

  const send = async (effort: string | null, fast: boolean | null) => {
    await sendChatMessageStream(
      'hi', 'ws-1', 't-1',
      { onEvent: () => {}, llmModel: 'gpt-5.5', reasoningEffort: effort, fastMode: fast },
    );
    const [, opts] = (global.fetch as Mock).mock.calls[0];
    return JSON.parse(opts.body) as Record<string, unknown>;
  };

  it('sends an explicit fast_mode false rather than dropping it', async () => {
    expect(await send('low', false)).toMatchObject({ fast_mode: false, reasoning_effort: 'low' });
  });

  it('still sends fast_mode true', async () => {
    expect(await send(null, true)).toMatchObject({ fast_mode: true });
  });

  it('omits both only when the turn names neither', async () => {
    const body = await send(null, null);
    expect(body.fast_mode).toBeUndefined();
    expect(body.reasoning_effort).toBeUndefined();
  });
});

// A send names the thread's subagents setting only when the composer hands it
// one: the backend stores a named value on the thread, and an omitted key
// leaves the row as it is, which is what an unread row needs.
describe('sendChatMessageStream: the subagents setting', () => {
  let originalFetch: typeof global.fetch;

  beforeEach(() => {
    originalFetch = global.fetch;
    global.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      headers: new Headers(),
      body: {
        getReader: () => ({
          read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
        }),
      },
    });
  });

  afterEach(() => {
    global.fetch = originalFetch;
  });

  const send = async (threadId: string | null, settings?: { subagentsAllowed?: boolean }) => {
    await sendChatMessageStream(
      'hi', 'ws-1', threadId, { onEvent: () => {}, threadSettings: settings },
    );
    const [url, opts] = (global.fetch as Mock).mock.calls[0];
    return { url: url as string, body: JSON.parse(opts.body) as Record<string, unknown> };
  };

  it('sends an explicit false', async () => {
    expect((await send('t-1', { subagentsAllowed: false })).body).toMatchObject({ subagents_allowed: false });
  });

  it('sends it on the send that creates the thread', async () => {
    const { url, body } = await send(null, { subagentsAllowed: true });
    expect(url).toMatch(/\/threads\/messages$/);
    expect(body).toMatchObject({ subagents_allowed: true });
  });

  it('omits it when the composer names no value', async () => {
    expect('subagents_allowed' in (await send('t-1', {})).body).toBe(false);
    (global.fetch as Mock).mockClear();
    expect('subagents_allowed' in (await send('t-1')).body).toBe(false);
  });
});

// A send into a turn the view shows running may only steer it: with none
// running the server refuses it as `not_running` rather than opening a turn
// on a connection that reads only the acceptance.
describe('sendChatMessageStream: steer_only', () => {
  let originalFetch: typeof global.fetch;

  beforeEach(() => {
    originalFetch = global.fetch;
    global.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      headers: new Headers(),
      body: {
        getReader: () => ({
          read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
        }),
      },
    });
  });

  afterEach(() => {
    global.fetch = originalFetch;
  });

  const send = async (steerOnly?: boolean) => {
    await sendChatMessageStream(
      'hi', 'ws-1', 't-1', { onEvent: () => {}, requestKey: 'rk-1', ...(steerOnly === undefined ? {} : { steerOnly }) },
    );
    const [, opts] = (global.fetch as Mock).mock.calls[0];
    return JSON.parse(opts.body) as Record<string, unknown>;
  };

  it('sends steer_only with the request key on a steer', async () => {
    expect(await send(true)).toMatchObject({ steer_only: true, request_key: 'rk-1' });
  });

  it('omits it on a plain send', async () => {
    expect('steer_only' in (await send())).toBe(false);
    (global.fetch as Mock).mockClear();
    expect('steer_only' in (await send(false))).toBe(false);
  });
});

describe('sendChatMessageStream: device', () => {
  let originalFetch: typeof global.fetch;

  beforeEach(() => {
    originalFetch = global.fetch;
    global.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      headers: new Headers(),
      body: {
        getReader: () => ({
          read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
        }),
      },
    });
  });

  afterEach(() => {
    global.fetch = originalFetch;
  });

  const send = async (device?: 'phone' | 'desktop') => {
    await sendChatMessageStream('hi', 'ws-1', 't-1', { onEvent: () => {}, platform: 'web', device });
    const [, opts] = (global.fetch as Mock).mock.calls[0];
    return JSON.parse(opts.body) as Record<string, unknown>;
  };

  it('names the device beside the surface', async () => {
    expect(await send('phone')).toMatchObject({ platform: 'web', device: 'phone' });
  });

  it('sends none when the caller names none', async () => {
    expect('device' in (await send())).toBe(false);
  });
});

// A paged replay names its page in the query string, and an unpaged one sends
// none, which the backend reads as the whole thread. The signal is what lets a
// reload or thread switch drop an older page still on its way.
describe('replayThreadHistory: the page request', () => {
  let originalFetch: typeof global.fetch;

  beforeEach(() => {
    originalFetch = global.fetch;
    global.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      headers: new Headers(),
      body: {
        getReader: () => ({
          read: vi.fn().mockResolvedValue({ done: true, value: undefined }),
        }),
      },
    });
  });

  afterEach(() => {
    global.fetch = originalFetch;
  });

  const PAGE = { limit: 20, maxBytes: 3_000_000, minTurns: 5 };

  const requested = () => {
    const [url, opts] = (global.fetch as Mock).mock.calls[0];
    return { url: new URL(url as string), opts: opts as RequestInit };
  };

  it('asks for the whole thread when no page is named', async () => {
    await replayThreadHistory('t-1');
    const { url } = requested();
    expect(url.pathname).toBe('/api/v1/threads/t-1/messages/replay');
    expect(url.search).toBe('?defer_tasks=true');
  });

  it('asks for the newest turns a page budget allows', async () => {
    await replayThreadHistory('t-1', () => {}, { page: PAGE });
    const { url } = requested();
    expect(url.searchParams.get('limit')).toBe('20');
    expect(url.searchParams.get('max_bytes')).toBe('3000000');
    expect(url.searchParams.get('min_turns')).toBe('5');
    expect(url.searchParams.has('before_turn')).toBe(false);
  });

  it('asks for the page before a turn with the budget and before_turn', async () => {
    await replayThreadHistory('t-1', () => {}, { page: PAGE, beforeTurn: 75 });
    const { url } = requested();
    expect(url.searchParams.get('limit')).toBe('20');
    expect(url.searchParams.get('before_turn')).toBe('75');
  });

  it('sends before_turn 0 rather than dropping it as falsy', async () => {
    await replayThreadHistory('t-1', () => {}, { beforeTurn: 0 });
    const { url } = requested();
    expect(url.searchParams.get('before_turn')).toBe('0');
    expect(url.searchParams.has('limit')).toBe(false);
  });

  it('passes the abort signal through to the fetch', async () => {
    const controller = new AbortController();
    await replayThreadHistory('t-1', () => {}, { page: PAGE, beforeTurn: 40, signal: controller.signal });
    expect(requested().opts.signal).toBe(controller.signal);
  });

  it('reports an abort as aborted rather than throwing', async () => {
    const abort = Object.assign(new Error('The operation was aborted.'), { name: 'AbortError' });
    global.fetch = vi.fn().mockRejectedValue(abort) as unknown as typeof fetch;
    const controller = new AbortController();
    controller.abort();
    await expect(
      replayThreadHistory('t-1', () => {}, { page: PAGE, beforeTurn: 40, signal: controller.signal }),
    ).resolves.toMatchObject({ aborted: true, disconnected: false });
  });
});
