// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { queryKeys } from '../queryKeys';

describe('queryKeys', () => {
  // --- oauth ---
  describe('oauth', () => {
    it('status(key) extends the oauth base key', () => {
      expect(queryKeys.oauth.status('codex')).toEqual(['oauth', 'codex']);
      expect(queryKeys.oauth.status('claude')).toEqual(['oauth', 'claude']);
    });
  });

  // --- workspaces ---
  describe('workspaces', () => {
    it('list(params) appends params to lists()', () => {
      const params = { limit: 10, offset: 0 };
      expect(queryKeys.workspaces.list(params)).toEqual(['workspaces', 'list', params]);
    });

    it('detail(id) contains the workspace id', () => {
      expect(queryKeys.workspaces.detail('ws-123')).toEqual(['workspaces', 'detail', 'ws-123']);
    });
  });

  // --- threads ---
  describe('threads', () => {
    it('byWorkspace(wsId) contains the workspace id', () => {
      expect(queryKeys.threads.byWorkspace('ws-1')).toEqual(['threads', 'workspace', 'ws-1']);
    });

    it('detail(threadId) contains the thread id', () => {
      expect(queryKeys.threads.detail('t-42')).toEqual(['threads', 'detail', 't-42']);
    });
  });

  // --- workspaceFiles ---
  describe('workspaceFiles', () => {
    it('byWs(wsId, opts) contains workspace id and options', () => {
      const opts = { path: 'results' };
      expect(queryKeys.workspaceFiles.byWs('ws-5', opts)).toEqual(['workspaceFiles', 'ws-5', opts]);
    });
  });

  // --- hierarchy / prefix invalidation ---
  describe('hierarchy', () => {
    it.each([['user', queryKeys.user], ['workspaces', queryKeys.workspaces]])('no two %s entries share a key', (_name, group) => {
      const keys = Object.values(group).map((key) => JSON.stringify(typeof key === 'function' ? (key as (arg: unknown) => unknown)('x') : key));
      expect(new Set(keys).size).toBe(keys.length);
    });

    it('user sub-keys all start with the user.all prefix', () => {
      const prefix = queryKeys.user.all;
      expect(queryKeys.user.me().slice(0, prefix.length)).toEqual(prefix);
      expect(queryKeys.user.preferences().slice(0, prefix.length)).toEqual(prefix);
      expect(queryKeys.user.apiKeys().slice(0, prefix.length)).toEqual(prefix);
    });

    it('workspaces sub-keys all start with the workspaces.all prefix', () => {
      const prefix = queryKeys.workspaces.all;
      expect(queryKeys.workspaces.lists().slice(0, prefix.length)).toEqual(prefix);
      expect(queryKeys.workspaces.list({}).slice(0, prefix.length)).toEqual(prefix);
      expect(queryKeys.workspaces.detail('x').slice(0, prefix.length)).toEqual(prefix);
      expect(queryKeys.workspaces.home().slice(0, prefix.length)).toEqual(prefix);
    });
  });
});
