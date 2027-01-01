/**
 * A shared workspace with group chats, a shared drive and a knowledge base,
 * under names long enough, and in both languages, to push a layout around.
 */
import { defaultResponses, sampleThread, sampleWorkspace } from './mockResponses.js';

export const WS_ID = 'a0000005-0000-4000-8000-000000000050';
const NOW = '2026-12-29T08:00:00Z';
const LONG = 'Q4 半导体供应链深度研究 final version for the investment committee';

const usage = { bytes: 2e9, entries: 212, max_bytes: 1e10, pool_bytes: null, max_entries: 10000, max_file_bytes: 5e7 };
const space = (id, kind, name, purpose = 'files') => ({
  id, kind, name, folder: id, created_at: NOW, usage, change_seq: 1, trash_days: 30,
  manager: true, purpose, can_publish: purpose === 'knowledge', team_id: null,
});
const person = { kind: 'person', user_id: 'u2', user_name: 'Bo Bell', yours: false, agent: null, via: 'web', thread_id: null, thread_title: null };
const file = (name, i, kind = 'file') => ({
  id: `e${i}`, path: name, name, kind, size: kind === 'file' ? 48211 * i : null, sha256: null, content_type: null, is_text: true,
  version: 1, created_at: NOW, modified_at: NOW, modified_by: person, deleted_at: null, memo: null, undo_until: null,
});
const published = (i, title) => ({
  root_entry_id: `k${i}`, path: title, kind: 'file', memo: false, title,
  summary: 'Where capacity is tight, who has pricing power, and what would change our view of it before the spring.',
  publisher_id: 'u2', publisher_name: 'Bo Bell', yours: false, may_change: true, seq: 2,
  published_at: NOW, first_published_at: NOW, source: null, source_changed: null,
});
const groupChat = (i, title, bot_count) => ({
  ...sampleThread({ thread_id: `c0000005-0000-4000-8000-00000000000${i}`, workspace_id: WS_ID, title }),
  group_chat: true,
  bot_count,
  last_post: { author_kind: 'bot', author_name: 'Max', mine: false, text: `整理好了，见附件。${LONG}, with the twenty five peers we looked at.`, created_at: NOW },
});

const workspace = sampleWorkspace({ workspace_id: WS_ID, name: 'Competitor research 竞品研究' });
const FEATURES = ['bots', 'shared_workspaces', 'bots_in_shared_workspaces', 'group_chats', 'drive', 'knowledge', 'knowledge_base', 'workspace_bots', 'team_drive'];
const json = (route, body) => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });

/** The routes for `mockAPI`, with what the knowledge base holds. */
export function sharedSpaces({ locale = 'en-US', knowledge = [published(1, LONG), published(2, '研究流程规范')] } = {}) {
  return {
    'GET /users/me': { ...defaultResponses['GET /users/me'], organization: { id: 'org', name: 'Northwind' } },
    'GET /users/me/preferences': { ...defaultResponses['GET /users/me/preferences'], locale },
    'GET /features': { features: FEATURES.map((key) => ({ key, label: key, description: '', enabled: true, gate: 'none', min_tier: null })) },
    'GET /shared-workspaces': {
      workspaces: [{
        workspace,
        shared: { role: 'manager', can_manage: true, everyone: true, created_by: null, sharing: 'members', can_share_out: true, can_change_links: true, member_bots: true, member_count: 12 },
      }],
      can_create: true,
    },
    'GET /workspaces/*': workspace,
    'GET /bots': { bots: [] },
    'GET /threads': (route) => {
      const threads = new URL(route.request().url()).searchParams.get('group_chats') === 'true'
        ? [groupChat(1, LONG, 12), groupChat(2, '周会', 0), groupChat(3, 'Earnings week', 3)]
        : [];
      return json(route, { threads, total: threads.length });
    },
    'GET /drive/spaces': { spaces: [space('personal', 'personal', null), space('org', 'org', 'Northwind'), space('kb', 'org', 'Northwind', 'knowledge')] },
    'GET /drive/*/entries': { entries: [file('Competitor research', 1, 'folder'), file(`${LONG}.md`, 2), file('Pricing model.xlsx', 3)] },
    'GET /drive/*/links': { links: {} },
    'GET /drive/*/comment-counts': { entries: {} },
    'GET /drive/*/changes': { entries: [], changes: [], next_cursor: 1, next: 1, cursor: 1 },
    'GET /knowledge/*/entries': { entries: knowledge, next_cursor: null },
    'GET /knowledge/published-as': { knowledge_bases: [] },
  };
}
