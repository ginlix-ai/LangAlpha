/**
 * The calls to a workspace bot, where layout decides: the list opens at its
 * newest call, an older page joins on above without moving what is being
 * read, and a call's link lands on its message in the group chat, whose list
 * then follows new messages only where the message is at its bottom.
 */
import { expect, mockAPI, test } from './fixtures.js';
import { sampleWorkspace } from './helpers/mockResponses.js';

const WS = 'a0000001-0000-4000-8000-000000000001';
const CHAT = 'c0000001-0000-4000-8000-000000000001';
const WORK = 'd0000001-0000-4000-8000-000000000001';
const TOTAL = 45;
const PAGE = 15;

const at = (n, seconds = 0) => new Date(Date.UTC(2026, 11, 1, 9, 0, seconds) + n * 3_600_000).toISOString();
const callId = (n) => `p-${String(n).padStart(3, '0')}`;
const people = [{ user_id: 'u-bo', name: 'Bo Bell' }, { user_id: 'local-dev-user', name: 'Test User' }, { user_id: 'u-cy', name: 'Cy Cole' }];

/** The call numbered `n`, 1 the oldest. */
function call(n) {
  const newest = TOTAL - n;
  const status = ['running', 'queued', 'failed', 'dropped'][newest] ?? 'answered';
  const outside = n % 5 === 0;
  return {
    post_id: callId(n), number: n * 2, created_at: at(n),
    chat: {
      thread_id: CHAT, title: outside ? 'Desk stand-up' : 'Month end', handle: null,
      workspace_id: outside ? 'ws-desk' : WS, workspace_name: outside ? 'Desk' : 'Acme Research',
    },
    caller: people[n % 3], text: `Question ${n}: how did margins move last quarter?`, parent_post_id: null, outside, status,
    answers: status === 'answered' ? [{ post_id: `a-${n}`, number: n * 2 + 1, created_at: at(n, 40), text: `Answer ${n}: **up 2.1 points**, mostly mix.\n\n- Data centre carried it\n- Gaming was flat` }] : [],
    conversation_id: status === 'queued' || status === 'dropped' ? null : WORK,
  };
}

const shared = {
  role: 'member', can_manage: false, everyone: false, created_by: null, can_share_out: false, can_change_links: false, member_bots: true,
};
const sage = {
  bot_id: 'b-sage', thread_id: null, thread_workspace_id: null, name: 'Sage', handle: 'sage', description: 'Answers on margins',
  reach: 'workspace', workspace_id: WS, conversation: null, created_at: at(0), updated_at: at(0),
  settings: { avatar: { kind: 'character', kit: 'standard', shape: 'pebble', eyes: 'dots', hue: 'ochre', accessory: 'sprout', face: true } },
  shared: { workspace_id: WS, workspace_name: 'Acme Research', may_edit: false },
};
const workspace = sampleWorkspace({ workspace_id: WS, name: 'Acme Research' });

function json(route, body) {
  return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });
}

/** Newest first, from `before`, as the server pages both feeds. */
function page(route, of, key, moreKey) {
  const before = new URL(route.request().url()).searchParams.get('before');
  const top = before ? Number(before.replace(/\D/g, '')) - 1 : TOTAL;
  const from = Math.max(1, top - PAGE + 1);
  const items = Array.from({ length: top - from + 1 }, (_, i) => of(top - i));
  return { items, more: from > 1, [key]: items, [moreKey]: from > 1 ? `c${from}` : null };
}

test.beforeEach(async ({ page: tab }) => {
  await mockAPI(tab, {
    'GET /users/me': {
      user_id: 'local-dev-user', name: 'Test User', email: 'test@test.com', onboarding_completed: true, has_api_key: true, has_oauth_token: false,
      organization: { id: 'org-1', name: 'Acme', suspended: false, teams: [] },
    },
    'GET /features': { features: ['bots', 'shared_workspaces', 'workspace_bots'].map((key) => ({ key, enabled: true })) },
    'GET /bots': { bots: [sage] },
    'GET /shared-workspaces': { workspaces: [{ workspace, shared }], can_create: false },
    [`GET /shared-workspaces/${WS}/bots`]: { member_bots: true, bots: [] },
    [`GET /workspaces/${WS}/members`]: { workspace_id: WS, name: 'Acme Research', members: people.map((p) => ({ ...p, email: null, avatar_url: null, role: 'member' })), you: { role: 'member' } },
    'GET /workspaces': { workspaces: [workspace], total: 1, limit: 20, offset: 0 },
    [`GET /workspaces/${WS}`]: workspace,
    'GET /workspace-bots/b-sage/calls': (route) => {
      const { calls, next_cursor } = page(route, call, 'calls', 'next_cursor');
      return json(route, { calls, next_cursor });
    },
    [`GET /threads/${CHAT}`]: { thread_id: CHAT, workspace_id: WS, title: 'Month end', group_chat: true, created_at: at(0), updated_at: at(TOTAL) },
    [`GET /threads/${CHAT}/post-calls`]: { calls: [] },
    [`GET /threads/${CHAT}/posts`]: (route) => {
      const { items, more } = page(route, (n) => ({
        post_id: callId(n), thread_id: CHAT, author: { kind: 'member', ...people[n % 3] }, text: `Question ${n}`, to_bots: [], created_at: at(n), seq: n,
      }), 'posts', 'next');
      return json(route, { posts: items.reverse(), has_more: more });
    },
  });
});

const row = (tab, id) => tab.locator(`[data-post-id="${id}"]`);

test('opens at the newest call and joins older ones on above without a jump', async ({ page: tab }) => {
  await tab.goto('/chat/bots/b-sage/calls');
  const list = tab.locator('[data-calls-scroll]');
  await expect(row(tab, callId(TOTAL))).toBeInViewport();
  await expect.poll(() => list.evaluate((el) => Math.round(el.scrollHeight - el.scrollTop - el.clientHeight))).toBeLessThanOrEqual(1);
  await expect(row(tab, callId(TOTAL - PAGE))).toHaveCount(0);

  // What is read stays where it is while the page over it is joined on.
  const edge = row(tab, callId(TOTAL - PAGE + 1));
  await list.evaluate((el) => { el.scrollTop = 200; });
  const before = await edge.evaluate((el) => el.getBoundingClientRect().top);
  await expect(row(tab, callId(TOTAL - PAGE))).toHaveCount(1);
  const after = await edge.evaluate((el) => el.getBoundingClientRect().top);
  expect(Math.abs(after - before)).toBeLessThanOrEqual(2);
});

test("a call's link lands on its message in the group chat, though it is pages back", async ({ page: tab }) => {
  await tab.goto(`/chat/t/${CHAT}?post=${callId(4)}`);
  await expect(row(tab, callId(4))).toBeInViewport({ timeout: 10_000 });
});

test('a link to the first message of its page lands on it, though the page before it joins on above', async ({ page: tab }) => {
  const first = callId(TOTAL - 2 * PAGE + 1);
  await tab.goto(`/chat/t/${CHAT}?post=${first}`);
  await expect(row(tab, callId(1))).toHaveCount(1, { timeout: 10_000 });
  await expect(row(tab, first)).toBeInViewport();
});

/** Holds the user feed, then sends the chat a new message on it. */
async function feedOf(tab) {
  let send;
  const asked = new Promise((resolve) => { send = resolve; });
  let sent = false;
  await tab.route('**/api/v1/users/me/thread-events*', async (route) => {
    await asked;
    // A connection after the one that carried it has nothing more to say.
    if (sent) return;
    sent = true;
    const frame = (event, data) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    await route.fulfill({
      status: 200, contentType: 'text/event-stream', headers: { 'access-control-allow-origin': '*' },
      body: frame('snapshot', { as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] })
        + frame('thread_lifecycle', {
          type: 'thread_post', thread_id: CHAT, workspace_id: WS,
          post: {
            post_id: 'p-new', thread_id: CHAT, author: { kind: 'member', ...people[0] }, to_bots: [], created_at: at(TOTAL + 1), seq: TOTAL + 1,
            text: Array.from({ length: 12 }, (_, i) => `Line ${i} of what came next`).join('\n\n'),
          },
        }),
    });
  });
  return () => send();
}

const fromBottom = (tab) => tab.locator('[data-posts-scroll]').evaluate((el) => Math.round(el.scrollHeight - el.scrollTop - el.clientHeight));

test('a chat opened at its newest message still follows the next one', async ({ page: tab }) => {
  const say = await feedOf(tab);
  await tab.goto(`/chat/t/${CHAT}?post=${callId(TOTAL)}`);
  await expect(tab.locator('[data-post-flash]')).toHaveCount(1);
  expect(await fromBottom(tab)).toBeLessThanOrEqual(1);
  say();
  await expect(row(tab, 'p-new')).toBeInViewport();
  await expect.poll(() => fromBottom(tab)).toBeLessThanOrEqual(1);
});

test('a chat opened at a message pages back stays there as the next one comes', async ({ page: tab }) => {
  const say = await feedOf(tab);
  await tab.goto(`/chat/t/${CHAT}?post=${callId(4)}`);
  await expect(row(tab, callId(4))).toBeInViewport({ timeout: 10_000 });
  say();
  await expect(row(tab, 'p-new')).toHaveCount(1);
  await expect(row(tab, callId(4))).toBeInViewport();
  await expect(tab.locator('.jump-to-latest-pill__count')).toHaveText('1');
});
