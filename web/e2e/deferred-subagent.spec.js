/**
 * A finished subagent's transcript stays out of the thread's history until its
 * row is opened, and is read back whole across the pages its runs sit on.
 */
import { mockAPI, test, expect } from './fixtures.js';
import { sseEvents } from './helpers/mockResponses.js';
import { TH, chatViewOverrides } from './helpers/chatScenario.js';

const TURNS = 20;
const TASK = 'filing';
const AGENT = `task:${TASK}`;
const NAME = 'Review the filings';
// The turns that launched the task and resumed it, an older page apart.
const RUNS = { 12: 'First pass: margins held.', 18: 'Second pass: mix improved.' };

/** What the frames route answers for a turn, as the replay would have sent it. */
const frames = (turn) => [
  ['user_message', { role: 'user', content: `Instruction for turn ${turn}` }],
  ['message_chunk', { role: 'assistant', content_type: 'text', content: RUNS[turn] }],
].map(([event, data]) => ({ event, data: { agent: AGENT, turn_index: turn, response_id: `r${turn}`, ...data } }));

function turnEvents(turn) {
  const events = [sseEvents.userMessage(`Question ${turn}`, turn)];
  if (RUNS[turn]) {
    const id = `toolu_${turn}`;
    const args = { description: NAME, prompt: NAME, ...(turn === 12 ? {} : { task_id: TASK }) };
    events.push(
      sseEvents.toolCalls([{ name: 'Task', args, id }], turn),
      { event: 'artifact', data: { thread_id: TH, turn_index: turn, artifact_type: 'task', tool_call_id: id, payload: {
        task_id: TASK, action: turn === 12 ? 'init' : 'resume', description: NAME, type: 'research', status: 'completed',
        started_ms: turn * 1000, finished_ms: turn * 1000 + 500, projected_run_started_ms: turn * 1000, run_id: `task-run-${turn}`,
      } } },
      { event: 'task_frames_omitted', data: {
        agent: AGENT, thread_id: TH, turn_index: turn, response_id: `r${turn}`, frame_count: 2, tool_call_count: 0, closing_text: RUNS[turn],
      } },
    );
  }
  events.push(sseEvents.messageChunk(`Reply ${turn} ends here.`, 'text', turn), sseEvents.finishStop(turn));
  return events.map((e) => ({ ...e, data: { turn_index: turn, ...e.data } }));
}

test('a finished subagent is read when opened, after a refused read is retried', async ({ page }) => {
  const reads = [];
  await mockAPI(page, chatViewOverrides({
    threadStatus: { can_reconnect: false, status: 'completed', latest_turn_index: TURNS - 1 },
  }));
  await page.route(`**/api/v1/threads/${TH}/messages/replay*`, (route) => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.get('defer_tasks')).toBe('true');
    const end = Number(params.get('before_turn') ?? TURNS);
    const first = Math.max(0, end - Number(params.get('limit')));
    const events = [{ event: 'history_page', data: { first_turn_index: first, has_more: first > 0 } }];
    for (let turn = first; turn < end; turn++) events.push(...turnEvents(turn));
    events.push(sseEvents.replayDone());
    return route.fulfill({
      headers: { 'Content-Type': 'text/event-stream', 'Access-Control-Allow-Origin': '*' },
      body: events.map((e, i) => `id: ${i + 1}\nevent: ${e.event}\ndata: ${JSON.stringify(e.data)}\n\n`).join(''),
    });
  });
  let answered = false;
  await page.route(`**/api/v1/threads/${TH}/tasks/${TASK}/frames*`, (route) => {
    const turns = new URL(route.request().url()).searchParams.getAll('turn').map(Number);
    reads.push(turns);
    // A server that could not rebuild the turn answers without its frames.
    return route.fulfill({
      headers: { 'Access-Control-Allow-Origin': '*' },
      json: { task_id: TASK, turns: turns.map((turn) => ({ turn_index: turn, items: answered ? frames(turn) : [] })) },
    });
  });
  await page.goto(`/chat/t/${TH}`);
  // A cold page on a slow runner, and every history page after it.
  await expect(page.getByText('Reply 0 ends here.', { exact: true })).toHaveCount(1, { timeout: 15_000 });
  expect(reads).toEqual([]);

  await page.getByRole('button', { name: new RegExp(NAME) }).last().click();
  const failed = page.getByRole('alert').filter({ hasText: 'Retry' });
  await expect(failed).toBeVisible();
  answered = true;
  await failed.getByRole('button', { name: 'Retry' }).click();
  for (const turn of [12, 18]) {
    await expect(page.getByText(`Instruction for turn ${turn}`, { exact: true })).toHaveCount(1);
  }
  await expect(failed).toHaveCount(0);
  expect(new Set(reads.at(-1))).toEqual(new Set([12, 18]));
});
