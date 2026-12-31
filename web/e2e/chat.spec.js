/**
 * E2E tests for the ChatAgent page (/chat).
 *
 * Covers: WorkspaceGallery, ThreadGallery, ChatView (SSE streaming),
 * error handling, message editing, and file panel.
 */
import {
  configureSSE,
  releaseSSE,
  resetMockServer,
  mockAPI,
  test,
  expect,
} from './fixtures.js';
import {
  sampleWorkspace,
  sampleThread,
  sseEvents,
} from './helpers/mockResponses.js';
import { loadFixture } from './helpers/loadFixture.js';
import { chatViewOverrides as sharedChatViewOverrides } from './helpers/chatScenario.js';

// -- Shared helpers --

const ws1 = sampleWorkspace();
const ws2 = sampleWorkspace({
  workspace_id: 'a0000002-0000-4000-8000-000000000002',
  name: 'Alpha Research',
  description: 'Second workspace',
});
const th1 = sampleThread();
const th2 = sampleThread({
  thread_id: 'b0000002-0000-4000-8000-000000000002',
  workspace_id: 'a0000001-0000-4000-8000-000000000001',
  title: 'Second thread',
});

/** Standard overrides that make the workspace gallery show ws1 + ws2. */
function workspaceOverrides() {
  return {
    'GET /workspaces': { workspaces: [ws1, ws2], total: 2, limit: 20, offset: 0 },
  };
}

/** Overrides that populate a thread list for a0000001-0000-4000-8000-000000000001. */
function threadOverrides() {
  return {
    ...workspaceOverrides(),
    'GET /workspaces/a0000001-0000-4000-8000-000000000001': ws1,
    'GET /threads': { threads: [th1, th2], total: 2 },
  };
}

/** Overrides for the chat view with a specific thread. */
function chatViewOverrides() {
  return sharedChatViewOverrides({ workspaces: [ws1, ws2], threads: [th1, th2] });
}

/**
 * Gallery card for a workspace, scoped by test id: the sidebar renders the
 * same workspace names, so a bare getByText(name) is ambiguous and races the
 * gallery's lazy chunk (matching the nav row instead of the card).
 */
function workspaceCard(page, name) {
  return page.getByTestId('workspace-card').filter({ has: page.getByText(name, { exact: true }) });
}

/** Configure replay SSE to return replay_done immediately (empty history). */
async function configureEmptyReplay() {
  await configureSSE({
    method: 'GET',
    path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
    events: [sseEvents.replayDone()],
    delay: 10,
  });
}

// ================================================================
// Workspace Gallery (/chat)
// ================================================================

test.describe('Workspace Gallery', () => {
  test.beforeEach(async () => {
    await resetMockServer();
  });

  test('workspace cards render with names', async ({ page }) => {
    await mockAPI(page, workspaceOverrides());
    await page.goto('/chat');

    // Both workspace names should appear
    await expect(workspaceCard(page, 'Research')).toBeVisible({ timeout: 10000 });
    await expect(workspaceCard(page, 'Alpha Research')).toBeVisible();
  });

  test('empty state shows create prompt', async ({ page }) => {
    // Fail the Home POST too, so no workspace exists at all
    await mockAPI(page, {
      'GET /workspaces': { workspaces: [], total: 0, limit: 20, offset: 0 },
      'POST /workspaces/home': (route) =>
        route.fulfill({ status: 500, contentType: 'application/json', body: '{"detail":"error"}' }),
    });
    await page.goto('/chat');

    // The empty state shows a "Create Workspace" button
    await expect(page.locator('button', { hasText: 'Create Workspace' })).toBeVisible({ timeout: 10000 });
  });

  test('search loads matches beyond the first hundred workspaces', async ({ page }) => {
    const rows = Array.from({ length: 101 }, (_, index) => ({
      workspace_id: `a000${String(index).padStart(4, '0')}-0000-4000-8000-000000000000`,
      name: index === 100 ? 'Needle Research' : `Workspace ${index}`,
      status: 'stopped',
      is_home: false,
      config: {},
      created_at: '2025-01-01T00:00:00Z',
      updated_at: '2025-01-01T00:00:00Z',
    }));
    await mockAPI(page, {
      'GET /workspaces': (route) => {
        const url = new URL(route.request().url());
        const limit = Number(url.searchParams.get('limit') || 20);
        const offset = Number(url.searchParams.get('offset') || 0);
        const pageRows = rows.slice(offset, offset + limit);
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({
            workspaces: pageRows,
            total: rows.length,
            limit,
            offset,
          }),
        });
      },
    });

    await page.goto('/chat');
    await page.getByPlaceholder('Search workspaces...').fill('Needle');

    // Scoped to the card: the sidebar tree lists the same name.
    await expect(workspaceCard(page, 'Needle Research')).toBeVisible({
      timeout: 10000,
    });
  });

  test('create workspace via dialog', async ({ page }) => {
    await mockAPI(page, {
      ...workspaceOverrides(),
      'POST /workspaces': (route) => {
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(sampleWorkspace({ workspace_id: 'a0000003-0000-4000-8000-000000000003', name: 'New Project' })),
        });
      },
    });
    await page.goto('/chat');

    // Wait for gallery to load
    await expect(workspaceCard(page, 'Research')).toBeVisible({ timeout: 10000 });

    // The gallery header's button: the sidebar's workspace section has its own
    // "New workspace" action, rendered once the workspace list loads.
    await page.locator('header').getByRole('button', { name: 'New workspace' }).click();

    // Modal should appear
    const dialog = page.getByRole('dialog', { name: 'Create New Workspace' });
    await expect(dialog).toBeVisible();

    // Fill in the name and submit
    await dialog.getByRole('textbox').first().fill('New Project');
    await dialog.getByRole('button', { name: 'Create', exact: true }).click();

    // With no files queued there is no progress phase: the modal closes and
    // the new workspace opens.
    await expect(page).toHaveURL(/\/chat\/a0000003-0000-4000-8000-000000000003/, { timeout: 10000 });
    await expect(dialog).toHaveCount(0);
  });

  test('delete workspace removes card', async ({ page }) => {
    // Use a dynamic mock: after DELETE is called, GET /workspaces returns without a0000001-0000-4000-8000-000000000001
    let wsDeleted = false;
    await mockAPI(page, {
      'GET /workspaces': (route) => {
        const data = wsDeleted
          ? { workspaces: [ws2], total: 1, limit: 20, offset: 0 }
          : { workspaces: [ws1, ws2], total: 2, limit: 20, offset: 0 };
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(data),
        });
      },
      'DELETE /workspaces/a0000001-0000-4000-8000-000000000001': (route) => {
        wsDeleted = true;
        return route.fulfill({ status: 200, contentType: 'application/json', body: '{}' });
      },
    });
    await page.goto('/chat');

    // Wait for card to appear
    const researchCard = workspaceCard(page, 'Research');
    await expect(researchCard).toBeVisible({ timeout: 10000 });

    // Hover on the workspace card to reveal the 3-dot menu
    await researchCard.hover();

    // Click the 3-dot menu button (MoreHorizontal icon, the card's only button)
    await researchCard.locator('button:has(svg)').first().click();

    // Click Delete in the dropdown (Radix renders menu items as role="menuitem")
    await page.getByRole('menuitem', { name: 'Delete' }).click();

    // Confirm deletion in the modal
    await expect(page.locator('h2', { hasText: 'Delete Workspace' })).toBeVisible();
    await page.getByRole('button', { name: 'Delete' }).click();

    // The Research card should disappear (refetch returns without a0000001-0000-4000-8000-000000000001)
    await expect(researchCard).not.toBeVisible({ timeout: 10000 });
  });

  test('click workspace navigates to thread gallery', async ({ page }) => {
    await mockAPI(page, {
      ...threadOverrides(),
    });
    await page.goto('/chat');

    // Wait for Research card
    const researchCard = workspaceCard(page, 'Research');
    await expect(researchCard).toBeVisible({ timeout: 10000 });

    // Click the workspace card
    await researchCard.click();

    // Should navigate to thread gallery - workspace name appears as header
    await expect(page.locator('h1', { hasText: 'Research' })).toBeVisible({ timeout: 10000 });
  });
});

// ================================================================
// Thread Gallery (/chat/:wsId)
// ================================================================

test.describe('Thread Gallery', () => {
  test.beforeEach(async () => {
    await resetMockServer();
  });

  test('thread list renders', async ({ page }) => {
    await mockAPI(page, {
      ...threadOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: [] },
    });

    await page.goto('/chat/a0000001-0000-4000-8000-000000000001');

    // Thread titles should be visible
    await expect(page.getByRole('heading', { name: 'Test conversation', exact: true })).toBeVisible({ timeout: 10000 });
    await expect(page.getByRole('heading', { name: 'Second thread', exact: true })).toBeVisible();
  });

  test('click thread navigates to chat', async ({ page }) => {
    await mockAPI(page, {
      ...threadOverrides(),
      ...chatViewOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: [] },
    });
    await configureEmptyReplay();

    await page.goto('/chat/a0000001-0000-4000-8000-000000000001');

    // Click on first thread
    const threadCard = page.getByRole('heading', { name: 'Test conversation', exact: true });
    await expect(threadCard).toBeVisible({ timeout: 10000 });
    await threadCard.click();

    // The gallery keeps its own composer, same component and label, through
    // its exit animation, and the chat view's can mount on either side of the
    // exit's end. So the chat view is known by its URL, by the gallery's other
    // card being gone, and by its composer being the one left.
    await expect(page).toHaveURL(/\/chat\/t\/b0000001-0000-4000-8000-000000000001$/, { timeout: 10000 });
    await expect(page.getByRole('heading', { name: 'Second thread', exact: true })).toHaveCount(0, { timeout: 10000 });
    const composer = page.getByRole('textbox', { name: 'Message to the agent' });
    await expect(composer).toHaveCount(1, { timeout: 10000 });
    await expect(composer).toBeVisible();
  });

  test('delete thread removes from list', async ({ page }) => {
    // Dynamic mock: the gallery refetches the list after a delete, so the mock
    // must stop returning the deleted thread once DELETE has been called.
    let thDeleted = false;
    await mockAPI(page, {
      ...threadOverrides(),
      'GET /threads': (route) => route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify(thDeleted ? { threads: [th2], total: 1 } : { threads: [th1, th2], total: 2 }),
      }),
      'DELETE /threads/b0000001-0000-4000-8000-000000000001': (route) => {
        thDeleted = true;
        return route.fulfill({ status: 200, contentType: 'application/json', body: '{"success": true}' });
      },
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: [] },
    });

    await page.goto('/chat/a0000001-0000-4000-8000-000000000001');

    // Wait for thread to appear
    const threadTitle = page.getByRole('heading', { name: 'Test conversation', exact: true });
    await expect(threadTitle).toBeVisible({ timeout: 10000 });

    // Hover on the thread card to reveal the delete button
    const threadRow = threadTitle.locator('xpath=ancestor::div[contains(@class, "group")]').first();
    await threadRow.hover();

    // Click delete button (title="Delete thread")
    await threadRow.locator('button[title="Delete thread"]').click();

    // Confirm in the delete modal
    await expect(page.locator('h2', { hasText: 'Delete Thread' })).toBeVisible();
    // Click the destructive Delete button inside the modal (last one)
    const modal = page.locator('div.fixed');
    await modal.locator('button', { hasText: 'Delete' }).last().click();

    // Thread should be removed (only "Second thread" remains)
    await expect(threadTitle).not.toBeVisible({ timeout: 10000 });
    await expect(page.getByRole('heading', { name: 'Second thread', exact: true })).toBeVisible();
  });
});

// ================================================================
// Chat View -- SSE Streaming (/chat/t/:tid)
// ================================================================

test.describe('Chat View -- SSE Streaming', () => {
  test.beforeEach(async () => {
    await resetMockServer();
  });

  test('history replay populates messages', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());

    // Configure replay with a user message and assistant response
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('What is AAPL trading at?', 0),
        sseEvents.messageChunk('Apple (AAPL) is currently trading at $185.50.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
        sseEvents.replayDone(),
      ],
      delay: 10,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // Both user and assistant messages should appear
    await expect(page.getByText('What is AAPL trading at?')).toBeVisible({ timeout: 10000 });
    await expect(page.getByText('Apple (AAPL) is currently trading at $185.50.')).toBeVisible({ timeout: 10000 });
  });

  test('send message streams response chunks', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());
    await configureEmptyReplay();

    // Configure the SSE response for sending a message
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events: [
        sseEvents.messageChunk('The S&P 500 '),
        sseEvents.messageChunk('is up 1.2% today.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 30,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });

    // Type a message and send
    await page.locator('textarea').fill('How is the market today?');
    await page.locator('button[aria-label="Send message"]').click();

    // Streamed response should appear
    await expect(page.getByText('is up 1.2% today.')).toBeVisible({ timeout: 15000 });
  });

  test('a long link does not stall the reveal while text arrives every frame', async ({ page }) => {
    // The typewriter holds a word back until it is whole, and restarted from
    // the held cursor on every update, so with text arriving every frame it
    // never got through a run longer than one frame's progress: the reply
    // froze at the first link until the stream ended.
    await mockAPI(page, chatViewOverrides());
    await configureEmptyReplay();
    const text = 'Filed today, see [the full filing](https://example.com/filings/2026/q3/10-q.htm) for detail. '
      + 'Next the margin bridge. '
      + 'Revenue grew on mix while costs held flat across the quarter. '.repeat(24);
    const events = [];
    for (let i = 0; i < text.length; i += 4) events.push(sseEvents.messageChunk(text.slice(i, i + 4)));
    events.push(sseEvents.finishStop(), sseEvents.creditUsage());
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events,
      delay: 16,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });
    await page.locator('textarea').fill('Summarize the filing');
    await page.locator('button[aria-label="Send message"]').click();

    // The stream runs about six seconds; the words after the link show long
    // before it ends.
    await expect(page.getByText('Next the margin bridge.', { exact: false })).toBeVisible({ timeout: 4000 });
    await expect(page.locator('[data-testid="streaming-indicator"]')).toHaveCount(1);
  });

  test('tool call renders tool card with result', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());

    const toolCallId = 'toolu_web_search_1';

    // Replay with a tool call sequence
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('Search for NVDA earnings'),
        sseEvents.toolCalls([{ name: 'WebSearch', args: { query: 'NVDA earnings Q4 2025' }, id: toolCallId }]),
        sseEvents.finishToolCalls(),
        sseEvents.toolCallResult(toolCallId, 'NVIDIA reported Q4 2025 revenue of $22.1B, beating estimates.'),
        sseEvents.messageChunk('Based on the search results, NVIDIA reported strong Q4 earnings.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
        sseEvents.replayDone(),
      ],
      delay: 10,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // The final assistant text is the turn's answer and survives the fold.
    await expect(page.getByText('NVIDIA reported strong Q4 earnings')).toBeVisible({ timeout: 10000 });

    // The tool call card sits behind the summary row once the turn settles, so
    // open it rather than racing the close: asserting on the live accordion
    // caught it only while the turn was still replaying.
    await page.locator('[data-turn-fold="collapsed"] button').click();

    // The accordion header is content-aware (skill/memory/memo/code/web/
    // search/file/generic) — for a single WebSearch call it reads
    // "made 1 web call".
    await expect(page.getByText(/made \d+ web call/i)).toBeVisible({ timeout: 10000 });
  });

  test('stop button cancels streaming', async ({ page }) => {
    let cancelCalled = false;
    await mockAPI(page, {
      ...chatViewOverrides(),
      'POST /threads/*/cancel': (route) => {
        cancelCalled = true;
        return route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({ success: true }),
        });
      },
    });
    await configureEmptyReplay();

    // Configure a slow SSE stream
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events: [
        sseEvents.messageChunk('Starting analysis...'),
        sseEvents.messageChunk(' Step 1 complete.'),
        sseEvents.messageChunk(' Step 2 in progress.'),
        sseEvents.messageChunk(' Almost done.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 500, // Slow enough to click stop
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });

    // Send a message
    await page.locator('textarea').fill('Run a long analysis');
    await page.locator('button[aria-label="Send message"]').click();

    // Wait for streaming to start, then click Stop
    await expect(page.getByText('Starting analysis...')).toBeVisible({ timeout: 10000 });
    await page.locator('button[title="Stop"]').click();

    // stopWorkflow optimistically clears loading so the stop feels instant, which
    // immediately swaps the Stop button back to Send (the transient "Stopping..."
    // title is never observable). Assert that swap as the deterministic signal the
    // handler ran, then confirm the cancel POST fired.
    await expect(page.locator('button[aria-label="Send message"]')).toBeVisible({ timeout: 5000 });
    await expect.poll(() => cancelCalled, { timeout: 5000 }).toBe(true);
  });

  test('403 on thread shows access denied', async ({ page }) => {
    await mockAPI(page, {
      ...workspaceOverrides(),
      'GET /threads/th-forbidden': (route) =>
        route.fulfill({ status: 403, contentType: 'application/json', body: '{"detail":"forbidden"}' }),
    });

    await page.goto('/chat/t/th-forbidden');

    // Access denied page should show
    await expect(page.getByText("You don't have access to this conversation")).toBeVisible({ timeout: 10000 });
    await expect(page.getByText('Go to Chats')).toBeVisible();
  });

  test('429 rate limit shows error message', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());
    await configureEmptyReplay();

    // Configure the send endpoint to return 429
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      status: 429,
      errorBody: { detail: 'Rate limit exceeded. Please try again later.' },
      events: [],
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });

    // Send a message
    await page.locator('textarea').fill('test query');
    await page.locator('button[aria-label="Send message"]').click();

    // Error message should appear
    await expect(page.getByText(/[Rr]ate limit/)).toBeVisible({ timeout: 10000 });
  });

  test('edit user message forks conversation', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());

    // Replay with a conversation
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('Tell me about AAPL'),
        sseEvents.messageChunk('Apple Inc. is a technology company.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
        sseEvents.replayDone(),
      ],
      delay: 10,
    });

    // Configure the response after editing
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events: [
        sseEvents.messageChunk('Google (GOOGL) is a subsidiary of Alphabet.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 30,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // Wait for the user message to appear
    await expect(page.getByText('Tell me about AAPL')).toBeVisible({ timeout: 10000 });

    // Hover over the user message bubble to reveal the edit button
    const userMsg = page.getByText('Tell me about AAPL');
    await userMsg.hover();

    // Click the edit button
    await page.locator('button[title="Edit message"]').click();

    // An edit textarea or input should appear -- find it and modify the message
    // The edit mode replaces the message content with an editable area
    const editArea = page.locator('textarea').first();
    await editArea.fill('Tell me about GOOGL');

    // Submit the edit (press Enter or click send)
    await editArea.press('Enter');

    // The new response should stream in
    await expect(page.getByText('Google (GOOGL) is a subsidiary of Alphabet.')).toBeVisible({ timeout: 15000 });
  });

  test('regenerate re-sends from checkpoint', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());

    // Replay with a conversation
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('Explain options trading'),
        sseEvents.messageChunk('Options are financial derivatives.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
        sseEvents.replayDone(),
      ],
      delay: 10,
    });

    // Configure regenerate response
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events: [
        sseEvents.messageChunk('Options trading involves contracts that give the holder the right to buy or sell.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 30,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // Wait for the assistant message
    await expect(page.getByText('Options are financial derivatives.')).toBeVisible({ timeout: 10000 });

    // Hover over the assistant message to reveal the regenerate button
    const assistantMsg = page.getByText('Options are financial derivatives.');
    await assistantMsg.hover();

    // Click regenerate
    await page.locator('button[title="Regenerate response"]').click();

    // New response should appear
    await expect(page.getByText('Options trading involves contracts')).toBeVisible({ timeout: 15000 });
  });

  // The panel opens at 55% of the chat column, capped at 850 px, and below
  // 720 px the file tree is a sheet that starts closed. At the default
  // 1280 px viewport the panel is 561 px, so each case sets the width it means.
  test('file panel opens and lists files', async ({ page }) => {
    // Wide enough for the full 850 px panel, where the tree is a column.
    await page.setViewportSize({ width: 1920, height: 1080 });
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: ['report.pdf', 'analysis.py', 'chart.png'] },
    });
    await configureEmptyReplay();

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });

    // Click the file panel toggle button (title="Workspace Files")
    await page.locator('button[title="Workspace Files"]').click();

    // File panel should open and list the files
    await expect(page.getByText('report.pdf')).toBeVisible({ timeout: 10000 });
    await expect(page.getByText('analysis.py')).toBeVisible();
    await expect(page.getByText('chart.png')).toBeVisible();
    await expect(page.getByRole('button', { name: 'Toggle file tree' })).toHaveCount(0);
  });

  test('a narrow file panel opens on the full file tree', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 720 });
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: ['report.pdf', 'analysis.py', 'chart.png'] },
    });
    await configureEmptyReplay();

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });
    await page.locator('button[title="Workspace Files"]').click();

    // An empty tab lays the tree across the whole panel at any width, so
    // there is no tree toggle to press until a file takes the body.
    await expect(page.getByText('report.pdf')).toBeVisible({ timeout: 10000 });
    await expect(page.getByText('analysis.py')).toBeVisible();
    await expect(page.getByText('chart.png')).toBeVisible();
    await expect(page.getByRole('button', { name: 'Toggle file tree' })).toHaveCount(0);
  });

  test('a right click on the new tab button picks what the tab opens on', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 720 });
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: ['report.pdf', 'analysis.py'] },
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files/read': {
        workspace_id: 'a0000001-0000-4000-8000-000000000001', path: 'analysis.py', content: 'print(1)', mime: 'text/x-python', truncated: false,
      },
    });
    await configureEmptyReplay();

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });
    await page.locator('button[title="Workspace Files"]').click();
    await page.getByRole('treeitem', { name: 'analysis.py' }).dispatchEvent('click');
    await expect(page.locator('[role="tab"]', { hasText: 'analysis.py' })).toHaveAttribute('aria-selected', 'true');

    await page.getByRole('button', { name: 'New tab' }).click({ button: 'right' });
    const menu = page.getByRole('menu');
    await expect(menu.getByRole('menuitem')).toHaveText(['Files', 'Chart', 'Status']);
    await menu.getByRole('menuitem', { name: 'Files' }).click();

    await expect(page.locator('[role="tab"]')).toHaveCount(2);
    await expect(page.getByRole('treeitem', { name: 'report.pdf' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Toggle file tree' })).toHaveCount(0);
  });

  test('a keyboard open waits on the loading strip for as long as the panel takes', async ({ page }) => {
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: ['report.pdf'] },
    });
    await configureEmptyReplay();
    // Holds the panel's code back until the test lets it through: the module
    // on a dev server, its chunk in a build.
    let release;
    const held = new Promise((resolve) => { release = resolve; });
    let heldRequests = 0;
    await page.route(/\/components\/FilePanel\.tsx(\?|$)|\/assets\/FilePanel-[\w-]+\.js$/, async (route) => {
      heldRequests += 1;
      await held;
      await route.continue();
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });
    await page.locator('[data-panel-toggle="header"]').focus();
    await page.keyboard.press('Enter');
    await expect(page.locator('[data-panel-toggle-stand-in]')).toBeFocused();
    // Longer than the hand-off waits for a toggle that is not drawn at all.
    await page.waitForTimeout(2500);
    // Without a hold the panel draws at once and the wait proves nothing, so
    // a pattern that stops matching the panel's code must fail here.
    expect(heldRequests).toBeGreaterThan(0);
    release();

    await expect(page.getByText('report.pdf')).toBeVisible({ timeout: 10000 });
    await expect(page.locator('[data-panel-toggle="panel"]:not([data-panel-toggle-stand-in])')).toBeFocused();
  });

  test('workspace starting shows warm-up indicator', async ({ page }) => {
    await mockAPI(page, chatViewOverrides());

    // Replay includes workspace_status starting event before content
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [sseEvents.replayDone()],
      delay: 10,
    });

    // Configure send to show workspace starting status
    await configureSSE({
      method: 'POST',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages',
      events: [
        sseEvents.workspaceStatus('starting'),
        // Held until the test has seen the indicator: at the stream's 100ms
        // gap the line came and went before a busy runner's click returned.
        { ...sseEvents.workspaceStatus('ready'), holdUntil: 'workspace-started' },
        sseEvents.messageChunk('Workspace is ready. Here is your answer.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 100,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');
    await page.waitForSelector('textarea', { timeout: 10000 });

    // Send a message to trigger workspace starting
    await page.locator('textarea').fill('Run analysis');
    await page.locator('button[aria-label="Send message"]').click();

    // Warm-up indicator should appear, on the computer's button under the composer
    const starting = page.getByText('Starting workspace', { exact: true });
    await expect(starting).toBeVisible({ timeout: 10000 });
    await releaseSSE('workspace-started');

    // Eventually the response arrives and the indicator goes away
    await expect(page.getByText('Workspace is ready. Here is your answer.')).toBeVisible({ timeout: 15000 });
    await expect(starting).toHaveCount(0);
  });

  test('reconnect resumes in-progress stream', async ({ page }) => {
    await mockAPI(page, {
      ...chatViewOverrides(),
      'GET /threads/b0000001-0000-4000-8000-000000000001/status': { can_reconnect: true, status: 'streaming' },
    });

    // Replay returns conversation history
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('Analyze the portfolio'),
        sseEvents.messageChunk('Starting portfolio analysis...'),
        sseEvents.replayDone(),
      ],
      delay: 10,
    });

    // Reconnect stream picks up where it left off
    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/stream',
      events: [
        sseEvents.messageChunk(' Your portfolio returned 12% YTD.'),
        sseEvents.finishStop(),
        sseEvents.creditUsage(),
      ],
      delay: 30,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // The reconnected stream content should appear
    await expect(page.getByText('Your portfolio returned 12% YTD.')).toBeVisible({ timeout: 15000 });
  });
});

// ================================================================
// Steering -- History Replay (captured SSE fixtures)
// ================================================================

/** Overrides for multi-turn chat with steering. */
function steeringChatOverrides(turnCount = 1) {
  const turns = Array.from({ length: turnCount }, (_, i) => ({
    turn_index: i,
    edit_checkpoint_id: `cp-edit-${i}`,
    regenerate_checkpoint_id: `cp-regen-${i}`,
  }));
  return {
    ...threadOverrides(),
    'GET /threads/b0000001-0000-4000-8000-000000000001': th1,
    'GET /threads/b0000001-0000-4000-8000-000000000001/status': { can_reconnect: false, status: 'idle' },
    'GET /threads/b0000001-0000-4000-8000-000000000001/turns': {
      thread_id: 'b0000001-0000-4000-8000-000000000001',
      turns,
      retry_checkpoint_id: 'cp-retry-0',
    },
    'GET /workspaces/a0000001-0000-4000-8000-000000000001/files': { files: [] },
  };
}

test.describe('Steering -- History Replay', () => {
  test.beforeEach(async () => {
    await resetMockServer();
  });

  test('steering_delivered renders user bubble and post-steering content', async ({ page }) => {
    await mockAPI(page, steeringChatOverrides(1));

    // Fixture: single turn where the user steers the agent mid-stream with
    // "focus on speaker list". The agent produces content before and after.
    const turn0Events = loadFixture('steering-single-turn.json', 0);

    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('any investment opportunity?', 0),
        ...turn0Events,
        sseEvents.replayDone(),
      ],
      delay: 5,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // User query should appear
    await expect(page.getByText('any investment opportunity?')).toBeVisible({ timeout: 15000 });

    // Steering user message should appear as a delivered bubble
    await expect(page.getByText('focus on speaker list')).toBeVisible({ timeout: 15000 });

    // Post-steering assistant content should appear (the agent continued after steering)
    await expect(page.getByText('NVIDIA GTC 2026').first()).toBeVisible({ timeout: 15000 });

    // Lean display hides the pre-steering process until its turn is opened.
    await page.locator('[data-turn-fold="collapsed"] button').click();

    // The turn has 1 steering_delivered → 2 assistant messages (pre + post steering).
    // Each assistant message renders exactly one bubble root.
    const assistantBubbles = page.locator('[data-message-role="assistant"]');
    await expect(assistantBubbles).toHaveCount(2);
  });

  test('subagent steering_delivered does not create empty main-chat placeholders', async ({ page }) => {
    await mockAPI(page, steeringChatOverrides(2));

    // Fixture: 2-turn conversation. Turn 1 spawns 3 subagents, user steers
    // mid-stream, and the main agent forwards steering to all 3 subagents.
    // This produces 1 main steering_delivered + 3 subagent steering_delivered events.
    //
    // Regression: before the fix, each subagent steering_delivered was caught by
    // the main-agent history handler, creating 3 empty assistant placeholders
    // (inflating the assistant bubble count from 4 to 7).
    const turn0Events = loadFixture('steering-single-turn.json', 0);
    const turn1Events = loadFixture('steering-with-subagents.json', 1);

    await configureSSE({
      method: 'GET',
      path: '/api/v1/threads/b0000001-0000-4000-8000-000000000001/messages/replay',
      events: [
        sseEvents.userMessage('any investment opportunity?', 0),
        ...turn0Events,
        sseEvents.userMessage('find investment ideas from GTC 2026', 1),
        ...turn1Events,
        sseEvents.replayDone(),
      ],
      delay: 2,
    });

    await page.goto('/chat/t/b0000001-0000-4000-8000-000000000001');

    // The intermediate update is process content, behind the settled turn fold.
    await expect(page.getByText('Full report:', { exact: true })).toBeVisible({ timeout: 15000 });
    // Only collapsed folds, re-queried after each click: the list re-renders on
    // every open, and clicking an already-open fold would shut it again.
    const collapsedFolds = page.locator('[data-turn-fold="collapsed"] button');
    while (await collapsedFolds.count()) await collapsedFolds.first().click();
    await expect(page.getByText('All three subagents updated')).toBeVisible();

    // Main steering user message should be visible (from the steering_delivered event)
    await expect(page.getByText('let subagent group its finding by sector')).toBeVisible();

    // Regression gate: count assistant bubbles. Each assistant message renders
    // exactly one [data-message-role="assistant"] root. Expected layout:
    //   Turn 0: 2 assistants (pre-steering + post-steering)
    //   Turn 1: 2 assistants (pre-steering + post-steering)
    //   Total: 4
    // Before fix: 3 subagent steering_delivered events inflated this to 7.
    const assistantBubbles = page.locator('[data-message-role="assistant"]');
    await expect(assistantBubbles).toHaveCount(4);
  });
});
