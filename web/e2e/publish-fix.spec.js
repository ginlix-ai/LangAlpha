import { configureSSE, resetMockServer, mockAPI, test, expect } from './fixtures.js';
import { sampleThread, sseEvents } from './helpers/mockResponses.js';
import { chatViewOverrides, publishOverrides, replayNothing, WS, TH } from './helpers/chatScenario.js';

const path = 'index.html';

for (const { locale, fresh } of [{ locale: 'en-US' }, { locale: 'zh-CN' }, { locale: 'zh-CN', fresh: true }]) {
  test.describe(fresh ? 'new chat' : locale, () => {
    test.use({ locale, colorScheme: 'dark' });
    test('publish repair goes to this chat without taking the draft', async ({ page }) => {
      const zh = locale === 'zh-CN';
      if (!zh) await page.setViewportSize({ width: 390, height: 844 });
      await resetMockServer();
      await mockAPI(page, {
        ...chatViewOverrides(),
        [`GET /workspaces/${WS}/files`]: { files: [path] },
        [`GET /workspaces/${WS}/files/read`]: { workspace_id: WS, path, content: '<html></html>', mime: 'text/html', truncated: false },
        [`POST /workspaces/${WS}/file-grant`]: { prefix: '/wsfiles/g/test', expires_in: 3600 },
        ...publishOverrides(path, {
          root_refs: ['/assets/app.js', '/assets/app.css'], shared_on_other_auto_link: !!fresh,
        }),
      });
      await page.route('**/wsfiles/g/test/**', route => route.fulfill({ contentType: 'text/html', body: '<html></html>' }));
      await replayNothing();
      await configureSSE({
        method: 'POST', path: `/api/v1/threads/${TH}/messages`,
        events: [sseEvents.messageChunk('Checking the page.'), sseEvents.finishStop(), sseEvents.creditUsage()], delay: 20,
      });
      if (fresh) {
        await page.addInitScript(workspaceId => {
          if (location.pathname === '/chat/t/__default__') {
            history.replaceState({ usr: { workspaceId }, key: 'new', idx: 0 }, '');
          }
        }, WS);
      }
      await page.goto(`/chat/t/${fresh ? '__default__' : TH}`);
      await page.locator('textarea').fill('Unsent draft');
      await page.getByTitle(zh ? '工作区文件' : 'Workspace Files', { exact: true }).click();
      await page.getByRole('treeitem', { name: path }).dispatchEvent('click');
      await page.getByTitle(zh ? '发布' : 'Publish', { exact: true }).click();
      await page.getByRole('menuitem', { name: zh ? '发布…' : 'Publish…' }).click();
      const dialog = page.getByRole('dialog');
      const fix = dialog.getByRole('button', { name: /Ask agent to fix|让 Agent 修复/ });
      await expect(fix).toBeEnabled({ timeout: 10000 });
      if (fresh) await expect(dialog).toContainText('另一个分享链接');
      const send = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith(`/threads/${TH}/messages`));
      // Hold thread creation so the optimistic repair renders before the ID arrives.
      const create = Promise.withResolvers();
      if (fresh) await page.route('**/api/v1/threads', route => {
        if (route.request().method() !== 'POST') return route.fallback();
        create.resolve(route);
      });
      await fix.click();
      if (fresh) {
        const route = await create.promise;
        expect(route.request().postDataJSON().first_query).not.toContain('Unsent draft');
        await expect(page.getByText(/子路径/).first()).toBeVisible();
        await expect(page.locator('textarea')).toHaveValue('Unsent draft', { timeout: 2000 });
        await route.fulfill({ json: sampleThread() });
      }
      const body = (await send).postData();
      expect(body).toContain('/assets/app.js');
      expect(body).not.toContain('/assets/app.css');
      expect(body).toContain(path);
      if (fresh) expect(body).toContain('另一个分享链接');
      expect(body).toContain(zh ? '子路径' : 'under a subpath');
      expect(body).not.toContain('Unsent draft');
      await expect(dialog).toBeHidden();
      await expect(page.locator('textarea')).toBeVisible();
      await expect(page.locator('textarea')).toHaveValue('Unsent draft');
      await expect(page.getByText('Checking the page.')).toBeVisible();
      await expect(page).toHaveURL(new RegExp(`/chat/t/${TH}$`));
    });
  });
}
