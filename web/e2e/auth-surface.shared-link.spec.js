/** A shared link's address in the app, passed on to someone signed out, still opens: on its public page. */
import { test, expect, mockAPI, configureSSE, resetMockServer } from './fixtures.js';

test('signed out, a shared link opened in the app goes to its public page, not the sign-in', async ({ page }) => {
  await resetMockServer();
  await mockAPI(page);
  await configureSSE({ method: 'GET', path: '/api/v1/public/shared/k7f2m9q1x4z8', json: { detail: 'Shared link not found' }, status: 404 });
  await page.goto('/shared/k7f2m9q1x4z8?path=/#costs');
  await expect(page).toHaveURL(/\/a\/k7f2m9q1x4z8\?path=\/#costs$/);
  await expect(page.getByText("You don't have access, or this link is unavailable")).toBeVisible();
});
