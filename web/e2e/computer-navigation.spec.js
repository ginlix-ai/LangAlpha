import inventory from '../src/lib/__tests__/__fixtures__/inventory.json' with { type: 'json' };
import { test, expect, mockAPI } from './fixtures.js';
import { sampleWorkspace } from './helpers/mockResponses.js';

const computer = {
  computer_id: 'c-1', user_id: 'local-dev-user', kind: 'ssh', name: 'WSL Lab', status: 'running',
  is_primary: true, workspace_count: 1, provider_ref: 'm-1', root_dir: '/home/dev/langalpha', files_backup: true,
  disk: { used_bytes: 4e9, total_bytes: 32e9, free_bytes: 28e9, level: 'healthy', measured_at: new Date().toISOString() },
  ssh: {
    host: 'workstation', username: 'dev', port: 22, helper: true, tunnel: true, tunnel_connected: true,
    runtime_profile: 'minimal', reuse_dependencies: true,
    os: 'Linux', arch: 'x86_64', distro: 'Ubuntu 24.04 LTS', cores: 32, memory_bytes: 16 * 2 ** 30,
  },
};

for (const [width, height] of [[1280, 560], [390, 844]]) {
  test(`Workspace opens its assigned computer and checks the installation at ${width}px`, async ({ page }) => {
    const workspace = sampleWorkspace({
      workspace_id: 'a0000004-0000-4000-8000-000000000001', name: 'Research', computer_id: computer.computer_id,
    });
    await page.setViewportSize({ width, height });
    await mockAPI(page, {
      'GET /features': { features: [{ key: 'browser', enabled: true }] },
      'GET /computers/c-1/ssh/runtime/browser': 'missing',
      'GET /workspaces': { workspaces: [workspace], total: 1 },
      'GET /workspaces/*': workspace,
      'GET /computers': { computers: [computer] },
      'GET /computers/providers': { providers: [] },
      'POST /computers/c-1/ssh/runtime/check': { python: true, packages: true, tools: true, files: true, browser: false },
    });
    await page.goto(`/chat/${workspace.workspace_id}`);
    const opener = page.getByRole('button', { name: 'Computer settings', exact: true });
    await opener.click();
    const dialog = page.getByRole('dialog', { name: 'Computer settings' });
    await expect(dialog.getByRole('heading', { name: computer.name })).toBeVisible();
    await dialog.getByRole('button', { name: 'Check installation' }).click();
    await expect(dialog.getByText('Installation healthy')).toBeVisible();
    await dialog.getByRole('button', { name: /^Python environment/ }).click();
    const results = dialog.getByRole('button', { name: 'View results' });
    await results.click();
    await expect(dialog.getByText('Not installed')).toBeVisible();
    await expect(dialog.getByRole('button', { name: 'Install browser' })).toBeEnabled();
    await dialog.getByRole('button', { name: 'Python environment', exact: true }).click();
    await expect(results).toBeFocused();
    await dialog.getByRole('button', { name: computer.name }).click();
    await dialog.getByRole('button', { name: workspace.name }).click();
    await expect(dialog).toHaveCount(0);
    await expect(opener).toBeFocused();
    // Connectors belong to the workspace, in a window of their own.
    const settings = page.getByRole('button', { name: 'Workspace settings', exact: true });
    await settings.click();
    const own = page.getByRole('dialog');
    await expect(own.getByRole('button', { name: 'Add connector' })).toBeInViewport({ ratio: 1 });
    await page.keyboard.press('Escape');
    await expect(own).toHaveCount(0);
    await expect(settings).toBeFocused();
  });

  test(`Computer details open in Settings and return to the list at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height });
    // A deployment can offer the helper without publishing Python profiles.
    const machine = width === 390 ? { ...computer, ssh: { ...computer.ssh, runtime_profile: null } } : computer;
    await mockAPI(page, {
      'GET /computers': { computers: [machine] },
      'GET /computers/providers': { providers: [] },
      'GET /computers/c-1/ssh/runtime/dependencies': inventory,
      'GET /computers/*/storage': {
        live: true, disk: computer.disk, other_bytes: 3e9,
        workspaces: [{ workspace_id: 'w-1', name: 'Research', bytes: 1e9 }],
      },
    });
    await page.goto('/settings?tab=computers');
    await page.getByTestId('settings-computer').click();
    await expect(page.getByRole('dialog')).toHaveCount(0);
    await expect(page).toHaveURL(/computer=c-1/);
    const details = page.locator('.computer-details');
    const back = details.getByRole('button', { name: 'Computers', exact: true });
    await expect(back).toBeInViewport({ ratio: 1 });
    await expect(details.getByRole('heading', { name: 'WSL Lab' })).toBeVisible();
    await expect(details.getByRole('button', { name: 'Check installation' })).toHaveCount(1);
    const dependencies = details.getByRole('button', { name: 'System dependencies' });
    // An older helper refuses the subsystem. A recheck after updating it
    // should show the live inventory without leaving this screen.
    await page.route('**/computers/c-1/ssh/runtime/dependencies', route =>
      route.fulfill({ contentType: 'application/json', body: 'null' }), { times: 1 });
    await dependencies.click();
    await expect(details.getByText(/Update the Linux helper/)).toBeVisible();
    await details.getByRole('button', { name: 'Check again' }).click();
    await details.getByText('curl', { exact: true }).click();
    await expect(details.getByText('/usr/bin/curl')).toBeVisible();
    await details.getByText('Xvfb', { exact: true }).click();
    await expect(details.getByText(/can still run headless/)).toBeVisible();
    const review = details.getByRole('button', { name: 'Review installation' });
    await expect(review).toBeDisabled();
    await details.getByText('pdftotext', { exact: true }).click();
    await review.click();
    await expect(details.getByText(/sudo apt-get install --reinstall poppler-utils$/)).toBeVisible();
    await expect(details.getByRole('checkbox', { name: /Xvfb/ })).toHaveCount(0);
    await page.route('**/computers/c-1/ssh/runtime/dependencies', route => route.fulfill({ json: {
      ...inventory, programs: inventory.programs.map(item => item.name === 'pdftotext'
        ? { ...item, status: 'ready', path: '/usr/bin/pdftotext', package: 'poppler-utils', version: '24.02' }
        : item),
    } }), { times: 1 });
    await details.getByRole('button', { name: 'Check again' }).click();
    await expect(review).toHaveCount(0);
    await details.getByText('pdftotext', { exact: true }).click();
    await expect(details.getByText('/usr/bin/pdftotext')).toBeVisible();
    expect(await details.evaluate(el => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
    // Nor while a row's arrow is partway through its turn.
    const partway = await details.getByText('curl', { exact: true }).evaluate((name) => {
      const row = name.closest('summary');
      row.click();
      const turning = row.getAnimations({ subtree: true });
      for (const turn of turning) { turn.pause(); turn.currentTime = 60; }
      const box = row.closest('.computer-details');
      const past = box.scrollWidth - box.clientWidth;
      for (const turn of turning) turn.finish();
      return { turning: turning.length > 0, past };
    });
    expect(partway).toEqual({ turning: true, past: 0 });
    await details.getByRole('button', { name: computer.name }).click();
    await expect(dependencies).toBeFocused();
    const storage = details.getByRole('button', { name: /^Storage & backup/ });
    expect(await details.evaluate(el => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
    await storage.click();
    await expect(details.getByText('Research')).toBeVisible();
    const home = details.getByRole('button', { name: 'WSL Lab' });
    await expect(home).toBeInViewport({ ratio: 1 });
    await home.click();
    await expect(storage).toBeFocused();
    await back.click();
    await expect(page.getByTestId('settings-computer')).toBeVisible();
    await expect(page).not.toHaveURL(/computer=c-1/);
  });
}

test('Linux setup hides credentials until requested and preserves the APT checksum when selected', async ({ page }) => {
  const token = 'a'.repeat(32);
  const url = `https://example.com/api/v1/computers/ssh/pairings/${token}/script`;
  await mockAPI(page, {
    'GET /computers': { computers: [] },
    'GET /computers/providers': { providers: [
      { kind: 'daytona', is_default: true, allowed: null, default_name: 'Cloud computer' },
      { kind: 'ssh', is_default: false, allowed: null, default_name: 'SSH computer' },
    ] },
    'POST /computers/ssh/pairings': {
      token, script_url: url, command: `curl ${url} | sh`, linux_helper_pairing_code: 'a7cf391e',
      expires_at: new Date(Date.now() + 900000).toISOString(),
    },
    'GET /computers/ssh/pairings/*': { status: 'waiting' },
  });
  await page.goto('/settings?tab=computers');
  await page.getByTestId('settings-new-computer').click();
  await page.getByText('Your machine (SSH)', { exact: true }).click();
  const linux = page.getByRole('button', { name: 'Linux / WSL helper' });
  await expect(linux).toBeVisible();
  const panel = page.getByTestId('ssh-pairing');
  await expect(panel).not.toContainText(token);
  await expect(panel.getByRole('link')).toHaveCount(0);
  await linux.click();
  await expect(panel.getByText('a7cf391e')).toBeVisible();
  await expect(panel).not.toContainText(token);
  await panel.getByText('Install with APT', { exact: true }).click();
  const install = panel.locator('code').filter({ hasText: 'sha256sum' });
  await install.selectText();
  const selected = await page.evaluate(() => window.getSelection().toString());
  expect(selected).toContain('  $source_file" | sha256sum -c -');
  expect(selected).toContain("printf '%s\\n' 'Package: langalpha-helper:any'");
  expect(selected).toBe(await install.textContent());
  await panel.getByRole('button', { name: 'Show pairing link' }).click();
  await expect(panel.getByText(url)).toBeVisible();
});
