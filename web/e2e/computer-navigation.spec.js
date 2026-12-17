import inventory from '../src/lib/__tests__/__fixtures__/inventory.json' with { type: 'json' };
import { test, expect, mockAPI } from './fixtures.js';
import { sampleWorkspace } from './helpers/mockResponses.js';

const computer = {
  computer_id: 'c-1', user_id: 'local-dev-user', kind: 'ssh', name: 'WSL Lab', status: 'running',
  is_primary: true, workspace_count: 1, root_dir: '/home/dev/langalpha', files_backup: true,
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
    await dialog.getByRole('button', { name: 'MCP servers' }).click();
    const add = dialog.getByRole('button', { name: 'Add connector' });
    await expect(add).toBeInViewport({ ratio: 1 });
    await dialog.getByRole('button', { name: computer.name }).click();
    await dialog.getByRole('button', { name: workspace.name }).click();
    await expect(dialog).toHaveCount(0);
    await expect(opener).toBeFocused();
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
    await expect(details.getByRole('button', { name: 'Check installation' })).toHaveCount(machine.ssh.runtime_profile ? 1 : 0);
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
    await details.getByText('pdftotext', { exact: true }).click();
    await expect(details.getByText('sudo apt install poppler-utils')).toBeVisible();
    await expect(details.getByText('sudo apt install xvfb')).toHaveCount(0);
    expect(await details.evaluate(el => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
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
