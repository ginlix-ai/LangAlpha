export const WORKSPACE = { workspace_id: 'ws-mine', name: 'Mine', status: 'ready', is_home: false, config: {}, created_at: '2025-01-01T00:00:00Z', updated_at: '2025-01-01T00:00:00Z' };

/** A MarketView pref as stored, under whatever user scope the build keys it by. */
export const storedPref = (page, name) => page.evaluate((suffix) => {
  const key = Object.keys(localStorage).find((k) => k.endsWith(suffix));
  return key ? localStorage.getItem(key) : null;
}, `market-chart:${name}`);

export const switchTheme = page => page.evaluate(() => {
  const newValue = document.documentElement.dataset.theme === 'light' ? 'dark' : 'light';
  window.dispatchEvent(new StorageEvent('storage', { key: 'theme', newValue }));
  return newValue;
});

export const bars = Array.from({ length: 80 }, (_, i) => ({
  time: Date.UTC(2026, 6, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
}));

/** `n` daily bars from the start of 2025, each a dollar above the last. */
export const dailyBars = n => Array.from({ length: n }, (_, i) => ({
  time: Date.UTC(2025, 0, i + 1, 16), open: 100 + i, high: 102 + i, low: 99 + i, close: 101 + i, volume: 1000,
}));

export const hasMagenta = locator => locator.evaluate(el =>
  [...el.querySelectorAll('canvas')].some(canvas => {
    const pixels = canvas.getContext('2d').getImageData(0, 0, canvas.width, canvas.height).data;
    for (let i = 0; i < pixels.length; i += 4) {
      if (pixels[i] > 245 && pixels[i+1] < 15 && pixels[i+2] > 245 && pixels[i+3] > 200) return true;
    }
    return false;
  }));

export async function sendLayoutQuestion(page) {
  await page.locator('.layout-switch').click();
  await page.locator('.layout-ask').click();
  const composer = page.getByRole('textbox', { name: 'Message to the agent' });
  await composer.fill('Inspect my layout');
  await page.route('**/threads/**/messages', route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }));
  const sent = page.waitForRequest(r => r.method() === 'POST' && r.url().endsWith('/messages'));
  await composer.press('Enter');
  return (await sent).postDataJSON();
}
