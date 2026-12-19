import { describe, expect, it, vi } from 'vitest';
import { failedModuleUrl, importAgain } from '../importAgain';

const at = (path: string) => new URL(path, window.location.origin).href;
// What Chromium rejects with, on the first ask and on every later one, since
// it keeps the failure and never fetches the URL again.
const chromium = (path: string) => new TypeError(`Failed to fetch dynamically imported module: ${at(path)}`);

describe('importAgain', () => {
  it('leaves the first failure to the caller', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/en-US-abc.js'));
    const reimport = vi.fn();
    await expect(importAgain(load, reimport)()).rejects.toThrow('Failed to fetch');
    expect(reimport).not.toHaveBeenCalled();
  });

  it('fetches the module again under another URL when asked after a failure', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/en-US-abc.js'));
    const reimport = vi.fn().mockResolvedValue({ default: { title: 'Hi' } });
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow();
    await expect(ask()).resolves.toEqual({ default: { title: 'Hi' } });
    expect(reimport).toHaveBeenCalledWith(at('/assets/en-US-abc.js?retry=1'));
  });

  it('takes the import as written when the browser fetches it again itself', async () => {
    const module = { default: 1 };
    const load = vi.fn().mockRejectedValueOnce(chromium('/assets/a.js')).mockResolvedValue(module);
    const reimport = vi.fn();
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow();
    await expect(ask()).resolves.toBe(module);
    expect(reimport).not.toHaveBeenCalled();
  });

  it('gives each retry a URL of its own, since a failed retry is kept too', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/a.js'));
    const reimport = vi.fn().mockRejectedValueOnce(chromium('/assets/a.js?retry=1')).mockResolvedValue({ default: 2 });
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow();
    await expect(ask()).rejects.toThrow('retry=1');
    await expect(ask()).resolves.toEqual({ default: 2 });
    expect(reimport.mock.calls.map(([url]) => url)).toEqual([at('/assets/a.js?retry=1'), at('/assets/a.js?retry=2')]);
  });

  it('keeps the module a retry got rather than fetching it again on every ask', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/a.js'));
    const reimport = vi.fn().mockResolvedValue({ default: 3 });
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow();
    const first = await ask();
    expect(await ask()).toBe(first);
    expect(reimport).toHaveBeenCalledTimes(1);
    expect(load).toHaveBeenCalledTimes(2);
  });

  it('gives callers asking at once one fetch and one copy of the module', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/a.js'));
    let arrive: (module: { default: number }) => void = () => {};
    const reimport = vi.fn(() => new Promise<{ default: number }>((done) => (arrive = done)));
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow();
    const both = Promise.all([ask(), ask()]);
    await vi.waitFor(() => expect(reimport).toHaveBeenCalledTimes(1));
    arrive({ default: 4 });
    const [first, second] = await both;
    expect(first).toBe(second);
    expect(await ask()).toBe(first);
    expect(reimport).toHaveBeenCalledTimes(1);
  });

  it('never runs a retried module again once it arrived and threw', async () => {
    const load = vi.fn().mockRejectedValue(chromium('/assets/a.js'));
    const broken = new TypeError('x is not a function');
    const reimport = vi.fn().mockRejectedValue(broken);
    const ask = importAgain(load, reimport);
    await expect(ask()).rejects.toThrow('Failed to fetch');
    await expect(ask()).rejects.toBe(broken);
    await expect(ask()).rejects.toBe(broken);
    expect(reimport).toHaveBeenCalledTimes(1);
  });

  it('rethrows a failure that names no module of this origin', async () => {
    const errors = [
      new TypeError('Importing a module script failed.'),
      new TypeError('Failed to fetch dynamically imported module: https://cdn.example.com/assets/a.js'),
      new SyntaxError("Unexpected token '<'"),
    ];
    for (const error of errors) {
      const load = vi.fn().mockRejectedValue(error);
      const reimport = vi.fn();
      const ask = importAgain(load, reimport);
      await expect(ask()).rejects.toBe(error);
      await expect(ask()).rejects.toBe(error);
      expect(reimport).not.toHaveBeenCalled();
    }
  });
});

describe('failedModuleUrl', () => {
  it("reads the module Chromium's and Firefox's messages name", () => {
    expect(failedModuleUrl(chromium('/assets/x.js'))?.href).toBe(at('/assets/x.js'));
    expect(failedModuleUrl(new TypeError(`error loading dynamically imported module: ${at('/assets/y.js')}`))?.href).toBe(
      at('/assets/y.js'),
    );
  });
});
