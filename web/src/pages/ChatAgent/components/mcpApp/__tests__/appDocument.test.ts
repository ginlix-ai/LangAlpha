import { describe, expect, it } from 'vitest';
import { appPolicy, buildAppDocument } from '../appDocument';

describe('a connector page document', () => {
  it('reaches only the hosts its server declared', () => {
    const policy = appPolicy({ connectDomains: ['https://api.example.com'], resourceDomains: ['https://*.cdn.com'] });
    expect(policy).toContain("default-src 'none'");
    expect(policy).toContain('connect-src data: blob: https://api.example.com;');
    expect(policy).toMatch(/script-src [^;]*https:\/\/\*\.cdn\.com/);
    expect(policy).toContain("frame-src 'none'");
  });

  it('drops a declared host that could end the directive or the attribute', () => {
    const policy = appPolicy({ connectDomains: ["https://a.com; script-src *", 'https://a.com"><script>', '*', 7], frameDomains: 'https://a.com' });
    expect(policy).toContain('connect-src data: blob:;');
    expect(policy).toContain("frame-src 'none'");
    expect(policy).not.toContain('a.com');
  });

  it('names no host over cleartext', () => {
    const policy = appPolicy({ connectDomains: ['http://a.com', 'ws://a.com', 'wss://b.com'], resourceDomains: ['http://a.com:80'], frameDomains: ['http://a.com'] });
    expect(policy).toContain('connect-src data: blob: wss://b.com;');
    expect(policy).not.toContain('a.com');
  });

  it('puts its policy and the stand-ins ahead of every script the page brings', () => {
    const doc = buildAppDocument({ html: '<!DOCTYPE html><html><head lang="en"><script>own()</script></head></html>', csp: {}, permissions: {}, border: true, tools: [] }, { k: '</script>' });
    expect(doc.indexOf('Content-Security-Policy')).toBeLessThan(doc.indexOf('own()'));
    for (const standIn of ['localStorage', 'cookie', 'Worker']) expect(doc.indexOf(standIn)).toBeLessThan(doc.indexOf('own()'));
    expect(doc).toContain('\\u003c/script>');
  });

  const parsed = (html: string) => new DOMParser().parseFromString(buildAppDocument({ html, csp: {}, permissions: {}, border: true, tools: [] }, {}), 'text/html');

  it('is held to its policy wherever its own head starts, and keeps what that head has', () => {
    for (const html of [
      '<p>hi</p>',
      '\uFEFF<!DOCTYPE html>\n<html lang="en"><head><title>T</title></head><body class="b"><p>hi</p></body></html>',
      '<!--<head>--><html lang="en"><head><title>T</title></head><body class="b"><p>hi</p></body></html>',
    ]) {
      const doc = parsed(html);
      expect(doc.compatMode).toBe('CSS1Compat');
      expect(doc.head.firstElementChild?.getAttribute('http-equiv')).toBe('Content-Security-Policy');
      expect(doc.body.textContent?.trim()).toBe('hi');
      if (html.includes('<title>')) {
        expect([doc.documentElement.lang, doc.head.querySelector('title')?.textContent, doc.body.className]).toEqual(['en', 'T', 'b']);
      }
    }
  });
});
