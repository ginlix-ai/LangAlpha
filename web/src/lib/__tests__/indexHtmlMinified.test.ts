import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'acorn';
import { describe, expect, it } from 'vitest';
import { CATALOG_URL, localePreloadScript } from '../../../scripts/locale-preload';
import { minifyHtml } from '../../../scripts/vite-plugins/minifyIndexHtml';

// The build minifies index.html's inline scripts (scripts/vite-plugins/
// minifyIndexHtml.ts). The pre-boot scripts run before the bundle, on whatever
// browser holds the document, so what ships must still parse as ES5 and still
// name the globals the bundle reads. staleBuildPreBoot.minified.test.ts runs
// the recovery suite against the minified text.

const source = readFileSync(resolve(__dirname, '../../../index.html'), 'utf8');
const preload = localePreloadScript({ 'en-US': '/assets/en-US-1a2b3c4d.js', 'zh-CN': '/assets/zh-CN-1a2b3c4d.js' });
// As the build hands it over: the locale preload already in place.
const input = source.replace(/<!--\s*locale-preload\b[^>]*-->/, () => `<script>${preload}</script>`);
const built = minifyHtml(input);

const inline = (html: string) =>
  [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]);

describe('the minified index.html', () => {
  it('ships every pre-boot script as ES5', () => {
    const scripts = inline(built).filter((s) => s !== preload);
    expect(scripts).toHaveLength(inline(source).length);
    for (const script of scripts) {
      expect(() => parse(script, { ecmaVersion: 5 })).not.toThrow();
    }
  });

  it('is smaller than its source by the comments', () => {
    expect(built.length).toBeLessThan(source.length / 2);
    expect(built).not.toContain('<!--');
  });

  it('keeps the names the bundle and the desktop shell read', () => {
    for (const name of ['__LA_BOOTED__', '__LA_STALE_BUILD__', '__LA_RECOVER__', '"la:stale-build"', '"__la_asset_recovery__"', 'langalphaDesktop', '"desktop-mac"']) {
      expect(built).toContain(name);
    }
    expect(built).toContain('<meta name="langalpha-window-chrome" content="reserves" />');
    expect(built).toContain('<div id="window-drag" aria-hidden="true"></div>');
    expect(built).toContain('<script type="module" src="/src/main.tsx"></script>');
  });

  it('leaves the locale preload as the build wrote it, where the critical-path gate reads it', () => {
    expect(inline(built)).toContain(preload);
    expect([...built.matchAll(CATALOG_URL)].map((m) => m[1])).toEqual(['en-US', 'zh-CN']);
  });

  it('keeps every element and attribute outside the scripts', () => {
    // Markup only: script bodies blanked, comments and the whitespace between
    // <head> elements (which renders nothing) dropped from the source.
    const markup = (html: string) =>
      html
        .replace(/<!--[\s\S]*?-->/g, '')
        .replace(/<script>[\s\S]*?<\/script>/g, '<script></script>')
        .replace(/>\s+</g, '><')
        .trim();
    expect(markup(built)).toBe(markup(input));
  });

  it('fails the build on an inline script that is not ES5', () => {
    expect(() => minifyHtml('<head><script>let x = 1;</script></head>')).toThrow(/ES5/);
    expect(() => minifyHtml('<head><script>(() => 1)();</script></head>')).not.toThrow();
    expect(() => parse(inline(minifyHtml('<head><script>(() => 1)();</script></head>'))[0], { ecmaVersion: 5 })).not.toThrow();
  });
});
