// @vitest-environment node
import { describe, expect, it, vi } from 'vitest';
import { withTitle } from '../../../scripts/vite-plugins/brand';

// The plugin's one value import from Vite, which reads browser globals as it loads.
vi.mock('vite', () => ({ searchForWorkspaceRoot: (root: string) => root }));

const HTML = '<head><title>LangAlpha</title></head>';

describe("the page's title from the product name", () => {
  it('is the page as it is without a name', () => {
    expect(withTitle(HTML, undefined)).toBe(HTML);
    expect(withTitle(HTML, '')).toBe(HTML);
  });

  it('takes the name as written, a dollar sign included', () => {
    // A replacement string reads `$&` and `$'` as parts of the match.
    expect(withTitle(HTML, 'Acme $& Co')).toBe('<head><title>Acme $&amp; Co</title></head>');
    expect(withTitle(HTML, "A$'B$$")).toBe("<head><title>A$'B$$</title></head>");
  });

  it('escapes markup in the name', () => {
    expect(withTitle(HTML, 'R&D <Lab>')).toBe('<head><title>R&amp;D &lt;Lab&gt;</title></head>');
  });
});
