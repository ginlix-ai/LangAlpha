/**
 * What the model writes in a diagram reaches the page as markup, with no
 * sanitizer after mermaid, so these draw with the real library: a version that
 * lets a label's markup through fails here.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import mermaid from 'mermaid';
import MermaidDiagram from '../MermaidDiagram';

vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (key: string) => key }) }));

const LABEL = [
  "<form action='https://example.com/c'><input name='p'><button id='appConfig'>Sign in</button></form>",
  "<img src='https://example.com/p.png' onerror='go()'><video autoplay src='https://example.com/v'></video>",
  "<a id='authToken' href='javascript:go()'>more</a><script>go()</script>",
].join('');

const HOSTILE = {
  flowchart: `flowchart TD\n  A["${LABEL}"] -->|"${LABEL}"| B\n  subgraph s["${LABEL}"]\n    B\n  end\n  click A "javascript:go()"`,
  state: `stateDiagram-v2\n  s : ${LABEL}`,
  er: `erDiagram\n  A ||--o{ B : "${LABEL}"`,
  mindmap: `mindmap\n  root["${LABEL}"]`,
  block: `block\n  a["${LABEL}"]`,
  'its own settings': `%%{init: {"securityLevel": "loose", "htmlLabels": true, "imageLabels": true}}%%\nflowchart TD\n  A["${LABEL}"]`,
};

const picture = () => screen.findByRole('img', { name: 'chatView:chat.diagram' }, { timeout: 4000 });

afterEach(() => vi.restoreAllMocks());

describe('MermaidDiagram', () => {
  it.each(Object.entries(HOSTILE))('draws markup in a label as text: %s', async (_name, code) => {
    render(<MermaidDiagram code={code} theme="dark" fallback={<pre>source</pre>} />);
    const drawn = (await picture()).firstElementChild!;
    const inside = [...drawn.querySelectorAll('svg, svg *')];
    expect(inside.length).toBeGreaterThan(1);
    expect(inside.filter((el) => el.namespaceURI !== 'http://www.w3.org/2000/svg')).toEqual([]);
    expect(drawn.querySelector('foreignObject, script, image, #appConfig, #authToken')).toBeNull();
    expect(inside.flatMap((el) => [...el.attributes]).filter((a) => /^on/i.test(a.name) || /^\s*javascript:/i.test(a.value))).toEqual([]);
    // A label wraps into lines of its own, which drops the spaces between them.
    expect(drawn.textContent?.replace(/\s/g, '')).toContain("<inputname='p'>");
  });

  it('takes a link in a diagram out of reach', async () => {
    render(<MermaidDiagram code={'flowchart TD\n  A --> B\n  click A "https://example.com/"'} theme="dark" fallback={null} />);
    const drawn = (await picture()).firstElementChild!;
    expect(drawn.hasAttribute('inert')).toBe(true);
    expect(drawn.querySelector('a')?.closest('[inert]')).toBe(drawn);
  });

  it('draws in the theme it is handed, since an export is on paper whatever the app shows', async () => {
    const initialize = vi.spyOn(mermaid, 'initialize');
    render(<MermaidDiagram code={'flowchart TD\n  A --> B'} theme="light" fallback={null} />);
    await picture();
    expect(initialize.mock.lastCall?.[0].theme).toBe('neutral');
  });

  it('stays the source when the diagram cannot be drawn', async () => {
    const draw = vi.spyOn(mermaid, 'render');
    render(<MermaidDiagram code={'flowchart TD\n  A --> ['} theme="dark" fallback={<pre>source</pre>} />);
    await waitFor(() => expect(draw).toHaveBeenCalledOnce());
    await expect(draw.mock.results[0].value).rejects.toThrow();
    expect(screen.getByText('source')).toBeTruthy();
    expect(screen.queryByRole('img')).toBeNull();
  });
});
