// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { MAX_AREA_ELEMENTS, MAX_DOC_PATH, parseDraftSpot, parsePageMessage, type PageToViewer } from '../pageProtocol';

const RECT = { x: 10, y: 20, width: 30, height: 40 };

/** The message as the viewer reads it, narrowed to its type, or null. */
function read<T extends PageToViewer['type']>(type: T, fields: Record<string, unknown>): Extract<PageToViewer, { type: T }> | null {
  const message = parsePageMessage({ type, v: 1, ...fields });
  if (message && message.type !== type) throw new Error(`read ${message.type} for ${type}`);
  return message as Extract<PageToViewer, { type: T }> | null;
}

const pick = (anchor: unknown, fields: Record<string, unknown> = {}) => read('page:pick', { anchor, rect: RECT, ...fields });
const area = (anchor: unknown) => read('page:area', { anchor, rect: RECT });
const selection = (fields: Record<string, unknown>) => read('page:selection', fields)?.selection;

describe('parsePageMessage', () => {
  it('drops anything that is not a message it knows', () => {
    for (const data of [null, 'page:settled', [], {}, { type: 'page:nope' }, { type: 'widget:resize', height: 4 }]) {
      expect(parsePageMessage(data)).toBeNull();
    }
    expect(parsePageMessage({ type: 'page:settled', v: 1, extra: true })).toEqual({ type: 'page:settled' });
  });

  it('reads the path a hello names, and none it could not be', () => {
    expect(read('page:ready', { path: '/results/q3.html' })).toEqual({ type: 'page:ready', path: 'results/q3.html' });
    expect(read('page:ready', {})?.path).toBeNull();
    expect(read('page:ready', { path: 'a\u0000b' })?.path).toBeNull();
    expect(read('page:ready', { path: 'x'.repeat(1024) })?.path).toBe('x'.repeat(1024));
    expect(read('page:ready', { path: 'x'.repeat(1025) })?.path).toBeNull();
  });

  it('reads a link to another file, and none that names no path', () => {
    expect(read('page:open-file', { path: 'other/report.html', fragment: 'q3' }))
      .toEqual({ type: 'page:open-file', path: 'other/report.html', fragment: 'q3' });
    expect(read('page:open-file', { path: '', fragment: '' })).toBeNull();
    expect(read('page:open-file', { path: 'a\u0000b', fragment: '' })).toBeNull();
    expect(read('page:open-file', { path: 'x'.repeat(1025), fragment: '' })).toBeNull();
    expect(read('page:open-file', { path: 'a.html' })).toBeNull();
  });

  it('reads the address a frame\'s report names, and nothing of its list', () => {
    const doc = 'https://app.example.com/api/v1/wsfiles/g/t/r/next.html';
    expect(read('page:frame-loads', { urls: [doc], doc })).toEqual({ type: 'page:frame-loads', doc });
    expect(read('page:frame-loads', { urls: [doc] })).toBeNull();
    expect(read('page:frame-loads', { doc: 'x'.repeat(4097) })).toBeNull();
  });
});

describe('a box in the frame', () => {
  it('keeps a finite box and refuses what a viewport could not hold', () => {
    expect(read('page:area-drag', { rect: RECT })?.drag).toEqual({ rect: RECT, press: null });
    for (const rect of [null, [1, 2, 3, 4], { ...RECT, x: Number.NaN }, { ...RECT, y: Infinity }, { ...RECT, width: -1 }, { ...RECT, height: 2e6 }, { ...RECT, x: '10' }]) {
      expect(read('page:area-drag', { rect })).toBeNull();
    }
  });
});

describe('an element or text anchor', () => {
  it('keeps the known fields of the kind the message is for and drops the rest', () => {
    const anchor = { kind: 'element', path: '#tiles', label: 'Key numbers', point: { x: 0.25, y: 0.5 }, detail: 'x', onclick: 'y' };
    expect(pick(anchor)?.anchor).toEqual({ kind: 'element', path: '#tiles', label: 'Key numbers', point: { x: 0.25, y: 0.5 } });
  });

  it('refuses another kind than the message is for, a named spot included', () => {
    expect(pick({ kind: 'text', quote: 'Graphics' })).toBeNull();
    expect(pick({ kind: 'named', path: '#x' })).toBeNull();
  });

  it('needs words for a selection and a path or words for an element', () => {
    expect(selection({ anchor: { kind: 'text', path: '#seg' }, rect: RECT })).toBeUndefined();
    expect(pick({ kind: 'element', label: 'Only a label' })).toBeNull();
    expect(pick({ kind: 'element', quote: 'Revenue' })?.anchor).toEqual({ kind: 'element', quote: 'Revenue' });
  });

  it('strips control characters and treats blank text as absent', () => {
    expect(selection({ anchor: { kind: 'text', quote: '\u0000Data\u0007 Center ', label: ' \u0001 ' }, rect: RECT })?.anchor).toEqual({
      kind: 'text',
      quote: 'Data Center',
    });
  });

  it('cuts long text to the API limit without leaving half a surrogate pair', () => {
    const long = pick({ kind: 'element', path: '#a', label: 'x'.repeat(400) })?.anchor;
    expect(long?.label).toHaveLength(300);
    expect(long?.label?.endsWith('…')).toBe(true);

    // 298 plain characters, then an emoji whose high surrogate would end the cut.
    const label = `${'x'.repeat(298)}\u{1F600}tail`;
    expect(pick({ kind: 'element', path: '#a', label })?.anchor.label).toBe(`${'x'.repeat(298)}…`);
  });

  it('keeps where words sat on their PDF page, and drops a place off it', () => {
    const rect = { x: 0.18, y: 0.34, w: 0.2, h: 0.016 };
    expect(selection({ anchor: { kind: 'text', page: 3, quote: 'revenue growth', rect }, rect: RECT })?.anchor)
      .toEqual({ kind: 'text', page: 3, quote: 'revenue growth', rect });
    expect(selection({ anchor: { kind: 'text', page: 3, quote: 'revenue growth', rect: { ...rect, y: 1.4 } }, rect: RECT })?.anchor)
      .toEqual({ kind: 'text', page: 3, quote: 'revenue growth' });
  });

  it('drops a point outside the element', () => {
    expect(pick({ kind: 'element', path: '#a', point: { x: 1.5, y: 0.5 } })?.anchor).toEqual({ kind: 'element', path: '#a' });
  });
});

describe('an area anchor', () => {
  const parts = [
    { path: '#grid > div:nth-of-type(1)', label: 'Revenue', quote: 'Revenue $46.7B' },
    { path: '#grid > div:nth-of-type(2)', label: 'Gross margin', quote: 'Gross margin 72.4%' },
  ];
  const anchor = {
    kind: 'area', label: 'Revenue, Gross margin', elements: parts, count: 5,
    point: { x: 1, y: 1 }, rect: { x: 0.1, y: 0.2, w: 0.5, h: 0.1 },
  };

  it('keeps its parts, its count, its pin’s point and where it sat, and none of an element’s fields', () => {
    // The file the bridge read it on is the comment's own `path`, not the anchor's.
    expect(area({ ...anchor, page_path: 'index.html', path: '#grid', quote: 'x', onclick: 'y' })?.anchor).toEqual(anchor);
    expect(area({ ...anchor, point: { x: 1.5, y: 1 } })?.anchor.point).toBeUndefined();
  });

  it('refuses an area of fewer than two parts or more than the API lists, or one counting fewer than it lists', () => {
    const many = (n: number) => Array.from({ length: n }, (_, i) => ({ path: `#p${i}` }));
    expect(area({ ...anchor, elements: parts.slice(0, 1), count: 1 })).toBeNull();
    expect(area({ ...anchor, elements: many(MAX_AREA_ELEMENTS + 1), count: MAX_AREA_ELEMENTS + 1 })).toBeNull();
    // Parts picked one by one are each listed, past the 8 a drag lists.
    expect(area({ ...anchor, elements: many(MAX_AREA_ELEMENTS), count: MAX_AREA_ELEMENTS })?.anchor.elements).toHaveLength(MAX_AREA_ELEMENTS);
    for (const count of [1, 501, 2.5]) expect(area({ ...anchor, count })).toBeNull();
    expect(area({ ...anchor, elements: 'two' })).toBeNull();
  });

  it('refuses the whole area for a part it could not find again, rather than a smaller one the reader never drew', () => {
    expect(area({ ...anchor, elements: [...parts, { label: 'Only a label' }] })).toBeNull();
    expect(area({ ...anchor, elements: [...parts, 'junk'] })).toBeNull();
  });

  it('cuts each part’s text to the API’s limits and drops a rect outside the page', () => {
    const long = area({ ...anchor, elements: [{ path: '#a', label: 'x'.repeat(400) }, parts[1]] })?.anchor;
    expect(long?.kind === 'area' && long.elements[0].label).toHaveLength(300);
    for (const rect of [{ x: 1.2, y: 0, w: 0.1, h: 0.1 }, { x: 0, y: 0, w: Number.NaN, h: 0.1 }, { x: 0, y: 0, w: 0.1 }, 'top']) {
      const read = area({ ...anchor, rect })?.anchor;
      expect(read?.count).toBe(5);
      expect(read?.rect).toBeUndefined();
    }
  });

  it('is read only as an area, and an area only where one is asked for', () => {
    expect(pick(anchor)).toBeNull();
    expect(area({ ...anchor, kind: 'element' })).toBeNull();
  });
});

describe('page:area and page:area-drag', () => {
  const anchor = { kind: 'area', elements: [{ path: '#a' }, { path: '#b' }], count: 2 };

  it('read an area like a pick, with the press it began with', () => {
    expect(read('page:area', { anchor, rect: RECT, press: 4 })).toEqual({ type: 'page:area', anchor, rect: RECT, title: null, press: 4, extend: false });
    // A modifier click's parts replace the draft's rather than open a new box; only a true flag says so.
    expect(read('page:area', { anchor, rect: RECT, extend: true })?.extend).toBe(true);
    expect(read('page:area', { anchor, rect: RECT, extend: 'yes' })?.extend).toBe(false);
    expect(read('page:area', { anchor })).toBeNull();
    expect(area({ kind: 'element', path: '#a' })).toBeNull();
  });

  it('read the rectangle being dragged, and its end', () => {
    expect(read('page:area-drag', { rect: RECT, press: 4 })?.drag).toEqual({ rect: RECT, press: 4 });
    expect(read('page:area-drag', { clear: true })).toEqual({ type: 'page:area-drag', drag: null });
    expect(read('page:area-drag', { rect: { ...RECT, width: -2 } })).toBeNull();
  });
});

describe('page:hover', () => {
  it('reads the box and its label, and clears on clear', () => {
    expect(read('page:hover', { rect: RECT, label: 'Revenue' })?.hover).toEqual({ rect: RECT, label: 'Revenue', word: false });
    expect(read('page:hover', { rect: RECT, label: null })?.hover).toEqual({ rect: RECT, label: null, word: false });
    expect(read('page:hover', { clear: true, rect: RECT })?.hover).toBeNull();
    expect(read('page:hover', { rect: 'nowhere' })).toBeNull();
  });

  it('reads a word under the pointer, which carries no label', () => {
    expect(read('page:hover', { rect: RECT, word: true, label: 'Revenue' })?.hover).toEqual({ rect: RECT, label: null, word: true });
    expect(read('page:hover', { rect: RECT, word: 'yes' })?.hover?.word).toBe(false);
  });
});

describe('page:pick and page:selection', () => {
  it('need both a trusted anchor and a box', () => {
    expect(pick({ kind: 'element', path: '#a' })).toEqual({
      type: 'page:pick', anchor: { kind: 'element', path: '#a' }, rect: RECT, title: null, press: null, extend: false,
    });
    expect(read('page:pick', { anchor: { kind: 'element', path: '#a' } })).toBeNull();
  });

  it('keeps the document title a pick names, for the comment it starts', () => {
    const at = { kind: 'element', path: '#a' };
    expect(pick(at, { title: '  Q3 margins\u0007 ' })?.title).toBe('Q3 margins');
    expect(pick(at, { title: 'x'.repeat(400) })?.title).toHaveLength(300);
    for (const title of ['', '   ', 7, null]) expect(pick(at, { title })?.title).toBeNull();
    expect(selection({ anchor: { kind: 'text', quote: 'Graphics' }, rect: RECT, title: 'Q3' })).toMatchObject({ title: 'Q3' });
  });

  it('keeps the number of the press a click ended, and no other kind of number', () => {
    const at = { kind: 'element', path: '#a' };
    expect(pick(at, { press: 7 })?.press).toBe(7);
    for (const press of [0, -1, 1.5, '7', Number.MAX_VALUE, null]) expect(pick(at, { press })?.press).toBeNull();
    expect(read('page:press', { press: 3 })).toEqual({ type: 'page:press', press: 3 });
    expect(read('page:press', {})).toBeNull();
  });

  it('tells a cleared selection from one not to trust', () => {
    expect(read('page:selection', { clear: true })).toEqual({ type: 'page:selection', selection: null });
    expect(selection({ anchor: { kind: 'text', quote: 'Graphics' }, rect: RECT })).toEqual({
      anchor: { kind: 'text', quote: 'Graphics' },
      rect: RECT,
      title: null,
      press: null,
      compose: false,
    });
    expect(read('page:selection', { anchor: { kind: 'text' }, rect: RECT })).toBeNull();
  });

  it('reads words picked in comment mode, with their press and where the pin stands', () => {
    const anchor = { kind: 'text', quote: 'Data Center', label: 'Segment revenue', point: { x: 0.9, y: 0.5 } };
    expect(selection({ anchor, rect: RECT, press: 3, compose: true })).toEqual({ anchor, rect: RECT, title: null, press: 3, compose: true });
    // Only a true flag opens the box; anything else is a selection the chip offers.
    expect(selection({ anchor, rect: RECT, press: 3, compose: 'yes' })).toMatchObject({ press: 3, compose: false });
    expect(selection({ anchor, rect: RECT, press: '3', compose: true })).toMatchObject({ press: null, compose: true });
  });
});

describe('page:positions', () => {
  it('keeps each item with an id, with null for one not on the page or not trusted', () => {
    const items = [{ id: 'a', rect: RECT }, { id: 'b', rect: null }, { id: 'c', rect: { x: 'bad' } }, { rect: RECT }, 'junk'];
    expect(read('page:positions', { items })?.items).toEqual([{ id: 'a', rect: RECT }, { id: 'b', rect: null }, { id: 'c', rect: null }]);
  });

  it('refuses a message without a list', () => {
    expect(read('page:positions', { items: { a: RECT } })).toBeNull();
  });

  it('keeps where a spot\'s pin goes, and drops one it cannot trust or one with no spot', () => {
    const pin = { x: 120, y: 40 };
    expect(read('page:positions', { items: [{ id: 'a', rect: { ...RECT, pin } }] })?.items).toEqual([{ id: 'a', rect: { ...RECT, pin } }]);
    expect(read('page:positions', { items: [{ id: 'a', rect: { ...RECT, pin: { x: 'bad' } } }] })?.items).toEqual([{ id: 'a', rect: RECT }]);
    expect(read('page:positions', { items: [{ id: 'a', rect: null }] })?.items).toEqual([{ id: 'a', rect: null }]);
  });

  it('keeps where the pin on selected words goes from the start, which a kept draft keeps too', () => {
    const pin = { x: 120, y: 40 };
    const words = { kind: 'text', quote: 'market platform' };
    expect(read('page:selection', { anchor: words, rect: { ...RECT, pin }, compose: true, press: 1 })?.selection?.rect).toEqual({ ...RECT, pin });
    expect(parseDraftSpot({ anchor: words, rect: { ...RECT, pin } })?.rect).toEqual({ ...RECT, pin });
  });

  it('keeps where each part of an area shows, and drops parts it cannot trust rather than the spot', () => {
    const parts = [RECT, { ...RECT, x: 50 }];
    expect(read('page:positions', { items: [{ id: 'a', rect: RECT, parts }] })?.items).toEqual([{ id: 'a', rect: RECT, parts }]);
    for (const bad of [[{ x: 'bad' }], 'junk', []]) {
      expect(read('page:positions', { items: [{ id: 'a', rect: RECT, parts: bad }] })?.items).toEqual([{ id: 'a', rect: RECT }]);
    }
  });
});

describe('page:loads', () => {
  const path = 'reports/index.html';

  it('keeps the names it can use and loses only the odd ones', () => {
    const bad = ['x'.repeat(MAX_DOC_PATH + 1), 'a\u0000b', '', 7];
    expect(read('page:loads', { path, paths: ['data/a.csv', ...bad] })?.paths).toEqual(['data/a.csv']);
  });

  it('holds no more than the server takes', () => {
    const paths = Array.from({ length: 501 }, (_, i) => `f${i}`);
    expect(read('page:loads', { path, paths })?.paths).toHaveLength(500);
  });

  // There is nowhere to file a report that does not say which file it is for.
  it('takes no report without the file it is for', () => {
    expect(read('page:loads', { paths: ['data/a.csv'] })).toBeNull();
    expect(read('page:loads', { path: 'a\u0000b', paths: ['data/a.csv'] })).toBeNull();
    expect(read('page:loads', { path: '/reports/index.html', paths: [] })?.path).toBe(path);
  });
});

describe('page:key', () => {
  it('knows Esc and C only', () => {
    expect(read('page:key', { key: 'Escape' })?.key).toBe('Escape');
    expect(read('page:key', { key: 'c' })?.key).toBe('c');
    expect(read('page:key', { key: 'Enter' })).toBeNull();
    expect(read('page:key', {})).toBeNull();
  });
});

describe('page:scroll', () => {
  it('reads where the scroll stands and whether it is still moving', () => {
    expect(read('page:scroll', { x: 0, y: 720, moving: true })).toEqual({ type: 'page:scroll', x: 0, y: 720, moving: true });
    expect(read('page:scroll', { x: 0, y: 720, moving: false })?.moving).toBe(false);
  });

  it('refuses a report that does not say whether it stopped', () => {
    for (const fields of [{ x: 0, y: 720 }, { x: 0, y: 720, moving: 'no' }, { x: 0, y: Infinity, moving: false }, { y: 720, moving: false }]) {
      expect(read('page:scroll', fields)).toBeNull();
    }
  });
});

describe('page:ground', () => {
  it('keeps a colour as the browser computes one, and null for no ground', () => {
    expect(read('page:ground', { color: 'rgb(14, 17, 22)' })?.color).toBe('rgb(14, 17, 22)');
    expect(read('page:ground', { color: 'rgba(255, 255, 255, 0.5)' })?.color).toBe('rgba(255, 255, 255, 0.5)');
    expect(read('page:ground', { color: null })).toEqual({ type: 'page:ground', color: null });
  });

  it('does not trust anything else into a style', () => {
    for (const color of ['red', 'rgb(0, 0, 0); background-image: url(x)', 'url(https://example.com/x.png)', undefined]) {
      expect(read('page:ground', { color })).toBeNull();
    }
  });
});

describe('lines and cells, as the API takes them', () => {
  it('keeps lines that start at 1 and run forwards, and refuses the rest', () => {
    expect(pick({ kind: 'block', lines: '7-9' })?.anchor).toMatchObject({ lines: '7-9' });
    for (const lines of ['0', '0-3', '14-7']) expect(pick({ kind: 'block', lines })).toBeNull();
  });

  it('keeps a range within a sheet, and refuses one past its last column or row', () => {
    expect(pick({ kind: 'cells', ranges: [{ range: 'XFD1048576' }] })?.anchor).toMatchObject({ ranges: [{ range: 'XFD1048576' }] });
    for (const range of ['A0', 'XFE1', 'A1:A1048577']) expect(pick({ kind: 'cells', ranges: [{ range }] })).toBeNull();
  });
});

describe('boxes on a picture, as the API takes them', () => {
  const box = { x: 0.1, y: 0.2, w: 0.3, h: 0.4 };

  it('keeps boxes and points, on pages or on none', () => {
    expect(pick({ kind: 'region', boxes: [box, { x: 0.5, y: 0.5, w: 0, h: 0 }] })?.anchor).toEqual({
      kind: 'region', boxes: [box, { x: 0.5, y: 0.5, w: 0, h: 0 }],
    });
    expect(pick({ kind: 'region', boxes: [{ page: 2, ...box }, { page: 3, ...box }] })?.anchor).toMatchObject({ boxes: [{ page: 2 }, { page: 3 }] });
  });

  it('keeps the words a picked block holds, cut to the limit, and none on a point', () => {
    expect(pick({ kind: 'region', boxes: [{ page: 1, ...box, quote: '  Revenue rose 12%.  ' }] })?.anchor).toEqual({
      kind: 'region', boxes: [{ page: 1, ...box, quote: 'Revenue rose 12%.' }],
    });
    const long = pick({ kind: 'region', boxes: [{ ...box, quote: 'x'.repeat(2500) }] })?.anchor;
    expect(long?.kind === 'region' && long.boxes[0]?.quote).toHaveLength(2000);
    expect(pick({ kind: 'region', boxes: [{ x: 0.5, y: 0.5, w: 0, h: 0, quote: 'words' }] })).toBeNull();
  });

  it('never takes a picture from the page: the app writes it', () => {
    expect(pick({ kind: 'region', boxes: [{ ...box, picture: '../secret.png' }] })?.anchor).toEqual({ kind: 'region', boxes: [box] });
  });

  it('refuses a box past its edge, half a point, and boxes on pages and off them', () => {
    expect(pick({ kind: 'region', boxes: [{ x: 0.9, y: 0, w: 0.2, h: 0.1 }] })).toBeNull();
    expect(pick({ kind: 'region', boxes: [{ x: 0.1, y: 0.1, w: 0.2, h: 0 }] })).toBeNull();
    expect(pick({ kind: 'region', boxes: [{ page: 1, ...box }, box] })).toBeNull();
    expect(pick({ kind: 'region', boxes: [] })).toBeNull();
  });
});
