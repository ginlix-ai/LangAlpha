const $ = (id) => document.getElementById(id);
const boot = JSON.parse($('published').textContent);
let quotes, lastSession;
const escapeHtml = (s) =>
  String(s)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
const copy = (v) => structuredClone(v);
const fmt = (n, digits = 2) => (n == null ? '—' : n.toFixed(digits));
const delta = (n) => (n > 0 ? '+' : '') + fmt(n, Math.abs(n) < 0.05 ? 2 : 1) + '%';
const sign = (n) => (n >= 0 ? 'up' : 'down');
const tone = (n) => (n >= 0 ? 'var(--green)' : 'var(--red)');
const ink = 'var(--ink)',
  edge = 'var(--edge)',
  muted = 'var(--sub)',
  amber = 'var(--amber)',
  blue = 'var(--blue)';
const icons = {
  edit: 'M4 16L16 4l4 4L8 20H4zM13 7l4 4',
  plus: 'M12 4v16M4 12h16',
  star: 'M12 3l3 6 7 1-5 5 1 7-6-3-6 3 1-7-5-5 7-1z',
  spark: 'M10 3Q10 12 1 12Q10 12 10 21Q10 12 19 12Q10 12 10 3M19 2v6m-3-3h6',
  grid: 'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
  stack: 'M3 4h18v7H3zM3 15h18v5H3z',
};
function icon(name) {
  return (
    '<svg width="14" height="14" viewBox="0 0 24 24" fill="' +
    (name === 'star' ? 'currentColor' : 'none') +
    '" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round" stroke-linecap="round"><path d="' +
    icons[name] +
    '"/></svg>'
  );
}
function button(action, label, cls = '', disabled = false) {
  return (
    '<button data-act="' +
    action +
    '" class="' +
    cls +
    '" ' +
    (disabled ? 'disabled' : '') +
    '>' +
    label +
    '</button>'
  );
}
function select(key, options, current, label) {
  return (
    '<select data-field="' +
    key +
    '" aria-label="' +
    label +
    '">' +
    Object.entries(options)
      .map(
        ([value, text]) =>
          '<option value="' +
          value +
          '" ' +
          (value === String(current) ? 'selected' : '') +
          '>' +
          text +
          '</option>',
      )
      .join('') +
    '</select>'
  );
}
const symbolOptions = Object.fromEntries(symbols.map((s) => [s, s]));
const widths = { 21: '1M', 63: '3M', 126: '6M' };

// Edits belong to this browser's copy of this publication. A new CLI edition
// starts from its own embedded library, never an older browser override.
const edition = $('published').textContent + JSON.stringify(exampleDraft) + previewOnly;
let hash = 0;
for (const c of edition) hash = (Math.imul(hash, 31) + c.charCodeAt(0)) | 0;
const storageKey = 'market-layout-demo-v1:' + hash;
let library = boot,
  preferred = boot[0]?.layout.name,
  ticker = 'NVDA',
  end;
let saved = false;
try {
  const state = JSON.parse(localStorage.getItem(storageKey));
  if (state && state.library.length > 0 && state.library.length <= 20) {
    for (const item of state.library) {
      validate(item.layout);
      item.history.forEach(validate);
      if (!Number.isInteger(item.version)) throw Error('Bad version');
    }
    library = state.library;
    preferred = state.preferred;
    saved = true;
  }
} catch {
  /* Sandboxed viewers can keep the session in memory. */
}
function persist() {
  try {
    localStorage.setItem(storageKey, JSON.stringify({ library, preferred }));
    saved = true;
  } catch {
    saved = false;
  }
}
let active = Math.max(
  0,
  library.findIndex((item) => item.layout.name === preferred),
);
let draft = previewOnly ? copy(exampleDraft) : null;
let editing = false,
  raw = false,
  revising = previewOnly && library.some((i) => i.layout.name === draft.name);
if (revising) active = library.findIndex((i) => i.layout.name === draft.name);
let message = '',
  range = null;
const current = () => draft ?? library[active].layout;
const livePanes = [];
const explanations = {
  price: 'Open, high, low and close per session.',
  breakout:
    'The upper and lower lines use the preceding N sessions. A triangle marks a close above the prior high.',
  strength: 'N-session return minus the benchmark return, in percentage points.',
  volume: 'Volume divided by the previous N sessions’ average. An amber bar is at least twice the average.',
  index: 'Both lines start at zero. Blue follows the pane symbol and amber follows the benchmark.',
  correlation: 'Pearson correlation of the last N daily returns.',
  drawdown: 'Decline from the highest close in the displayed window.',
  volatility: 'Sample standard deviation of the last N daily returns, annualized using 252 sessions.',
};
function render(replaying = false) {
  const layout = current(),
    entry = library[active];
  $('actions').innerHTML =
    button('edit', icon('edit') + ' Edit', '', !!draft) +
    button('new', icon('plus') + ' New layout', 'solid', !!draft);
  $('tabs').innerHTML =
    library
      .map(({ layout: l }, i) =>
        button(
          'open:' + i,
          (preferred === l.name ? icon('star') : '') + escapeHtml(l.name),
          'tab ' + (!draft && i === active ? 'selected' : ''),
          !!draft,
        ),
      )
      .join('') +
    (!draft
      ? button(
          'default',
          preferred === layout.name ? 'Default' : 'Set default',
          'gap plain muted',
          preferred === layout.name,
        )
      : '');
  $('draftbar').hidden = !draft;
  $('draftbar').innerHTML = !draft
    ? ''
    : '<div class="row amber">' +
      icon('spark') +
      '<b>' +
      escapeHtml(draft.name) +
      '</b> · Preview</div><div class="row">' +
      (editing ? '' : button('customize', 'Edit')) +
      (entry ? button('cancel', 'Cancel', 'plain') : '') +
      button('publish', revising ? 'Publish v' + (entry.version + 1) : 'Publish layout', 'solid') +
      '</div>';
  $('notice').textContent = message;
  $('split').classList.toggle('editing', editing);
  const bar = quotes[ticker][end - 1],
    move = (bar.close / quotes[ticker][end - 2].close - 1) * 100;
  $('ticket').innerHTML =
    '<div class="row">' +
    select('ticker', symbolOptions, ticker, 'Selected symbol').replace('<select', '<select id="ticker"') +
    '<span class="value">' +
    fmt(bar.close) +
    '</span><span class="mono ' +
    sign(move) +
    '">' +
    delta(move) +
    '</span><small>1D</small></div>' +
    '<div class="switch">' +
    Object.entries(widths)
      .map(([n, label]) =>
        button('range:' + n, label, 'range ' + (+n === (range ?? layout.sessions) ? 'active' : '')),
      )
      .join('') +
    '</div>';
  if (!replaying) {
    $('time').innerHTML =
      '<span id="date"></span><input aria-label="Replay through session" type="range" min="230" max="' + lastSession + '" value="' +
      end +
      '" id="replay">' +
      button('step', 'Next bar →');
    $('replay').oninput = (e) => {
      end = +e.target.value;
      render(true);
    };
  }
  $('time').querySelector('button').disabled = end === lastSession;
  if (!replaying || !editing) {
    $('rail').innerHTML = editing ? '<div id="editor">' + editor() + '</div>' : watchlist();
  }
  $('footer').innerHTML =
    '<span>' +
    (draft
      ? 'Draft · Changes are private'
      : escapeHtml(layout.name) +
        ' · v' +
        entry.version +
        (saved ? ' · Saved locally' : ' · Local prototype')) +
    '</span>' +
    '<div class="row">' +
    (!draft && entry.history.length ? button('undo', 'Restore v' + (entry.version - 1), 'plain') : '') +
    button('export', 'Export JSON', 'plain') +
    '</div>';
  draw();
}
function watchlist() {
  const available =
    exampleDraft && (!library.some((i) => i.layout.name === exampleDraft.name) || previewOnly);
  const offer =
    available && !draft
      ? '<div id="proposal"><div class="row">' +
        icon('spark') +
        ' Agent draft</div><h3>' +
        escapeHtml(exampleDraft.name) +
        '</h3><p>' +
        exampleDraft.panes
          .map((p) => studies[p.study] + (p.benchmark ? ' vs ' + p.benchmark : ''))
          .join(' · ') +
        '</p>' +
        button('preview', 'Preview layout →') +
        '</div>'
      : '';
  const notes = [...new Set(current().panes.map((p) => p.study))]
    .map((k) => '<p><b>' + studies[k] + '</b> ' + explanations[k] + '</p>')
    .join('');
  return (
    '<div class="line"><h3>Watchlist</h3><small>1D change</small></div><div id="watch">' +
    symbols
      .map((s) => {
        const a = quotes[s].slice(end - 30, end).map((b) => b.close),
          lo = Math.min(...a),
          hi = Math.max(...a);
        const move = 100 * (a.at(-1) / a.at(-2) - 1);
        const spark =
          '<svg width="44" height="20" viewBox="0 0 44 20" preserveAspectRatio="none">' +
          path(
            a,
            (i) => 1 + (42 * i) / 29,
            (v) => 18 - (16 * (v - lo)) / (hi - lo),
            tone(move),
            1.25,
          ) +
          '</svg>';
        return button(
          'ticker:' + s,
          s + spark + '<span class="mono ' + sign(move) + '">' + delta(move) + '</span>',
          'watch ' + (s === ticker ? 'active' : ''),
        );
      })
      .join('') +
    '</div>' +
    offer +
    '<details><summary>Study formulas</summary>' +
    notes +
    '</details>'
  );
}
function editor() {
  const tabs =
    '<div class="line"><h3>Layout editor</h3>' +
    button('raw', raw ? 'Show controls' : 'Edit JSON') +
    '</div>';
  if (raw)
    return (
      tabs +
      '<textarea id="spec" aria-label="Layout JSON" spellcheck="false">' +
      escapeHtml(JSON.stringify(draft, null, 2)) +
      '</textarea><div id="error" role="alert"></div>' +
      button('apply', 'Apply to preview')
    );
  const bindings = { $symbol: 'Selected', ...symbolOptions };
  return (
    tabs +
    '<label>Layout name<input id="name" maxlength="38" value="' +
    escapeHtml(draft.name) +
    '"></label>' +
    '<div class="row">' +
    ['stack', 'grid']
      .map((k) =>
        button(
          'style:' + k,
          icon(k) + (k === 'grid' ? ' Grid' : ' Stack'),
          draft.arrangement === k ? 'active' : '',
        ),
      )
      .join('') +
    '</div>' +
    draft.panes
      .map(
        (p, i) =>
          '<div class="editpane"><div>' +
          select('study:' + i, studies, p.study, 'Study ' + (i + 1)) +
          button('up:' + i, '↑', '', i === 0) +
          button('remove:' + i, '×', '', draft.panes.length === 1) +
          '</div>' +
          '<div class="row"><label>Symbol' +
          select('symbol:' + i, bindings, p.symbol, 'Symbol ' + (i + 1)) +
          '</label>' +
          (p.benchmark
            ? '<label>Compare' +
              select('benchmark:' + i, symbolOptions, p.benchmark, 'Benchmark ' + (i + 1)) +
              '</label>'
            : '') +
          (p.period
            ? '<label>Sessions<input data-field="period:' +
              i +
              '" type="number" min="3" max="100" value="' +
              p.period +
              '"></label>'
            : '') +
          '</div></div>',
      )
      .join('') +
    '<div class="buttons">' +
    button('add', '+ Add pane', '', draft.panes.length === 4) +
    (revising ? button('duplicate', 'Save as copy') : '') +
    '</div><div id="error" role="alert"></div><small>Selected follows the ticker. A named symbol stays pinned.</small>'
  );
}
function startDraft(layout, edit, revision = false) {
  draft = copy(layout);
  revising = revision;
  editing = edit;
  raw = false;
  range = null;
}
function finish() {
  draft = null;
  editing = false;
  revising = false;
  raw = false;
  range = null;
}
function commit(layout, revision) {
  library = publish(library, layout, revision);
  active = library.findIndex((item) => item.layout.name === layout.name);
  preferred ??= layout.name;
  finish();
  persist();
  message =
    (revision ? 'Updated ' : 'Published ') +
    layout.name +
    (saved ? ' · Available across symbols' : ' · Session only');
}
function readEditor() {
  if (raw) return validate(JSON.parse($('spec').value));
  return validate({ ...draft, name: $('name')?.value.trim() ?? draft.name });
}
function report(error) {
  const target = $('error') || $('notice');
  target.textContent = error.message;
}
document.addEventListener('click', (e) => {
  const target = e.target.closest('[data-act]');
  if (!target) return;
  const [action, arg] = target.dataset.act.split(':');
  const item = library[active];
  message = '';
  try {
    if (raw && ['ticker', 'step', 'range', 'export'].includes(action)) draft = readEditor();
    switch (action) {
      case 'open':
        active = +arg;
        range = null;
        break;
      case 'ticker':
        ticker = arg;
        break;
      case 'step':
        end = Math.min(lastSession, end + 1);
        break;
      case 'range':
        if (draft) draft.sessions = +arg;
        else range = +arg;
        break;
      case 'default':
        preferred = item.layout.name;
        persist();
        message = saved ? 'Default saved for this browser.' : 'Default for this session.';
        break;
      case 'edit':
        startDraft({ ...item.layout, sessions: range ?? item.layout.sessions }, true, true);
        break;
      case 'preview': {
        const index = library.findIndex((i) => i.layout.name === exampleDraft.name);
        if (index >= 0) active = index;
        startDraft(exampleDraft, false, index >= 0);
        break;
      }
      case 'customize':
        editing = true;
        break;
      case 'new':
        startDraft(
          {
            name: 'New layout',
            arrangement: 'stack',
            sessions: 63,
            panes: [{ study: 'price', symbol: '$symbol' }],
          },
          true,
        );
        break;
      case 'duplicate':
        revising = false;
        draft.name = draft.name.slice(0, 32) + ' copy';
        break;
      case 'cancel':
        finish();
        break;
      case 'publish': {
        const layout = readEditor();
        commit(layout, revising && layout.name === item.layout.name);
        break;
      }
      case 'undo':
        commit(item.history[0], true);
        break;
      case 'apply':
      case 'raw':
        draft = readEditor();
        raw = !raw;
        break;
      case 'style':
        draft.arrangement = arg;
        break;
      case 'add':
        draft.panes.push({ study: 'drawdown', symbol: '$symbol' });
        break;
      case 'remove':
        draft.panes.splice(+arg, 1);
        break;
      case 'up':
        draft.panes.splice(+arg - 1, 0, draft.panes.splice(+arg, 1)[0]);
        break;
      case 'export': {
        const download = document.createElement('a');
        const json = JSON.stringify(current(), null, 2);
        download.href = URL.createObjectURL(new Blob([json], { type: 'application/json' }));
        download.download = 'layout.json';
        download.click();
        setTimeout(() => URL.revokeObjectURL(download.href), 1000);
        return;
      }
    }
    render();
  } catch (error) {
    report(error);
  }
});
document.addEventListener('input', (e) => {
  if (e.target.id === 'name') {
    draft.name = e.target.value;
    $('draftbar').querySelector('b').textContent = draft.name;
    const update = revising && draft.name.trim() === library[active].layout.name;
    $('draftbar').querySelector('.solid').textContent = update
      ? 'Publish v' + (library[active].version + 1)
      : 'Publish layout';
  }
});
document.addEventListener('change', (e) => {
  const field = e.target.dataset.field;
  if (!field) return;
  const [key, index] = field.split(':'),
    value = e.target.value;
  try {
    if (key === 'ticker') {
      if (raw) draft = readEditor();
      ticker = value;
    } else {
      const pane = draft.panes[+index];
      if (key === 'period' && (!Number.isInteger(+value) || +value < 3 || +value > 100)) {
        e.target.value = pane.period;
        throw Error('Choose a whole number from 3 to 100.');
      }
      pane[key] = key === 'period' ? +value : value;
      if (needsBenchmark(pane.study)) pane.benchmark ??= 'QQQ';
      else delete pane.benchmark;
      if (needsPeriod(pane.study)) pane.period ??= 20;
      else delete pane.period;
    }
    render();
  } catch (error) {
    report(error);
  }
});

function path(values, x, y, color, width = 1.6, dash = '') {
  let d = '',
    start = true;
  values.forEach((v, i) => {
    if (v == null) {
      start = true;
      return;
    }
    d += (start ? 'M' : 'L') + x(i).toFixed(2) + ',' + y(v).toFixed(2);
    start = false;
  });
  return (
    '<path d="' +
    d +
    '" stroke="' +
    color +
    '" stroke-width="' +
    width +
    '" stroke-dasharray="' +
    dash +
    '" stroke-linecap="round" stroke-linejoin="round" fill="none"/>'
  );
}
function line(x, y, x2, y2, color = edge, dash = '') {
  return (
    '<line x1="' +
    x +
    '" y1="' +
    y +
    '" x2="' +
    x2 +
    '" y2="' +
    y2 +
    '" stroke="' +
    color +
    '" stroke-dasharray="' +
    dash +
    '"/>'
  );
}
function box(x, y, w, h, color, opacity = 1) {
  return (
    '<rect x="' +
    x +
    '" y="' +
    y +
    '" width="' +
    w +
    '" height="' +
    h +
    '" fill="' +
    color +
    '" opacity="' +
    opacity +
    '"/>'
  );
}
function text(x, y, s, color = muted, anchor = 'end') {
  return (
    '<text x="' + x + '" y="' + y + '" fill="' + color + '" text-anchor="' + anchor + '">' + s + '</text>'
  );
}
function showValues(index) {
  const i = index ?? livePanes[0].rows.length - 1;
  for (const pane of livePanes) {
    const { rows, x, y, unit, candles, bars, read, cursor, study } = pane;
    const r = rows[i],
      b = bars[i];
    if (candles) {
      read.textContent =
        index != null && pane.width > 300
          ? 'O ' + fmt(b.open) + '  H ' + fmt(b.high) + '  L ' + fmt(b.low) + '  C ' + fmt(b.close)
          : index != null
            ? 'Close ' + fmt(b.close)
            : study === 'breakout'
              ? 'High ' + fmt(r.upper) + ' · Low ' + fmt(r.lower)
              : 'Close ' + fmt(b.close);
    } else {
      read.textContent = fmt(r.value) + unit + (r.other != null ? ' / ' + fmt(r.other) + '%' : '');
    }
    cursor.innerHTML =
      index == null
        ? ''
        : line(x(i), 4, x(i), pane.height - 17, muted, '3 3') +
          (r.value == null
            ? ''
            : '<circle cx="' +
              x(i) +
              '" cy="' +
              y(r.value) +
              '" r="3" fill="' +
              ink +
              '" stroke="var(--paper)"/>');
  }
  $('date').textContent = livePanes[0].bars[i].date;
}
function paint(spec, element, count, height) {
  const { study, benchmark, period } = spec;
  const symbol = spec.symbol === '$symbol' ? ticker : spec.symbol;
  const bars = quotes[symbol].slice(end - count, end);
  const rows = compute(spec, ticker, quotes, end, count);
  const candles = study === 'price' || study === 'breakout',
    isVolume = study === 'volume';
  const unit = study === 'strength' ? ' pp' : isVolume ? '×' : study === 'correlation' || candles ? '' : '%';
  const label = studies[study] + (period ? ' · ' + period : '') + (benchmark ? ' vs ' + benchmark : '');
  element.innerHTML =
    '<div class="panehead"><div class="row">' +
    (spec.symbol === '$symbol' ? '' : '<span class="pin">◆ ' + symbol + '</span>') +
    '<b>' +
    label +
    '</b></div><span class="read"></span></div><div class="plot"></div>';
  const el = element.querySelector('.plot'),
    w = el.clientWidth,
    right = w - (candles ? 49 : 38);
  const domain = candles ? bars.flatMap((b) => [b.low, b.high]) : [0];
  rows.forEach((r) => domain.push(r.value, r.other, r.upper, r.lower));
  const extents = domain.filter(Number.isFinite),
    min = Math.min(...extents),
    max = Math.max(...extents);
  const pad = (max - min || 1) * 0.1,
    lo = isVolume ? 0 : min - pad,
    hi = max + pad;
  const dx = (right - 3) / count,
    x = (i) => 3 + dx * (i + 0.5);
  const y = (v) => 6 + ((height - 23) * (hi - v)) / (hi - lo);
  const ticks = height > 150 ? 4 : 2;
  let body = '';
  for (let i = 0; i <= ticks; i++) {
    const p = min + ((max - min) * i) / ticks;
    if (i > 0 && min === max) continue;
    body +=
      line(0, y(p), right, y(p)) +
      text(w - 1, y(p) + 3, fmt(p, candles ? 1 : study === 'correlation' ? 2 : 1));
  }
  const labels = w < 310 ? 3 : 5;
  for (let i = 0; i < labels; i++) {
    const j = Math.round(((count - 1) * i) / (labels - 1));
    body +=
      line(x(j), 5, x(j), height - 17, edge, '2 4') +
      text(
        x(j),
        height - 3,
        bars[j].date.slice(5).replace('-', '/'),
        muted,
        i === 0 ? 'start' : i === labels - 1 ? 'end' : 'middle',
      );
  }
  if (candles) {
    if (study === 'breakout') {
      const up = rows.map((r) => r.upper),
        low = rows.map((r) => r.lower);
      const points = up
        .map((v, i) => x(i) + ',' + y(v))
        .concat(low.map((v, i) => x(i) + ',' + y(v)).reverse());
      body +=
        '<polygon points="' +
        points.join(' ') +
        '" fill="' +
        blue +
        '" opacity=".055"/>' +
        path(up, x, y, blue, 1.2) +
        path(low, x, y, blue, 1.2);
    }
    bars.forEach((b, i) => {
      const c = tone(b.close - b.open);
      body +=
        line(x(i), y(b.low), x(i), y(b.high), c) +
        box(
          x(i) - dx * 0.33,
          y(Math.max(b.open, b.close)),
          dx * 0.66,
          Math.max(1, Math.abs(y(b.open) - y(b.close))),
          c,
        );
      if (rows[i].signal)
        body += '<path d="M' + x(i) + ' ' + (y(b.high) - 10) + 'l-4 6h8z" fill="' + amber + '"/>';
    });
    const last = bars.at(-1),
      c = tone(last.close - last.open);
    body +=
      line(0, y(last.close), right, y(last.close), c, '3 4') +
      box(w - 45, y(last.close) - 8, 45, 16, c) +
      text(w - 22, y(last.close) + 3, fmt(last.close), 'var(--paper)', 'middle');
  } else if (isVolume) {
    rows.forEach((r, i) => {
      body += box(
        x(i) - dx * 0.35,
        y(r.value),
        dx * 0.7,
        y(0) - y(r.value),
        r.value >= 2 ? amber : muted,
        r.value >= 2 ? 1 : 0.5,
      );
    });
    body += line(0, y(1), right, y(1), muted, '3 3');
  } else {
    if (lo < 0 && hi > 0) body += line(0, y(0), right, y(0), muted, '3 3');
    if (benchmark && study === 'index')
      body += path(
        rows.map((r) => r.other),
        x,
        y,
        amber,
        1.8,
      );
    body += path(
      rows.map((r) => r.value),
      x,
      y,
      study === 'drawdown' ? 'var(--red)' : blue,
      1.85,
    );
  }
  el.innerHTML =
    '<svg viewBox="0 0 ' +
    w +
    ' ' +
    height +
    '" width="' +
    w +
    '" height="' +
    height +
    '" role="img" aria-label="' +
    symbol +
    ' ' +
    label +
    '">' +
    body +
    '<g class="cursor"></g></svg>';
  livePanes.push({
    width: w,
    rows,
    x,
    y,
    unit,
    candles,
    bars,
    read: element.querySelector('.read'),
    cursor: el.querySelector('.cursor'),
    height,
    study,
  });
  el.onpointermove = (e) =>
    showValues(
      Math.max(0, Math.min(count - 1, Math.floor((e.clientX - el.getBoundingClientRect().left - 3) / dx))),
    );
  el.onpointerleave = () => showValues(null);
}
function draw() {
  const layout = current(),
    panes = layout.panes,
    count = range ?? layout.sessions;
  const grid = layout.arrangement === 'grid' && panes.length > 1 && window.innerWidth > 640;
  const total = window.innerWidth > 940 ? 560 : 421;
  const charts = $('charts');
  charts.className = grid ? 'grid' : '';
  livePanes.length = 0;
  charts.innerHTML = panes.map(() => '<div class="pane"></div>').join('');
  panes.forEach((p, i) => {
    const height = grid
      ? total / Math.ceil(panes.length / 2)
      : panes.length === 1
        ? total
        : i === 0
          ? total * 0.52
          : (total * 0.48) / (panes.length - 1);
    paint(p, charts.children[i], count, Math.max(88, Math.floor(height)));
  });
  showValues(null);
}
async function loadStack() {
  const { fetchStockData } = await import('/src/lib/bars/legacyBars.ts');
  const day = (ms) => new Date(ms).toISOString().slice(0, 10);
  const now = Date.now();
  const series = await Promise.all(symbols.map(async (symbol) => {
    const { data, error } = await fetchStockData(symbol, '1day', day(now - 550 * 86400000), day(now));
    if (error || !data.length) throw Error(symbol + ' daily bars unavailable. Check the API and reload.');
    return new Map(data.map((bar) => {
      const date = day(bar.time * 1000);
      return [date, { ...bar, date }];
    }));
  }));
  // All seven US listings share a calendar. Compare only matching sessions.
  const dates = [...series[0].keys()].filter((date) => series.every((rows) => rows.has(date)));
  if (dates.length < 230) throw Error('Need at least 230 common sessions. Check market data and reload.');
  return Object.fromEntries(symbols.map((s, i) => [s, dates.map((date) => series[i].get(date))]));
}

async function startViewer() {
  const badge = document.querySelector('.sandbox');
  if (useStack) {
    badge.textContent = 'Loading daily bars…';
    try {
      quotes = await loadStack();
    } catch (error) {
      badge.textContent = 'Data unavailable';
      report(error);
      return;
    }
    badge.textContent = 'Daily bars · ' + quotes[symbols[0]].at(-1).date;
  } else {
    quotes = Object.fromEntries(symbols.map((s) => [s, sampleBars(s)]));
  }
  lastSession = quotes[symbols[0]].length;
  end = useStack ? lastSession : 274;
  window.addEventListener('resize', draw);
  render();
}
startViewer();
