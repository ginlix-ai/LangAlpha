// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import ts from 'typescript';

const SRC = path.resolve(__dirname, '..');

/**
 * Copy a person reads comes from a catalog through `t()`, or it stays English
 * in a Chinese app. This finds the English left in source: text in JSX, the
 * attributes a reader sees or hears, and any other literal that reads as a
 * phrase. It passes over `console`, what is thrown (the code that shows an error
 * words it), a `t()` call's own fallback, and a fallback written beside its key. What stays
 * is listed by file with its exact count, compared both ways.
 */

/** English that is right where it is, each with why. */
const KEEPS: Record<string, [count: number, why: string]> = {
  'api/errors.ts': [1, 'the words for an error that carries none, from helpers with no `t`'],
  'chartRender/fonts.ts': [3, 'font names'],
  'components/CommandPalette/PaletteFooter.tsx': [2, 'key names'],
  'components/CommandPalette/PrefixHint.tsx': [3, 'search syntax'],
  'components/model/ApiKeyInput.tsx': [1, 'a unit'],
  'components/ui/chat-input.suggestion.tsx': [1, 'a key name'],
  'components/ui/chat-input.wire.ts': [1, 'the agent reads it'],
  'lib/appBridge/AppBridge.tsx': [5, 'an app\'s code reads it'],
  'lib/bars/chartDataLoaders.ts': [1, 'callers read that it failed, and word it themselves'],
  'lib/bars/legacyBars.ts': [5, 'callers read that it failed, and word it themselves'],
  'lib/claudeCode.ts': [1, 'a product name'],
  'lib/providerLabels.ts': [1, 'a product name'],
  'lib/sentry.ts': [1, 'a report\'s title'],
  'packs/finance/appBridge/methods.ts': [1, 'an app\'s code reads it'],
  'packs/finance/automations/price.ts': [2, 'matched against what is typed; the picker shows the catalog\'s'],
  'packs/finance/automations/templates.ts': [4, 'the prompt a template fills in, which the agent reads'],
  'packs/finance/chat/InlineScreenerCard.tsx': [1, 'the tool\'s own field name, matched'],
  'packs/finance/chartCapture/captureChart.ts': [1, 'the agent reads it'],
  'packs/finance/marketLayouts/layoutReport.ts': [5, 'the agent reads it'],
  'packs/finance/replay/chartReplayView.ts': [2, 'the agent reads it'],
  'packs/finance/slots/chat.ts': [1, 'the stored value; the label is the catalog\'s'],
  'packs/finance/slots/chatTools.ts': [22, 'the names for callers with no `t`; the catalogs hold the rest'],
  'packs/finance/welcome/Welcome.tsx': [1, 'the stored placeholder name, matched'],
  'packs/finance/welcome/kickoff.ts': [6, 'the agent reads it'],
  'pages/ChatAgent/components/ChatView.tsx': [1, 'the agent reads it'],
  'pages/ChatAgent/components/ExportPreviewModal.tsx': [7, 'typefaces\' own names, and a unit'],
  'pages/ChatAgent/components/RuntimeOptions.tsx': [1, 'a product name'],
  'pages/ChatAgent/components/ThreadGallery.tsx': [1, 'the agent reads it'],
  'pages/ChatAgent/components/chatView/hostSendParts.ts': [1, 'the agent reads it'],
  'pages/ChatAgent/components/filePanel/SideChatPane.tsx': [2, 'the agent reads it, and an abort reason'],
  'pages/ChatAgent/components/filePanel/sideChat.ts': [1, 'the agent reads it'],
  'pages/ChatAgent/components/laStepLabels.ts': [23, 'the names for callers with no `t`; the catalogs hold the same'],
  'pages/ChatAgent/components/machineArt/MachineArt.tsx': [2, 'a drawn terminal'],
  'pages/ChatAgent/components/machineArt/machine.ts': [3, 'product names'],
  'pages/ChatAgent/components/mcp/JsonTree.tsx': [1, 'JSON'],
  'pages/ChatAgent/components/mcpApp/appProtocol.ts': [1, 'the agent reads it'],
  'pages/ChatAgent/components/mcpApp/useAppBridge.ts': [1, 'an app\'s code reads it'],
  'pages/ChatAgent/components/messageList/pastPlan.ts': [1, 'a tool\'s reply, matched'],
  'pages/ChatAgent/components/thumbDownCategories.ts': [8, 'the stored values; the labels are the catalog\'s'],
  'pages/ChatAgent/components/toolDisplayConfig.ts': [14, 'the names for callers with no `t`, and a tool\'s reply, matched'],
  'pages/ChatAgent/components/viewers/ExcelViewer.tsx': [1, 'the formula bar\'s sign'],
  'pages/ChatAgent/components/viewers/html/comments/ModeHintBar.tsx': [1, 'a key name'],
  'pages/ChatAgent/session/history/resumeSettlement.ts': [4, 'a tool\'s reply, matched'],
  'pages/ChatAgent/session/interrupts/buckets.ts': [1, 'a tool\'s reply, matched'],
  'pages/ChatAgent/session/subagents/liveEventHandlers.ts': [2, 'a tool the stream did not name, kept by that name'],
  'pages/ChatAgent/utils/api/sandbox.ts': [1, 'the server\'s reply, matched'],
  'pages/ChatAgent/utils/directTools.ts': [1, 'a tool\'s reply, matched'],
  'pages/ChatAgent/utils/workspaceUpload.ts': [1, 'the server\'s reply, matched'],
  'pages/Dashboard/utils/api.ts': [1, 'the names the agent reads; the cards show the catalog\'s'],
  'pages/Dashboard/widgets/definitions/RecentThreadsWidget.tsx': [1, 'the agent reads it'],
  'pages/MarketView/hooks/useMarketDataWS.ts': [2, 'a socket\'s close reason'],
  'pages/MarketView/utils/chartLayer/canvasLabels.ts': [1, 'font names'],
  'pages/MarketView/utils/describeChart.ts': [6, 'the agent reads it'],
  'pages/MarketView/utils/layerAsk.ts': [4, 'the agent reads it'],
  'pages/MarketView/utils/marketSend.ts': [2, 'the agent reads it'],
  'pages/Setup/steps/ModelStep.tsx': [2, 'a product name'],
  'pages/Setup/utils/keyTestCopy.ts': [7, 'the server\'s sentences, matched'],
  'pages/Setup/utils/vendors.ts': [1, 'a product name'],
};

/** English a reader does see and no catalog holds yet. Take rows out, never add one. */
const WAITING: Record<string, [count: number, what: string]> = {
  'pages/Detail/NewsDetailPage.tsx': [8, 'the page at /news/:id'],
  'pages/Legal/Legal.tsx': [22, 'the legal page'],
};

const COPY_ATTRIBUTE = /^(title|aria-label|aria-description|aria-roledescription|placeholder|alt|label|description|tooltip|subtitle|message|heading|hint|confirmLabel|cancelLabel|emptyText)$/;
const HAS_WORD = /[A-Za-z][a-z]/;
/** A capitalised word and another after it: `Failed to load`, never a key, a class or an id. */
const PHRASE = /^[A-Z][a-z’']+[ ,.].*[a-z]/;
const UNSEEN_CALL = /^(console\.\w+|(\w+\.)*t)$/;
const NOT_SHIPPED = /(^|\/)(__tests__|__preview__|test|introScenes)\/|\.test\.tsx?$|\.d\.ts$/;

function literalText(node: ts.Node): string | null {
  if (ts.isStringLiteralLike(node)) return node.text;
  if (ts.isTemplateExpression(node)) return node.head.text + node.templateSpans.map((s) => `\${}${s.literal.text}`).join('');
  return null;
}

const KEY = /^[\w-]+(:[\w-]+)?(\.[\w-]+)+$|^\w+:\w+$/;

/** A fallback, where the key is what shows: `label` beside `labelKey`, `fallback: …`, `['chat.…', …]`, `t ? t('chat.…') : …`. */
function hasKeyBeside(node: ts.Node): boolean {
  const property = node.parent;
  if (ts.isArrayLiteralExpression(property) || ts.isCallExpression(property)) {
    const items = ts.isArrayLiteralExpression(property) ? property.elements : property.arguments;
    const before = items[items.indexOf(node as ts.Expression) - 1];
    return !!before && KEY.test(literalText(before) ?? '');
  }
  if (ts.isConditionalExpression(property)) {
    return node === property.whenFalse && ts.isCallExpression(property.whenTrue) && UNSEEN_CALL.test(property.whenTrue.expression.getText());
  }
  return ts.isPropertyAssignment(property)
    && (property.name.getText() === 'fallback' || property.parent.properties.some((p) => p.name?.getText() === `${property.name.getText()}Key`));
}

/** Every piece of copy a file writes out, as `line: text`. */
export function hardcodedCopy(file: string, text: string): string[] {
  const source = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true, file.endsWith('x') ? ts.ScriptKind.TSX : ts.ScriptKind.TS);
  const found: string[] = [];
  const add = (node: ts.Node, copy: string) => {
    found.push(`${source.getLineAndCharacterOfPosition(node.getStart()).line + 1}: ${copy.trim().replace(/\s+/g, ' ').slice(0, 80)}`);
  };
  const visit = (node: ts.Node, attribute?: 'copy' | 'other'): void => {
    if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node) || ts.isTypeNode(node)) return;
    if (ts.isCallExpression(node) && (UNSEEN_CALL.test(node.expression.getText()) || node.expression.kind === ts.SyntaxKind.SuperKeyword)) return;
    if (ts.isThrowStatement(node) || (ts.isNewExpression(node) && /Error$/.test(node.expression.getText()))) return;
    if (ts.isJsxAttribute(node)) {
      if (node.initializer) visit(node.initializer, COPY_ATTRIBUTE.test(node.name.getText()) ? 'copy' : 'other');
      return;
    }
    if (ts.isJsxElement(node) || ts.isJsxSelfClosingElement(node)) attribute = undefined;
    if (ts.isJsxText(node)) {
      const words = node.text.replace(/&\w+;/g, '');
      if (HAS_WORD.test(words)) add(node, words);
      return;
    }
    const copy = literalText(node);
    if (copy !== null && !hasKeyBeside(node)) {
      const words = copy.replaceAll('${}', '');
      if (attribute === 'copy' ? /^[A-Z]/.test(words) && HAS_WORD.test(words) : attribute !== 'other' && PHRASE.test(copy)) add(node, copy);
    }
    ts.forEachChild(node, (child) => visit(child, attribute));
  };
  visit(source);
  return found;
}

function sourceFiles(dir: string, out: string[] = []): string[] {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) sourceFiles(full, out);
    else if (/\.tsx?$/.test(entry.name)) out.push(path.relative(SRC, full).split(path.sep).join('/'));
  }
  return out;
}

describe('English written into source', () => {
  it('finds copy, and passes over what no reader sees', () => {
    const found = (code: string) => hardcodedCopy('x.tsx', code).length;
    expect(found('<p>No data</p>')).toBe(1);
    expect(found('<button title="Refresh" className="Big Button" />')).toBe(1);
    expect(found("toast({ title: 'Stock added' })")).toBe(1);
    expect(found("submit(op, 'Failed to send link')")).toBe(1);
    expect(found("setError('Failed to save')")).toBe(1);
    expect(found("const o = { label: 'Manage plan', labelKey: 'chat.managePlan' }")).toBe(0);
    expect(found("console.error('Load failed:', e); throw new Error('Load failed badly')")).toBe(0);
    expect(found("<p>{t('a.b', 'No data yet')}</p>")).toBe(0);
  });

  // Parses every source file, which outlasts the default limit on a busy machine.
  it('is only what is already listed, at the counts listed', { timeout: 60_000 }, () => {
    const found: Record<string, string[]> = {};
    for (const file of sourceFiles(SRC)) {
      if (NOT_SHIPPED.test(file)) continue;
      const copy = hardcodedCopy(file, readFileSync(path.join(SRC, file), 'utf8'));
      if (copy.length) found[file] = copy;
    }
    const listed = (file: string) => (KEEPS[file]?.[0] ?? 0) + (WAITING[file]?.[0] ?? 0);
    const all = [...new Set([...Object.keys(found), ...Object.keys(KEEPS), ...Object.keys(WAITING)])];

    const added = all
      .filter((file) => (found[file]?.length ?? 0) > listed(file))
      .map((file) => `${file} (listed ${listed(file)}):\n  ${found[file].join('\n  ')}`);
    const removed = all
      .filter((file) => (found[file]?.length ?? 0) < listed(file))
      .map((file) => `${file}: ${found[file]?.length ?? 0} (listed ${listed(file)})`);

    expect(added, 'new English in source: give it a key in both catalogs and read it with t()').toEqual([]);
    expect(removed, 'rows to lower or delete').toEqual([]);
  });
});
