import React, { createContext, useContext, useEffect, useState, useMemo, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import ReactMarkdown from 'react-markdown';
import { useInRouterContext } from 'react-router';
import remarkGfm from 'remark-gfm';
import remarkCjkFriendly from 'remark-cjk-friendly';
import remarkMath from 'remark-math';
import { remarkLooseDollars } from '../utils/remarkLooseDollars';
import rehypeRaw from 'rehype-raw';
import rehypeKatex from 'rehype-katex';
import rehypeSanitize, { defaultSchema } from 'rehype-sanitize';
import 'katex/dist/katex.min.css';
import './Markdown.css';
import SyntaxHighlighter, { oneDark, oneLight } from './SyntaxHighlighter';
import { Copy, Check } from 'lucide-react';
import { useTheme } from '@/contexts/ThemeContext';
import { GuardedLink } from '@/components/GuardedLink';
import { appRoutePath } from '@/lib/appRoutes';
import { copyText } from '@/lib/clipboard';
import WorkspaceImage from './WorkspaceImage';
import { isFilePath, isImagePath, normalizeFilePath, parseFolderHref, parseWsPath } from '../utils/filePaths';
import { useWorkspaceFolders } from '../contexts/WorkspaceContext';
import { useLinkActions } from '../contexts/LinkActionsContext';
import { threadHandleOfRoute, threadIdOfRoute } from '../utils/threadLinks';
import { ThreadHandleLinkChip, ThreadLinkChip } from './ThreadLinkChip';
import { isWebAddress, WebLinkMenu } from './WebLinkMenu';
import { DriveLinkMenu } from './DriveLinkMenu';
import { classifyAgentPath, onOtherComputer, parseAgentHref, parseAgentPath } from '../utils/agentPaths';
import { driveHref } from '@/lib/driveLinks';
import { driveDestination, driveRouteLocation } from '../utils/agentArtifactRouting';
import { prepareMarkdownSource } from '../utils/markdownSource';
import { splitFileLocation, type OpenFileHandler } from '../utils/fileLocation';
import { splitMarkdownBlocks, scanStreamingBlock } from '../utils/markdownBlocks';
import { repairStreamingTail } from '../utils/streamingTail';
import { blockFreshKeys, rehypeFreshText, useRevealFade } from '../utils/revealFade';
import CitationBubble from './CitationBubble';
import { ThreadHandleLink } from './markdown/ThreadHandleLink';
import { DraftToken } from './markdown/DraftToken';
import { DRAFT_TOKEN_TAG } from './markdown/draftTokenContext';
import { THREAD_HANDLE_TAG } from '../utils/threadHandles';
import { FootnoteLink, isFootnoteLink } from './markdown/FootnoteLink';
import MermaidDiagram from './markdown/MermaidDiagram';
import TableScroller from './markdown/TableScroller';
import { InPlaceSwap } from '@/components/ui/inPlaceSwap';

// Sanitize schema: GitHub-style defaults plus the cite-bubble custom element,
// <mark>, and the element a sent message marks its /skill and @file tokens
// with (messageList/sentMessage.ts), whose tint draws nothing outside its own
// text. Raw HTML in a reply or a file keeps no `style` or `class`, so it
// cannot lay itself over the app (a fixed, full-window box styled as one of
// its pages). Math is rendered after the sanitizer
// (REHYPE_PLUGINS), so KaTeX's own spans, styles and SVG never need to pass it.
const sanitizeSchema = {
  ...defaultSchema,
  tagNames: [
    ...(defaultSchema.tagNames ?? []),
    // Custom citation element
    'cite-bubble',
    'mark',
    DRAFT_TOKEN_TAG,
  ],
  attributes: {
    ...defaultSchema.attributes,
    'cite-bubble': ['label', 'href'],
  },
};

// KaTeX's ceiling on any size a formula sets (\rule, \kern, \hspace), in em,
// so a formula cannot draw a box over the page around it.
const KATEX_MAX_SIZE_EM = 20;

interface CodeBlockProps {
  language: string | null;
  code: string;
  compact?: boolean;
  codeTheme?: 'light' | 'dark';
  /** The fence is still streaming in. */
  live?: boolean;
}

const CODE_STYLE: React.CSSProperties = { margin: 0, padding: '1rem', backgroundColor: 'transparent', fontSize: '0.875rem', lineHeight: '1.5' };
const COMPACT_CODE_STYLE: React.CSSProperties = { ...CODE_STYLE, padding: '0.6rem', fontSize: '0.75rem' };

/** How long a code block's Copy reads Copied before it turns back. */
const CODE_COPIED_MS = 1500;

// The highlighted line being typed (null between lines), handed past the
// memoized highlighter of the lines above it into the same <code>. No value
// while the fence is settled.
const TypingLine = createContext<{ line: React.ReactNode } | null>(null);

const DONE_LINES_STYLE: React.CSSProperties = { display: 'block' };

function LiveCode({ children, ...props }: React.ComponentProps<'code'>): React.ReactElement {
  const typing = useContext(TypingLine);
  if (!typing) return <code {...props}>{children}</code>;
  // The finished lines are a block of their own, so a keystroke lays out and
  // shapes the typing line alone rather than every line above it. Their
  // trailing newline draws no extra line, so the height is the one a single
  // highlighter gives at every prefix; only a line too long to wrap scrolls
  // 1rem less far until the fence settles. Each part in its own element also
  // keeps a finished line an append: landing in front of the typing line, it
  // restyled the whole <code>, since the sibling-space rules (`.x > * ~ *`)
  // have a universal right side.
  return <code {...props}><span style={DONE_LINES_STYLE}>{children}</span><span>{typing.line}</span></code>;
}

function Bare({ children }: { children?: React.ReactNode }): React.ReactElement {
  return <>{children}</>;
}

/** Copies a block's text, saying so in place once it has. */
export function CopyCodeButton({ code }: { code: string }): React.ReactElement {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const copiedTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => {
    if (copiedTimer.current) clearTimeout(copiedTimer.current);
  }, []);

  // Confirmed once the write lands (it rejects when the document has lost
  // focus); a second copy restarts the one timer rather than racing it.
  const handleCopy = (): void => {
    copyText(code).then(() => {
      setCopied(true);
      if (copiedTimer.current) clearTimeout(copiedTimer.current);
      copiedTimer.current = setTimeout(() => setCopied(false), CODE_COPIED_MS);
    }).catch(() => {});
  };

  return (
    // Both labels hold the one cell, so the button is as wide as the wider of
    // them in every language and the header never shifts.
    <button onClick={handleCopy}
      className="tap-target press text-xs text-(--color-text-tertiary) hover:text-(--color-text-secondary)"
      style={{ background: 'none', border: 'none', cursor: 'pointer' }}>
      <InPlaceSwap
        swapped={copied}
        className="justify-items-end"
        from={<><Copy className="h-3 w-3" /> {t('common.copy')}</>}
        to={<><Check className="h-3 w-3" /> {t('common.copied')}</>}
      />
    </button>
  );
}

// --- CodeBlock component ---
// Memoized on its primitive props: prism re-tokenizes and rebuilds an element
// per token on every render, which was the single largest cost of a streaming
// reply once it contained a fence. The parent re-renders on every typewriter
// tick; the code itself only changes while its own fence is still open.
//
// While it is open only its last line changes, so a live fence highlights the
// lines above it once per newline and the line being typed on its own, into
// the same <code>: the text is the one a single highlighter draws. A line
// alone cannot see what an earlier line opened (a string, a comment), so it
// can color differently until it is done, and the fence settles to one
// highlighter over the whole code once it closes.
const CodeBlock = React.memo(function CodeBlock({ language, code, compact = false, codeTheme, live = false }: CodeBlockProps): React.ReactElement {
  const { t } = useTranslation();
  const { theme } = useTheme();
  const effectiveTheme = codeTheme ?? theme;
  const lang = language || 'text';
  const prismStyle = effectiveTheme === 'light' ? oneLight : oneDark;
  const cut = live ? code.lastIndexOf('\n') + 1 : code.length;
  const done = code.slice(0, cut);
  const typing = code.slice(cut);
  // Memoized by hand: this is the whole point of the split, so it must not
  // depend on the compiler (REACT_COMPILER=off) to hold.
  const highlighted = useMemo(() => (
    <SyntaxHighlighter
      language={lang}
      style={prismStyle}
      customStyle={compact ? COMPACT_CODE_STYLE : CODE_STYLE}
      codeTagProps={{ style: { backgroundColor: 'transparent' } }}
      CodeTag={LiveCode}
      wrapLongLines
    >
      {done}
    </SyntaxHighlighter>
  ), [lang, prismStyle, compact, done]);
  const typingLine = typing
    ? <SyntaxHighlighter language={lang} style={prismStyle} PreTag={Bare} CodeTag={Bare} wrapLongLines>{typing}</SyntaxHighlighter>
    : null;

  // When codeTheme is set, use explicit colors instead of CSS vars.
  // CSS vars resolve to the current theme at render time and get baked into
  // innerHTML clones (Paged.js) and react-to-print iframes.
  const isForceLight = codeTheme === 'light';
  const bgColor = isForceLight ? '#f8f9fa' : 'var(--color-bg-code)';
  const borderColor = isForceLight ? '#e0e0e0' : 'var(--color-border-muted)';
  const labelColor = isForceLight ? '#6b7280' : 'var(--color-text-tertiary)';

  // Export/print mode: Notion-style clean code block — no header chrome,
  // just code on a light gray background. Page-break-inside:avoid keeps
  // the block together across pages.
  if (isForceLight) {
    const source = (
      <SyntaxHighlighter
        language={language || 'text'}
        style={oneLight}
        customStyle={{
          margin: 0,
          padding: '0.8rem 1rem',
          backgroundColor: 'transparent',
          fontSize: compact ? '0.75rem' : '0.8rem',
          lineHeight: '1.6',
        }}
        codeTagProps={{ style: { backgroundColor: 'transparent' } }}
        wrapLongLines
      >
        {code}
      </SyntaxHighlighter>
    );
    return (
      <div style={{ margin: compact ? '4px 0' : '6px 0' }}>
        <div className="rounded overflow-hidden"
          style={{ backgroundColor: '#f7f6f3', pageBreakInside: 'avoid', breakInside: 'avoid' }}>
          {language === 'mermaid' && !live ? <MermaidDiagram code={code} theme="light" fallback={source} /> : source}
        </div>
      </div>
    );
  }

  return (
    <div style={{ margin: compact ? '4px 0' : '6px 0' }}>
      <div className="rounded-lg overflow-hidden"
        style={{ backgroundColor: bgColor, border: `1px solid ${borderColor}` }}>
        {!compact && (
          <div className="flex items-center justify-between px-3 py-1.5"
            style={{ borderBottom: `1px solid ${borderColor}` }}>
            <span className="text-xs font-mono" style={{ color: labelColor }}>
              {language || 'text'}
            </span>
            <CopyCodeButton code={code} />
          </div>
        )}
        <TypingLine.Provider value={live ? { line: typingLine } : null}>
          {language === 'mermaid' && !live ? <MermaidDiagram code={code} theme={effectiveTheme} fallback={highlighted} /> : highlighted}
        </TypingLine.Provider>
      </div>
    </div>
  );
});

// --- JSON auto-detection helper ---
function tryFormatJson(code: string): { formatted: string; language: string } | null {
  const trimmed = code.trim();
  if (!(trimmed.startsWith('{') || trimmed.startsWith('['))) return null;
  try {
    return { formatted: JSON.stringify(JSON.parse(trimmed), null, 2), language: 'json' };
  } catch {
    return null;
  }
}

// The text of rendered children, for an attribute. A link label is split into
// fade spans while it is fresh (utils/revealFade), and can hold emphasis.
function textOf(node: React.ReactNode): string {
  if (typeof node === 'string' || typeof node === 'number') return String(node);
  if (Array.isArray(node)) return node.map(textOf).join('');
  if (React.isValidElement<{ children?: React.ReactNode }>(node)) return textOf(node.props.children);
  return '';
}

// --- Helper to extract code info from a <pre> element ---
function extractCodeFromPre(children: React.ReactNode): { language: string | null; code: string } {
  const codeEl = (children as any)?.props ? (children as any) : null;
  const className = (codeEl?.props?.className || '') as string;
  const match = /language-(\w+)/.exec(className);
  // An empty fence's <code> has no children; falling back to `children` there
  // would stringify the element itself.
  const raw = String((codeEl ? codeEl.props.children : children) ?? '').replace(/\n$/, '');
  const json = !match ? tryFormatJson(raw) : null;
  const language = match?.[1] || json?.language || null;
  const code = json?.formatted || raw;
  return { language, code };
}

// react-markdown passes a `node` prop to all component overrides.
// We strip it out via destructuring to avoid passing it to DOM elements.
// Using a loose props type for these overrides since react-markdown's
// component typing is complex and varies by element.
type MarkdownComponentProps = Record<string, any>;

// --- Shared overrides (used by all variants) ---
// Where the fence still open at the end of a streaming block starts, from
// MarkdownBlock; -1 when there is none. Nothing follows an open fence in its
// block, so the <pre> starting at or after that line is the fence.
const LiveFence = createContext(-1);

function useLiveFence(node: MarkdownComponentProps['node']): boolean {
  const from = useContext(LiveFence);
  return from >= 0 && (node?.position?.start?.offset ?? -1) >= from;
}
function Pre({ node, children }: MarkdownComponentProps): React.ReactElement {
  const { language, code } = extractCodeFromPre(children);
  return <CodeBlock language={language} code={code} live={useLiveFence(node)} />;
}
function CompactPre({ node, children }: MarkdownComponentProps): React.ReactElement {
  const { language, code } = extractCodeFromPre(children);
  return <CodeBlock language={language} code={code} compact live={useLiveFence(node)} />;
}
const strong = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <strong style={{ color: 'var(--color-text-primary)', fontWeight: 700 }} {...props} />
);
const em = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <em className="italic" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const del = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <del style={{ color: 'var(--color-text-tertiary)', textDecoration: 'line-through' }} {...props} />
);
// A task list reports what the author wrote, and nothing saves a change to it.
// `checked` is absent on an open task, which would leave the box uncontrolled
// and tappable.
function TaskCheckbox({ checked }: { checked?: boolean }): React.ReactElement {
  const { t } = useTranslation();
  return (
    <input type="checkbox" checked={!!checked} disabled aria-label={t(checked ? 'chatView:chat.taskDone' : 'chatView:chat.taskOpen')}
      style={{ marginRight: '6px', accentColor: 'var(--color-accent-primary)', opacity: 1 }} />
  );
}
const input = ({ node: _node, type, checked, ...props }: MarkdownComponentProps) => {
  if (type === 'checkbox') return <TaskCheckbox checked={checked} />;
  return <input {...props} />;
};
const img = ({ node: _node, ...props }: MarkdownComponentProps) => <WorkspaceImage {...props} />;
const ul = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <ul className="list-disc ml-4 my-1" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const ol = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <ol className="list-decimal ml-4 my-1" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const li = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <li className="wrap-break-word" style={{ color: 'var(--color-text-primary)' }} {...props} />
);

// ===================== CHAT variant =====================
const chatUl = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <ul className="list-disc ml-6 my-2" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const chatOl = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <ol className="list-decimal ml-6 my-2" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
// A loose list wraps each item's text in a paragraph and a tight one does not,
// so a list turning loose as its second item streams in would pad every item.
// An item of one paragraph sits the same either way; one of several keeps the
// paragraph spacing between them.
const chatLi = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <li className="ps-[2px] wrap-break-word [&>p:only-of-type]:py-0" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const chatP = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <p className="my-px py-[3px] whitespace-pre-wrap wrap-break-word first:mt-0 last:mb-0" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const chatH1 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h1 className="mt-[1.5em] mb-[0.5em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.75em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const chatH2 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h2 className="mt-[1.4em] mb-[0.4em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.4em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const chatH3 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h3 className="mt-[1.2em] mb-[0.3em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.2em', fontWeight: 600, lineHeight: '1.3' }} {...props} />
);
const chatH4 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h4 className="mt-[1em] mb-[0.25em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.05em', fontWeight: 600, lineHeight: '1.4' }} {...props} />
);
const chatCode = ({ node: _node, className, children, ...props }: MarkdownComponentProps) => {
  const isBlock = /language-/.test(className || '');
  if (!isBlock) {
    return (
      <code className="font-mono rounded px-1.5 py-0.5"
        style={{ backgroundColor: 'var(--color-bg-code)', color: 'var(--color-text-primary)', fontSize: '0.85em' }}
        {...props}>
        {children}
      </code>
    );
  }
  return <code className={className} {...props}>{children}</code>;
};
const chatBlockquote = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <blockquote
    className="border-l-2 pl-4 my-2 italic"
    style={{ borderColor: 'var(--color-border-elevated)', color: 'var(--color-text-primary)', opacity: 0.8 }}
    {...props}
  />
);
// A page of this app opens in place, through the router and past the host's
// leave guard; anything else opens in a new tab so the conversation survives
// the detour, unless the chat around it takes the click (an app or file link
// it opens as a panel tab). A thread's link is a chip (`ThreadLinkChip`). A
// modified click is always the new tab. Where the chat has a computer's
// browser, a web link's right-click menu offers it too, and a Drive link's
// menu offers the Drive page the plain click goes past.
function MarkdownLink({ href, ...props }: MarkdownComponentProps) {
  const route = useInRouterContext() ? appRoutePath(href) : null;
  const { openShareLink, openAppRoute, openInBrowser, drive, threads } = useLinkActions();
  if (isFootnoteLink(props)) return <FootnoteLink href={href} {...props} />;
  // A thread of the user's reads as one, a chip rather than an address.
  const threadId = threadIdOfRoute(route);
  if (threadId !== null && route !== null) {
    return (
      <ThreadLinkChip threadId={threadId} route={route} pasted={textOf(props.children).trim() === href} plain={!threads}>
        {props.children}
      </ThreadLinkChip>
    );
  }
  // Agents link a thread they know by its handle as `/chat/t/<handle>`.
  const handle = threadHandleOfRoute(route);
  if (handle !== null && route !== null) {
    return (
      <ThreadHandleLinkChip handle={handle} route={route} pasted={textOf(props.children).trim() === href} plain={!threads}>
        {props.children}
      </ThreadHandleLinkChip>
    );
  }
  if (route !== null) {
    const driveRoute = driveRouteLocation(route) !== null;
    // The link's own styling stays with the link: text here reads as text.
    if (driveRoute && !drive) return <span>{props.children}</span>;
    const onAppClick = openAppRoute
      ? (e: React.MouseEvent) => {
          if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button !== 0) return;
          if (openAppRoute(route)) e.preventDefault();
        }
      : undefined;
    const link = <GuardedLink to={route} onClick={onAppClick} {...props} />;
    return driveRoute ? <DriveLinkMenu href={route}>{link}</DriveLinkMenu> : link;
  }
  const onClick = openShareLink && href
    ? (e: React.MouseEvent) => {
        if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button !== 0) return;
        if (openShareLink(href)) e.preventDefault();
      }
    : undefined;
  const link = <a href={href} target="_blank" rel="noopener noreferrer" onClick={onClick} {...props} />;
  if (!openInBrowser || !isWebAddress(href)) return link;
  return <WebLinkMenu href={href} openInBrowser={openInBrowser}>{link}</WebLinkMenu>;
}
const chatA = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <MarkdownLink className="underline hover:opacity-80 transition-opacity [overflow-wrap:anywhere] [word-break:normal]" style={{ color: 'var(--color-accent-primary)' }} {...props} />
);
const chatHr = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <hr className="my-4 border-0" style={{ borderTop: '1px solid var(--color-border-muted)' }} {...props} />
);
const chatTable = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <div className="pt-[8px] pb-[18px]">
    <TableScroller className="rounded-lg">
      <table className="m-0 w-full border-collapse" {...props} />
    </TableScroller>
  </div>
);
const chatThead = ({ node: _node, ...props }: MarkdownComponentProps) => <thead style={{ backgroundColor: 'var(--color-bg-input)' }} {...props} />;
const chatTbody = ({ node: _node, ...props }: MarkdownComponentProps) => <tbody {...props} />;
const chatTr = ({ node: _node, ...props }: MarkdownComponentProps) => <tr {...props} />;
const chatTh = ({ node: _node, style, ...props }: MarkdownComponentProps) => (
  <th
    scope="col"
    className="align-top not-first:border-l"
    style={{
      textAlign: 'left',
      borderBottom: '1px solid var(--color-border-muted)',
      borderColor: 'var(--color-border-muted)',
      color: 'var(--color-text-primary)',
      fontSize: '0.875rem',
      fontWeight: 600,
      padding: '8px 14px',
      ...style,
    }}
    {...props}
  />
);
const chatTd = ({ node: _node, style, ...props }: MarkdownComponentProps) => (
  <td
    className="align-top not-first:border-l"
    style={{
      textAlign: 'left',
      borderTop: '1px solid var(--color-border-muted)',
      borderColor: 'var(--color-border-muted)',
      color: 'var(--color-text-primary)',
      fontSize: '0.875rem',
      padding: '8px 14px',
      ...style,
    }}
    {...props}
  />
);

// ===================== PANEL variant =====================
const panelP = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <p className="my-1 whitespace-pre-wrap wrap-break-word" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const panelH1 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h1 className="mt-[1.2em] mb-[0.4em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.5em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const panelH2 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h2 className="mt-[1.1em] mb-[0.35em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.25em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const panelH3 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h3 className="mt-[1em] mb-[0.3em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.1em', fontWeight: 600, lineHeight: '1.3' }} {...props} />
);
const panelH4 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h4 className="mt-[0.8em] mb-[0.2em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1em', fontWeight: 600, lineHeight: '1.4' }} {...props} />
);
const panelCode = ({ node: _node, className, children, ...props }: MarkdownComponentProps) => {
  const isBlock = /language-/.test(className || '');
  if (!isBlock) {
    return (
      <code className="font-mono rounded px-1.5 py-0.5"
        style={{ backgroundColor: 'var(--color-bg-code)', color: 'var(--color-text-primary)', fontSize: 'inherit' }}
        {...props}>
        {children}
      </code>
    );
  }
  return <code className={className} {...props}>{children}</code>;
};
const panelA = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <MarkdownLink className="underline" style={{ color: 'var(--color-accent-primary)' }} {...props} />
);
const panelBlockquote = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <blockquote
    className="pl-3 my-2"
    style={{ borderLeft: '2px solid var(--color-border-elevated)', color: 'var(--color-text-primary)' }}
    {...props}
  />
);
const panelHr = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <hr className="my-3 border-0" style={{ borderTop: '1px solid var(--color-border-muted)' }} {...props} />
);
const panelTable = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <TableScroller className="my-2 rounded">
    <table className="w-full border-collapse text-left" style={{ minWidth: '100%' }} {...props} />
  </TableScroller>
);
const panelThead = ({ node: _node, ...props }: MarkdownComponentProps) => <thead style={{ backgroundColor: 'var(--color-bg-input)' }} {...props} />;
const panelTr = ({ node: _node, ...props }: MarkdownComponentProps) => <tr className="last:border-b-0" style={{ borderBottom: '1px solid var(--color-border-muted)' }} {...props} />;
const panelTh = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <th scope="col" className="px-3 py-2 whitespace-nowrap" style={{ color: 'var(--color-text-primary)', fontWeight: 600, borderBottom: '1px solid var(--color-border-muted)' }} {...props} />
);
const panelTd = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <td className="px-3 py-2 wrap-break-word align-top" style={{ color: 'var(--color-text-primary)' }} {...props} />
);

// ===================== COMPACT variant =====================
const compactP = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <p className="my-px py-[3px] whitespace-pre-wrap wrap-break-word first:mt-0 last:mb-0" style={{ color: 'var(--color-text-primary)' }} {...props} />
);
const compactH1 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h1 className="mt-[0.8em] mb-[0.2em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.25em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const compactH2 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h2 className="mt-[0.7em] mb-[0.15em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.15em', fontWeight: 700, lineHeight: '1.3' }} {...props} />
);
const compactH3 = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <h3 className="mt-[0.6em] mb-[0.1em] first:mt-0" style={{ color: 'var(--color-text-primary)', fontSize: '1.05em', fontWeight: 600, lineHeight: '1.3' }} {...props} />
);
const compactCode = ({ node: _node, className, children, ...props }: MarkdownComponentProps) => {
  const isBlock = /language-/.test(className || '');
  if (!isBlock) {
    return (
      <code className="font-mono rounded px-1.5 py-0.5"
        style={{ backgroundColor: 'var(--color-bg-code)', color: 'var(--color-text-primary)', fontSize: 'inherit' }}
        {...props}>
        {children}
      </code>
    );
  }
  return <code className={className} {...props}>{children}</code>;
};

// ===================== Variant component maps =====================
const CHAT_COMPONENTS = {
  strong, em, del, input, img,
  ul: chatUl, ol: chatOl, li: chatLi,
  p: chatP, h1: chatH1, h2: chatH2, h3: chatH3, h4: chatH4,
  code: chatCode, pre: Pre,
  blockquote: chatBlockquote, a: chatA, hr: chatHr,
  table: chatTable, thead: chatThead, tbody: chatTbody, tr: chatTr, th: chatTh, td: chatTd,
  'cite-bubble': CitationBubble,
  // Marked only in an agent's words (`rehypeThreadHandles`, via TextMessageContent's `linkHandles`).
  [THREAD_HANDLE_TAG]: ThreadHandleLink,
  // A sent message's tinted tokens, which a host may draw as more.
  [DRAFT_TOKEN_TAG]: DraftToken,
};

const PANEL_COMPONENTS = {
  strong, em, del, input, img, ul, ol, li,
  p: panelP, h1: panelH1, h2: panelH2, h3: panelH3, h4: panelH4,
  code: panelCode, pre: Pre,
  a: panelA, blockquote: panelBlockquote, hr: panelHr,
  table: panelTable, thead: panelThead, tr: panelTr, th: panelTh, td: panelTd,
  'cite-bubble': CitationBubble,
};

// Compact table components -- reuse panel styles for consistency
const compactTable = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <TableScroller className="my-1 rounded">
    <table className="w-full border-collapse text-left" style={{ minWidth: '100%', fontSize: '0.85em' }} {...props} />
  </TableScroller>
);
const compactThead = ({ node: _node, ...props }: MarkdownComponentProps) => <thead style={{ backgroundColor: 'var(--color-bg-input)' }} {...props} />;
const compactTr = ({ node: _node, ...props }: MarkdownComponentProps) => <tr className="last:border-b-0" style={{ borderBottom: '1px solid var(--color-border-muted)' }} {...props} />;
const compactTh = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <th scope="col" className="px-2 py-1.5 whitespace-nowrap" style={{ color: 'var(--color-text-primary)', fontWeight: 600, borderBottom: '1px solid var(--color-border-muted)' }} {...props} />
);
const compactTd = ({ node: _node, ...props }: MarkdownComponentProps) => (
  <td className="px-2 py-1.5 wrap-break-word align-top" style={{ color: 'var(--color-text-primary)' }} {...props} />
);

const COMPACT_COMPONENTS = {
  strong, em, del, input, ul, ol, li,
  p: compactP, h1: compactH1, h2: compactH2, h3: compactH3,
  code: compactCode, pre: CompactPre,
  a: panelA, blockquote: panelBlockquote, hr: panelHr,
  table: compactTable, thead: compactThead, tr: compactTr, th: compactTh, td: compactTd,
  'cite-bubble': CitationBubble,
};

interface VariantConfig {
  className: string;
  style: React.CSSProperties;
  components: Record<string, React.ComponentType<MarkdownComponentProps>>;
}

const VARIANTS: Record<string, VariantConfig> = {
  chat: {
    className: 'leading-normal wrap-break-word max-w-none overflow-hidden',
    style: { color: 'var(--color-text-primary)' },
    components: CHAT_COMPONENTS,
  },
  panel: {
    className: '',
    style: { color: 'var(--color-text-primary)', opacity: 0.9 },
    components: PANEL_COMPONENTS,
  },
  compact: {
    className: '',
    style: { color: 'var(--color-text-primary)', opacity: 0.9 },
    components: COMPACT_COMPONENTS,
  },
};

export { CodeBlock };

type MarkdownVariant = 'chat' | 'panel' | 'compact';

const REMARK_PLUGINS: React.ComponentProps<typeof ReactMarkdown>['remarkPlugins'] = [
  [remarkGfm, { singleTilde: false }], remarkCjkFriendly, remarkMath, remarkLooseDollars,
];
export type RehypePlugins = NonNullable<React.ComponentProps<typeof ReactMarkdown>['rehypePlugins']>;
// Math after the sanitizer: remark-math's `code.language-math` passes the
// default schema, and KaTeX's output (no `trust`, sizes capped) is the only
// markup here that carries styles.
const REHYPE_PLUGINS: RehypePlugins = [
  rehypeRaw, [rehypeSanitize, sanitizeSchema], [rehypeKatex, { strict: false, maxSize: KATEX_MAX_SIZE_EM }],
];

// The rehype passes, then those that run after the sanitizer: the caller's
// and the fade's. They only rework what the sanitizer already passed (the
// fade wraps text in spans carrying a mark id).
const withPostSanitizePasses = (fresh: string, after: RehypePlugins | undefined): RehypePlugins => {
  const base = after?.length ? [...REHYPE_PLUGINS, ...after] : REHYPE_PLUGINS;
  return fresh ? [...base, [rehypeFreshText, fresh] as RehypePlugins[number]] : base;
};

interface MarkdownBlockProps {
  source: string;
  components: React.ComponentProps<typeof ReactMarkdown>['components'];
  /** The block text is still arriving. */
  live: boolean;
  /** The reveals still fading in over this block (`blockFreshKeys`), '' for none. */
  fresh: string;
  rehypeAfter: RehypePlugins | undefined;
  /** This block's pass from `rehypeForBlock`, run last. */
  blockPass: RehypePlugins[number] | null;
}

// One parsed block. Memoized on its source and its fresh key, so a streaming
// reply only re-parses the block still receiving text, and the one before it
// once more as its last reveals settle; the blocks above keep their DOM, and a
// fence in them is highlighted once. The tree is keyed on the block's line
// count so the block being streamed remounts on each newline, which clears a
// stale inline-emphasis node React otherwise leaves behind mid-stream.
//
// A fence needs no such clearing, so lines added to a fence still open at the
// block's end do not count (`scanStreamingBlock`): a long fence would otherwise
// rebuild every highlighted token on each new line. Closing the fence counts
// its lines at once, one remount per fence. While the block is live, that
// fence highlights only its typing line per tick (CodeBlock).
const MarkdownBlock = React.memo(function MarkdownBlock({ source, components, live, fresh, rehypeAfter, blockPass }: MarkdownBlockProps) {
  const { lineKey, openFence } = useMemo(() => scanStreamingBlock(source), [source]);
  const rehypePlugins = useMemo(() => {
    const passes = withPostSanitizePasses(fresh, rehypeAfter);
    return blockPass ? [...passes, blockPass] : passes;
  }, [fresh, rehypeAfter, blockPass]);
  return (
    <LiveFence.Provider value={live ? openFence : -1}>
      <ReactMarkdown key={lineKey} remarkPlugins={REMARK_PLUGINS} rehypePlugins={rehypePlugins} components={components}>
        {source}
      </ReactMarkdown>
    </LiveFence.Provider>
  );
});

interface MarkdownProps {
  content: string;
  variant?: MarkdownVariant;
  className?: string;
  style?: React.CSSProperties;
  /** Called when a file link is clicked. workspaceId is set for cross-workspace (ws://) references. */
  onOpenFile?: OpenFileHandler;
  /** Called with the fragment of a same-document link (`[Valuation](#valuation)`). */
  onAnchorLink?: (fragment: string) => void;
  /** Force code blocks to use a specific syntax theme regardless of app theme */
  codeTheme?: 'light' | 'dark';
  /** The content is still arriving, so a fence open at its end is still being written. */
  streaming?: boolean;
  /**
   * Rehype passes run after the sanitizer, over the tree it passed. Hoist or
   * memoize the array: it is part of every block's memo.
   */
  rehypeAfter?: RehypePlugins;
  /**
   * A rehype pass for each block, after the sanitizer, made from which line
   * of `content` each line of the block's parsed text came from (both
   * 1-based): the parse is of a prepared copy, block by block. Hoist it: it
   * is part of every block's memo.
   */
  rehypeForBlock?: (fileLine: (line: number) => number) => RehypePlugins[number];
}

// An image the source embeds, by its destination as written: `<...>` or bare.
// Each part is bounded and kept to its line, so a line of `![` with no `]`
// costs one short look per opener rather than a scan to the end of the reply.
const IMAGE_EMBED_RE = /!\[[^\]\n]{0,500}\]\(\s*(?:<([^>\n]{0,2048})>|([^)\s]{1,2048}))/g;

/** The images `source` embeds, as one key: the link components close over it,
 *  and a key that holds while streamed text adds no embed keeps them stable. */
function embeddedImagesKey(source: string): string {
  const found = new Set<string>();
  for (const match of source.matchAll(IMAGE_EMBED_RE)) found.add(match[1] ?? match[2]);
  return [...found].sort().join('\n');
}

function Markdown({ content, variant = 'panel', className = '', style, onOpenFile, onAnchorLink, codeTheme, streaming = false, rehypeAfter, rehypeForBlock }: MarkdownProps): React.ReactElement {
  const config = VARIANTS[variant];
  const folders = useWorkspaceFolders();
  // Where the chat opens a Drive link beside it, the link also names the
  // Drive page, for a modified click and the link's menu. Elsewhere (a share)
  // the Drive is someone else's, and its page would be the reader's own.
  const { openAppRoute, drive: driveOn } = useLinkActions();
  const drivePages = !!openAppRoute;
  const rootDir = folders?.rootDir;
  const otherRoots = folders?.otherRoots;
  const prepared = useMemo(() => prepareMarkdownSource(content, rootDir, otherRoots), [content, rootDir, otherRoots]);
  const processed = prepared.text;

  const split = useMemo(() => splitMarkdownBlocks(processed), [processed]);
  const embeddedImages = useMemo(() => embeddedImagesKey(processed), [processed]);
  // The block still being written renders with its tail held to the shape it
  // will settle in (utils/streamingTail): a lone `-` under a line is not a
  // heading, a link being typed is not a run of brackets.
  const tail = useMemo(() => (streaming ? repairStreamingTail(split[split.length - 1]) : null), [split, streaming]);
  const blocks = useMemo(() => (tail ? [...split.slice(0, -1), tail.text] : split), [split, tail]);
  // The repair keeps every character it shows at its offset in the source, so
  // what it holds back is the end of the source, and fades in when it shows.
  const shown = tail ? processed.length - split[split.length - 1].length + tail.shown : processed.length;

  // What each typewriter tick added fades in (utils/revealFade). Tracked in
  // the processed source, the text the parser positions its nodes in.
  const rootRef = useRef<HTMLDivElement>(null);
  const marks = useRevealFade(rootRef, processed.slice(0, shown), streaming);
  const freshKeys = useMemo(() => blockFreshKeys(blocks, marks), [blocks, marks]);
  const blockPasses = useMemo(() => {
    if (!rehypeForBlock) return null;
    let first = 0;
    return blocks.map((block) => {
      const at = first;
      first += block.split('\n').length - 1;
      return rehypeForBlock((line) => prepared.lineOf(at + line - 1) + 1);
    });
  }, [blocks, prepared, rehypeForBlock]);

  const components = useMemo(() => {
    let result = config.components;

    // Override pre to pass codeTheme to CodeBlock when specified
    if (codeTheme) {
      const themedPre = ({ node: _node, children, ..._props }: MarkdownComponentProps) => {
        const { language, code } = extractCodeFromPre(children);
        return <CodeBlock language={language} code={code} compact={variant === 'compact'} codeTheme={codeTheme} />;
      };
      result = { ...result, pre: themedPre };
    }

    if (!onOpenFile && !onAnchorLink && variant !== 'chat') return result;

    // Fallback: detect __wsref__ links inside inline code spans that survived
    // normalizeFileRefs' backtick unwrapping (e.g., nested backticks, extra whitespace).
    // The content-level normalization handles the common case; this catches edge cases.
    if (onOpenFile) {
      const BaseCode = result.code;
      const wsrefLinkRe = /^!?\[([^\]]*)\]\((__wsref__\/[^)]+)\)$/;
      const fileAwareCode = (props: MarkdownComponentProps) => {
        const { className, children } = props;
        const isBlock = /language-/.test(className || '');
        if (!isBlock) {
          const text = String(children ?? '');
          const match = wsrefLinkRe.exec(text);
          if (match) {
            const [full, linkText, href] = match;
            if (full.startsWith('!') && isImagePath(href)) {
              return <WorkspaceImage src={href} alt={linkText} />;
            }
            const wsRef = parseWsPath(href);
            const { path, location } = splitFileLocation(href);
            return (
              <a
                className="underline hover:opacity-80 transition-opacity cursor-pointer"
                style={{ color: 'var(--color-accent-primary)' }}
                onClick={(e: React.MouseEvent) => { e.preventDefault(); onOpenFile(normalizeFilePath(path), wsRef?.workspaceId, location ?? undefined, { rooted: parseAgentPath(path).absolute || !!wsRef }); }}
              >{linkText}</a>
            );
          }
        }
        return <BaseCode {...props} />;
      };
      result = { ...result, code: fileAwareCode };
    }

    const embedded = new Set(
      embeddedImages ? embeddedImages.split('\n').map((src) => normalizeFilePath(src, folders)) : [],
    );
    const fileAwareA = ({ node: _node, href, children, ...props }: MarkdownComponentProps) => {
      if (onAnchorLink && href?.startsWith('#') && href.length > 1 && !isFootnoteLink(props)) {
        return (
          <a
            className="underline hover:opacity-80 transition-opacity cursor-pointer"
            style={{ color: 'var(--color-accent-primary)' }}
            href={href}
            onClick={(e: React.MouseEvent) => { e.preventDefault(); onAnchorLink(href.slice(1)); }}
            {...props}
          >{children}</a>
        );
      }
      if (isFilePath(href, folders)) {
        // Image file linked as [name](path.png) -- render as embedded image,
        // unless the text embeds it as well: a list of the files beside the
        // picture itself would show it twice. The destination goes over raw:
        // WorkspaceImage reads it the same way this link does, and
        // normalizing here would decode it twice.
        if (isImagePath(href) && !embedded.has(normalizeFilePath(href!, folders))) {
          return <WorkspaceImage src={href} alt={textOf(children)} />;
        }
        if (onOpenFile) {
          const wsRef = parseWsPath(href);
          const { path, location } = splitFileLocation(href!);
          // Another workspace's folder names that workspace as a `__wsref__`
          // does, so the link opens there with the path inside it.
          const other = parseFolderHref(path, folders);
          // A rooted path through this workspace's own folder is a path in it,
          // and stripping the root alone would leave the folder as a
          // subdirectory. A relative one keeps its climb, which the handler
          // reads against the file it was written in.
          const rooted = parseAgentPath(path, folders?.rootDir).absolute;
          const opened = other?.path ?? normalizeFilePath(path, rooted ? folders : null);
          // The rest of another computer is on no machine this view reads, so
          // the link opens nothing rather than a namesake here.
          if (!other && !wsRef && onOtherComputer(parseAgentHref(path, folders?.rootDir), folders)) return <span {...props}>{children}</span>;
          // A Drive file opens beside the chat; a modified click opens it on
          // the Drive page in a new tab, as any other page of the app does.
          const drive = driveDestination(classifyAgentPath(opened, folders?.rootDir));
          if (drive && !driveOn) return <span {...props}>{children}</span>;
          const pageHref = drivePages && drive ? driveHref(drive) : undefined;
          const link = (
            <a
              className="underline hover:opacity-80 transition-opacity cursor-pointer"
              style={{ color: 'var(--color-accent-primary)' }}
              href={pageHref}
              onClick={(e: React.MouseEvent) => {
                if (pageHref && (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button !== 0)) return;
                e.preventDefault();
                onOpenFile(opened, wsRef?.workspaceId ?? other?.workspaceId, location ?? undefined, { rooted: rooted || !!wsRef || !!other });
              }}
              {...props}
            >{children}</a>
          );
          return pageHref ? <DriveLinkMenu href={pageHref}>{link}</DriveLinkMenu> : link;
        }
        // No onOpenFile handler -- render as non-clickable text
        return <span {...props}>{children}</span>;
      }
      // A web link, or a page of this app -- default behavior
      const DefaultA = result.a;
      return <DefaultA node={_node} href={href} {...props}>{children}</DefaultA>;
    };
    return { ...result, a: fileAwareA };
  }, [onOpenFile, onAnchorLink, variant, config.components, codeTheme, folders, embeddedImages, drivePages, driveOn]);

  // Rendered markdown is always long-form reading content — every call site
  // (transcript, detail panels, memos) gets the content face here.
  return (
    <div
      ref={rootRef}
      className={`markdown-root font-content ${config.className} ${className}`.trim()}
      style={{ ...config.style, ...style }}
    >
      {blocks.map((block, i) => (
        <React.Fragment key={i}>
          {/* mdast-to-hast puts a newline text node between top-level siblings;
              keep the DOM identical to a whole-document render. */}
          {i > 0 && '\n'}
          <MarkdownBlock source={block} components={components} live={streaming && i === blocks.length - 1} fresh={freshKeys[i]} rehypeAfter={rehypeAfter} blockPass={blockPasses?.[i] ?? null} />
        </React.Fragment>
      ))}
    </div>
  );
}

// Shallow compare: a caller that varies `style` must hoist the object, or the
// memo never hits and every tick re-parses the document.
export default React.memo(Markdown);
