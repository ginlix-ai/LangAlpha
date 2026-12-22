import { Suspense, lazy, useCallback, useMemo, useState, type ComponentType } from 'react';
import { useTranslation } from 'react-i18next';
import { answererName } from '@/lib/bots';
import { flattenInline } from '@/lib/plainLine';
import { writerName } from '@/lib/sharedThreads';
import { matchSpans, searchedTerms } from '@/lib/textMatch';
import { packKind } from './packKinds';
import { Highlighted } from './PaletteRow';
import { useShown, type TurnBodyProps } from './turnBody';
import { useSearchPreview } from './useServerSearch';
import { threadWhere } from './rows';
import { useNames } from './useVerbs';
import type { PackPreviewTarget, PreviewTarget } from './types';
import { withCopy } from '@/i18n';

// The Markdown renderer (with its parser and highlighter) is the pane's to
// load, the first time it shows a turn, so the palette opens without it.
// Until it arrives the turn shows as plain text, and stays so if it cannot.
const MarkdownBody = lazy<ComponentType<TurnBodyProps>>(() => withCopy(() => import('./PreviewMarkdown'), [
  'chatView', 'filePanel',
])().catch(() => ({ default: PlainBody })));

interface PaneProps {
  /** What the selected row shows. */
  target: PreviewTarget | undefined;
  /** The words searched for, bolded where they appear. */
  words: readonly string[];
}

/**
 * The drilled-in view's preview of the selected row. Its width is fixed by
 * the palette, whatever it shows: a pane that resized as the arrows moved
 * would be worse than none.
 */
export function PreviewPane({ target, words }: PaneProps) {
  return (
    <aside className="command-palette-pane" aria-hidden>
      {target?.kind === 'pack' ? (
        <PackPreview target={target} />
      ) : target ? (
        <ConversationPreview target={target} words={words} />
      ) : null}
    </aside>
  );
}

/** A row of a pack's kind, previewed as its kind draws it; nothing for a kind this build lacks. */
function PackPreview({ target }: { target: PackPreviewTarget }) {
  const Preview = packKind(target.of)?.Preview;
  return Preview ? <Preview target={target} /> : null;
}

/** A turn's text as the pane reads it: one paragraph per line, with Markdown's marks taken off. */
function plainTurn(markdown: string): string {
  return markdown
    .split('\n')
    .filter((line) => !/^\s*(```|~~~)/.test(line))
    .map((line) => flattenInline(line.replace(/^[ \t]*(?:>[ \t]*)*(?:#{1,6}[ \t]+)?/, '')))
    .join('\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

/** A side of a turn as plain text, its matches marked: the pane's text until the Markdown renderer loads. */
function PlainBody(props: TurnBodyProps) {
  const { text, words } = props;
  useShown(props);
  const plain = plainTurn(text);
  return (
    <p className="command-palette-pane-plain">
      <Highlighted text={plain} spans={matchSpans(plain, words)} />
    </p>
  );
}

function ConversationPreview({ target, words }: { target: Exclude<PreviewTarget, PackPreviewTarget>; words: readonly string[] }) {
  const { t } = useTranslation();
  const names = useNames();
  // State, not a ref: on the commit that mounts the scroller the bodies'
  // layout effects run before its ref is set, and the render setting it
  // starts hands them a showMatch that reaches it.
  const [scroller, setScroller] = useState<HTMLDivElement | null>(null);
  const { preview, loading, failure } = useSearchPreview(target, words);
  const side = target.kind === 'turn' ? target.side : null;

  // The words that matched are what the reader came for: each body brings
  // the first of them on the side that matched into view as it draws.
  // Keyed on the words' text, as the bodies key their scroll: a render of
  // the palette that keeps them asks for no new scroll. Said together as
  // typed on the side that matched, the words are one term, as the chat marks
  // them; not over a line's end, which may be a paragraph's, where the
  // renderer marks no phrase.
  const said = preview && (side === 'user' ? preview.user_text : side === 'agent' ? preview.answer_text : `${preview.user_text}\n${preview.answer_text}`);
  const wordsKey = said != null ? searchedTerms(said.replaceAll('\n', '\0'), words).join('\n') : '';
  const matchWords = useMemo(() => (wordsKey ? wordsKey.split('\n') : []), [wordsKey]);
  const showMatch = useCallback(() => {
    if (scroller) scrollToMatch(scroller, side ?? 'user', matchWords);
  }, [scroller, side, matchWords]);

  if (failure) {
    return (
      <p className="command-palette-pane-note">
        {failure === 'missing' ? t('commandPalette:palette.preview.missing') : failure === 'busy' ? t('commandPalette:palette.busy') : t('commandPalette:palette.preview.failed')}
      </p>
    );
  }
  if (loading || !preview) {
    return (
      <div className="command-palette-pane-loading">
        <span />
        <span />
        <span />
      </div>
    );
  }
  // A bot's conversation lives in Home, but its replies are the bot's (as `turnRow` says).
  const agent = target.kind === 'turn' && target.taskId ? t('commandPalette:palette.subagent') : answererName(target.conversationOf && names.botName?.(target.conversationOf), names.isHome(preview.workspace_id), t);
  const place = threadWhere(target.conversationOf, preview.workspace_id, preview.workspace_name, { ...names, t });
  const sides = [
    { side: 'user', kicker: writerName(preview.author, t), text: preview.user_text },
    { side: 'agent', kicker: preview.source === 'post' ? writerName(preview.author, t) : agent, text: preview.answer_text },
  ].filter(({ text }) => text.trim() !== '');
  return (
    <div ref={setScroller} className="command-palette-pane-scroll">
      <div className="command-palette-pane-head">
        <div className="command-palette-pane-title">{preview.title || t('commandPalette:palette.untitledThread')}</div>
        <div className="command-palette-pane-meta">
          {[place, names.when(preview.turn_at)].filter(Boolean).join(' · ')}
        </div>
      </div>
      {sides.map(({ side: which, kicker, text }) => (
        <section key={which} data-side={which} className="command-palette-pane-turn">
          <div className="command-palette-pane-kicker">{kicker}</div>
          <Suspense fallback={<PlainBody text={text} words={matchWords} onShown={showMatch} />}>
            <MarkdownBody text={text} words={matchWords} onShown={showMatch} />
          </Suspense>
        </section>
      ))}
    </div>
  );
}

/**
 * The first match in `root` a reader can see, in reading order: a mark the
 * search made (not one the text wrote), or a code block whose text holds a
 * word. Code carries no marks (its renderer reads the fence as a string), so
 * a match only in code is found by its block. A closed `<details>` shows
 * only its summary.
 */
function firstMatch(root: ParentNode, words: readonly string[]): Element | null {
  for (const el of root.querySelectorAll('mark[data-match], .command-palette-pane-plain mark, pre')) {
    if (el.closest('details:not([open])') && !el.closest('summary')) continue;
    if (el.tagName === 'MARK' || matchSpans(el.textContent ?? '', words).length > 0) return el;
  }
  return null;
}

/** Scrolls `scroller` to the first match on `side`, or on either side, a third of the way down; to the top without one. */
function scrollToMatch(scroller: HTMLElement, side: 'user' | 'agent', words: readonly string[]) {
  const matched = scroller.querySelector(`[data-side="${side}"]`);
  const match = (matched && firstMatch(matched, words)) ?? firstMatch(scroller, words);
  const top = match ? match.getBoundingClientRect().top - scroller.getBoundingClientRect().top - scroller.clientTop + scroller.scrollTop : 0;
  scroller.scrollTop = Math.max(0, top - scroller.clientHeight / 3);
}
