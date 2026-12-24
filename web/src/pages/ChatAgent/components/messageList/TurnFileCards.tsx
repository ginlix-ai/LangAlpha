/**
 * The files a turn produced, as a card deck under its last bubble.
 *
 * A long turn buries its deliverables: the paths are named somewhere in the
 * prose, or only inside a tool call nobody expands. The deck collects them
 * where the reader finishes reading, and collapses to a single card carrying
 * the count, so a turn that wrote six files still ends on one object.
 */
import React, { useLayoutEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, PanelRight } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { deckHeight, deckSlot, useDeckCollapse, type DeckGeometry } from '@/components/ui/cardDeck';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import { BotFileAttachment } from '../bots/BotFileAttachment';
import { describeFile, fileChange, useTurnFilesEntrance } from '../bots/turnFileFacts';
import { TurnFileMenuItems } from '../bots/TurnFileMenuItems';
import { fileKindIcon } from '../../utils/filePaths';
import type { OpenFileHandler } from '../../utils/fileLocation';
import type { TurnFile } from '../../utils/turnFiles';
import { playEntrance } from './transcriptMotion';
import './TurnFileCards.css';

/** Taller cards than the sources deck, since each carries a name and a meta line. */
const GEOMETRY: DeckGeometry = {
  cardHeight: 68,
  cardGap: 8,
  peekStep: 6,
  maxPeekLayers: 2,
  peekScaleStep: 0.02,
  minPeekScale: 0.9,
};

/** What a fan or a fold puts on the cards: a peek card's content, and the
 *  front card's count or its door. The front card's own name stays put. */
const FACES = '.turn-file-card:not(:first-child) > *, .turn-file-count, .turn-file-actions';

export interface TurnFileCardsProps {
  files: TurnFile[];
  /** The reader watched this turn run, so the deck arrives in its ending
   *  rather than being drawn there (see turnEndDelays). */
  entering?: boolean;
  onOpenFile: OpenFileHandler;
  onDownloadFile?: (path: string, workspaceId?: string) => void;
  /** Asks the host to bring the unfolded deck into view. Walking up to a scroll
   *  container and moving it does not work here: the nearest ancestor reporting
   *  a scrollable `overflow-y` is the transcript's content column, which CSS
   *  resolves to `auto` only because its `overflow-x` is hidden and which never
   *  scrolls; and the host re-asserts its own scroll position on every growth
   *  frame of the fan. Only the host can do this. */
  onReveal?: () => void;
}

/**
 * The deck under a regular thread's answer; in a bot's chat, the files
 * attached under its last message instead (`BotFileAttachment`), since a deck
 * as wide as the column runs past the bubble it belongs to.
 */
export function TurnFileCards(props: TurnFileCardsProps): React.ReactElement | null {
  const { bot } = useBotChatMode();
  return bot ? <BotFileAttachment {...props} /> : <TurnFileDeck {...props} />;
}

function TurnFileDeck({ files, entering = false, onOpenFile, onDownloadFile, onReveal }: TurnFileCardsProps): React.ReactElement | null {
  const { t } = useTranslation();
  const [fanned, setFanned] = useState(false);
  // A card's menu portals outside the deck, so an open menu suspends the
  // outside-click and Escape collapse: otherwise choosing Download would fold
  // the deck shut under the pointer, and Escape would close both at once.
  const [menuOpen, setMenuOpen] = useState(false);
  // The host's Publish dialog suspends the collapse as an open menu does.
  const [publishOpen, setPublishOpen] = useState(false);
  const n = files.length;
  const rootRef = useDeckCollapse({ open: fanned, onCollapse: () => setFanned(false), suspend: menuOpen || publishOpen });

  // The entrance rides the container, not the cards: a card's own transform
  // is what the fan animates, and an animation on that property outranks the
  // transition for as long as it is running.
  useTurnFilesEntrance(rootRef, entering);

  // A card's face arrives with the card, so what a fan or a fold puts on the
  // cards fades in over the slide instead of appearing on the first frame.
  // Played on the change: kept on as a CSS animation, it played again on every
  // face each time the deck was drawn anew (a mount, a thread coming back).
  const shownFan = useRef(fanned);
  useLayoutEffect(() => {
    if (shownFan.current === fanned) return;
    shownFan.current = fanned;
    const cancels = [...(rootRef.current?.querySelectorAll<HTMLElement>(FACES) ?? [])].map((face) => playEntrance(face));
    return () => cancels.forEach((cancel) => cancel());
  }, [fanned, rootRef]);

  // Unfolding is two things: the deck opens, and the transcript makes room for
  // it. The second is the host's to do, so it is asked in the same breath.
  const fan = () => {
    setFanned(true);
    onReveal?.();
  };

  if (n === 0) return null;

  return (
    <div
      ref={rootRef}
      className="turn-files"
      data-testid="turn-files"
      data-fanned={fanned}
      style={{ height: deckHeight(n, fanned, GEOMETRY) }}
    >
      {files.map((file, i) => {
        const { style, interactive } = deckSlot(i, n, fanned, GEOMETRY);
        const summarizing = !fanned && i === 0 && n > 1;
        const { name, kind, ext, meta: kindLine } = describeFile(file, t, fileChange(file));
        const Icon = kind ? fileKindIcon(kind) : null;
        const open = () => onOpenFile(file.path, file.workspaceId, file.location);

        return (
          <div
            key={`${file.workspaceId ?? ''}/${file.path}`}
            aria-hidden={interactive ? undefined : true}
            className="turn-file-card"
            style={{ height: GEOMETRY.cardHeight, ...style }}
          >
            {/* A peek card behind the front renders as a blank sheet: its name
                would bleed out below the front card as a garbled tail. */}
            {interactive && (
              <>
                <span className="turn-file-thumb" aria-hidden="true">
                  <span className="turn-file-sheet" />
                  <span className="turn-file-page">
                    {Icon && <Icon className="turn-file-glyph" />}
                    <span className="turn-file-ext">{ext.toUpperCase()}</span>
                  </span>
                </span>
                {/* The whole stripe is the primary target: this button carries
                    the name for its accessible label and stretches over the
                    card, so the menu trigger is the only thing clicking it can
                    miss. */}
                <button
                  type="button"
                  className="turn-file-hit"
                  aria-label={summarizing
                    ? t('chatView:chat.turnFiles.expand', { count: n, name })
                    : t('chatView:chat.turnFiles.openTitle', { path: file.path })}
                  title={summarizing ? undefined : file.path}
                  onClick={() => (summarizing ? fan() : open())}
                >
                  <span className="turn-file-name">{name}</span>
                  <span className="turn-file-meta">{kindLine}</span>
                </button>
                {summarizing ? (
                  <span className="turn-file-count" aria-hidden="true">
                    <span className="turn-file-badge">{n}</span>
                    <ChevronDown className="h-4 w-4" />
                  </span>
                ) : (
                  <span className="turn-file-actions">
                    <span className="turn-file-open" aria-hidden="true">
                      <PanelRight className="h-3.5 w-3.5" />
                      {t('chatView:chat.turnFiles.open')}
                    </span>
                    <DropdownMenu modal={false} onOpenChange={setMenuOpen}>
                      <DropdownMenuTrigger asChild>
                        <button
                          type="button"
                          className="turn-file-more"
                          aria-label={t('chatView:chat.turnFiles.moreActions')}
                        >
                          <ChevronDown className="h-3.5 w-3.5" />
                        </button>
                      </DropdownMenuTrigger>
                      <DropdownMenuContent align="end" sideOffset={4}>
                        <TurnFileMenuItems file={file} onOpenFile={onOpenFile} onDownloadFile={onDownloadFile} onPublishing={setPublishOpen} />
                      </DropdownMenuContent>
                    </DropdownMenu>
                  </span>
                )}
              </>
            )}
          </div>
        );
      })}
    </div>
  );
}
