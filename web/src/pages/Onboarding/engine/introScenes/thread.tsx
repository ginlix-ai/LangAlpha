import { useTranslation } from 'react-i18next';
import {
  ArrowLeft,
  BookMarked,
  Building2,
  FileText,
  RefreshCw,
} from 'lucide-react';
import { formatBytes, paddedClockTime, shortMonthDay } from '@/lib/format';
import { useLocale } from '@/hooks/useLocale';
import type { BaseIntroVisualId } from '../../registry';
import { CLOSE, Camera, REST, type Shot, shot } from './camera';
import { PAST, useSceneTime } from './clock';
import { Appear, UserBubble, pointerScript } from './kit';
import { PanelTab } from './panelParts';
import { ThreadPage } from './threadParts';
import { Reply, Timeline, ToolRow } from './transcriptParts';
import type { IntroScene } from './types';

/* The scene for the thread intro's memory step: the chat column beside
   the file panel, Memory open as a tab of its own, drawn the way the
   thread page draws it. The page is drawn whole and a camera
   frames the part each beat is about, resting where a pane reads whole.
   Labels are the app's own strings. The file panel step lives in
   `threadFiles`. */
/* eslint-disable react-refresh/only-export-components -- scene module:
   private scene components, one record export */

/* ── thread · step 2: long-term memory ─────────────────────────────────── */

/** "Today" on the scene's clock: when a file saved in the scene changed. */
const SAVED_AT = new Date(2026, 9, 21, 14, 5);

/** A standing preference, not a fact about a trade: under an answer that
    leaned on the Street's targets, the user asks the agent to remember how
    they want write-ups done. The agent writes it to its own topic file in
    user memory and adds a line for it to the index, `memory.md`, then says
    what changes; the Memory tab lists the new file and shows the index as
    changed today. The pointer opens the file to show what was kept.
    Positions are px on the thread page: report_style.md is listed fourth
    once it lands. The thread is sized so that, once the turn is in, its top
    edge falls between two messages. */
const MEM = {
  /** The thread so far, the oldest exchange first: it runs off the top as
      the new turn comes in. */
  close: {
    ask: 'How did AVGO close today?',
    answer: '**$349.80**, up 1.9% on the day, on volume a third above its average.',
  },
  date: { ask: 'When does AVGO report?', answer: '**Thursday, Dec 10**, after the close.' },
  earlier: 'Is AVGO worth adding before earnings?',
  street:
    "**The Street's average target is $410**, 17% above spot, and 31 of 38 analysts " +
    'rate it a buy. Most expect AI revenue to beat again, and two brokers raised their ' +
    'targets this week.',
  ask: 'Remember: bottom line first, one page, no sell-side targets.',
  typeAsk: 250,
  cps: 30,
  sendAsk: 2550,
  save: 2850,
  saved: 3400,
  /** The index edit that follows the write. */
  index: 3450,
  indexed: 3850,
  file: 'report_style.md',
  /** What the app calls the file: its name with underscores as spaces. */
  topic: 'report style',
  reply:
    'Saved. Every write-up will open with the call, fit on a page, and leave Street targets out.',
  replyAt: 4000,
  listed: 5500,
  click: 6600,
  open: 6680,
  length: 9400,
};

/** To the new file's row in the listing and a click on it, then out of
    the way to the page's corner. */
const MEM_POINTER = pointerScript(
  { at: 5900, x: 352, y: 236 },
  {
    file: { x: 252, y: 166, arrive: 6500, click: MEM.click, leave: 6800 },
    rest: { x: 372, y: 300, arrive: 7400 },
  }
);

/** The camera: on the chat with the composer and the answer above it as
    the ask is typed, held there as the save lands and the reply comes in;
    across to the Memory tab as its listing picks up the new file; then in
    on the file once it opens. */
const MEM_SHOTS: [Shot, ...Shot[]] = [
  shot(0, 160, 198, REST),
  shot(5700, 240, 132, REST, 800),
  shot(7600, 267, 110, CLOSE, 800),
];

/** One file in the memory list: its name, then size and when it changed
    (the time of day when that was today). */
function MemoryFile({
  name,
  bytes,
  modified,
  today = false,
  hover = false,
}: {
  name: string;
  bytes: number;
  modified: Date;
  today?: boolean;
  hover?: boolean;
}) {
  const locale = useLocale();
  const when = today ? paddedClockTime(modified, locale) : shortMonthDay(modified, locale);
  return (
    <div
      className="flex min-w-0 items-center gap-1.5 px-1.5 py-1.5"
      style={{ background: hover ? 'var(--color-bg-hover)' : undefined }}
    >
      <FileText
        className="h-[9px] w-[9px] shrink-0"
        style={{ color: 'var(--color-text-tertiary)' }}
      />
      <span className="flex min-w-0 flex-col gap-[3px]">
        <span
          className="truncate text-[8px] leading-none"
          style={{ color: 'var(--color-text-primary)' }}
        >
          {name}
        </span>
        <span className="text-[6px] leading-none" style={{ color: 'var(--color-text-tertiary)' }}>
          {formatBytes(bytes, locale)} · {when}
        </span>
      </span>
    </div>
  );
}

/** The Memory tab's list (`MemoryPanel`): the User / Workspace switch, the
    folder it lists, and the files in it, memory.md first and the rest A to
    Z. Once the save lands the new file takes its place in that order and
    the index reads as changed today. */
function MemoryList() {
  const { t } = useTranslation();
  const now = useSceneTime();
  const saved = now >= MEM.listed;
  const tiers = [t('filePanel:memoryPanel.tierUser'), t('filePanel:memoryPanel.tierWorkspace')];
  return (
    <>
      <div
        className="flex items-center justify-between border-b px-1.5 py-1"
        style={{ borderColor: 'var(--color-border-muted)' }}
      >
        <span
          className="flex gap-0.5 rounded-[4px] p-[1.5px]"
          style={{ background: 'var(--color-border-muted)' }}
        >
          {tiers.map((tier, i) => (
            <span
              key={tier}
              className="rounded-[3px] px-1.5 py-[3px] text-[7px] font-medium leading-none"
              style={
                i === 0
                  ? { background: 'var(--color-bg-page)', color: 'var(--color-text-primary)' }
                  : { color: 'var(--color-text-tertiary)' }
              }
            >
              {tier}
            </span>
          ))}
        </span>
        <RefreshCw className="h-2 w-2 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
      </div>
      <span
        className="px-1.5 pb-0.5 pt-1.5 text-[6px] leading-none"
        style={{ color: 'var(--color-text-tertiary)' }}
      >
        .agents/user/memory/
      </span>
      <MemoryFile
        name="memory.md"
        bytes={saved ? 1342 : 1108}
        modified={saved ? SAVED_AT : new Date(2026, 9, 9)}
        today={saved}
      />
      <MemoryFile name="data_sources.md" bytes={486} modified={new Date(2026, 8, 30)} />
      <MemoryFile name="investor_profile.md" bytes={912} modified={new Date(2026, 7, 14)} />
      <Appear at={MEM.listed}>
        <MemoryFile
          name={MEM.file}
          bytes={418}
          modified={SAVED_AT}
          today
          hover={now >= MEM_POINTER.beats.file.arrive}
        />
      </Appear>
      <MemoryFile name="trade_preferences.md" bytes={655} modified={new Date(2026, 8, 12)} />
    </>
  );
}

/** A memory file open in the Memory tab: back, its path, then the file as
    Markdown, its frontmatter left out as the app leaves it out. The body is
    the rule first, then why it holds. */
function MemoryViewer() {
  const rules = [
    'Lead with the bottom line, then the evidence.',
    'One page at most.',
    'No sell-side price targets. Give your own view.',
  ];
  return (
    <Appear at={MEM.open} className="flex flex-1 flex-col">
      <div
        className="flex items-center gap-1 border-b px-1.5 py-[5px]"
        style={{ borderColor: 'var(--color-border-muted)' }}
      >
        <ArrowLeft className="h-2 w-2 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
        <span
          className="truncate text-[7px] font-semibold leading-none"
          style={{ color: 'var(--color-text-primary)' }}
        >
          .agents/user/memory/{MEM.file}
        </span>
      </div>
      <div className="flex flex-col gap-2 px-2.5 py-2.5">
        <span
          className="text-[12px] font-semibold leading-none"
          style={{ color: 'var(--color-text-primary)' }}
        >
          Report style
        </span>
        <span className="text-[8px] leading-snug" style={{ color: 'var(--color-text-secondary)' }}>
          How every write-up should read.
        </span>
        <ul className="flex flex-col gap-1.5 pl-3">
          {rules.map((rule) => (
            <li
              key={rule}
              className="list-disc text-[8px] leading-snug marker:text-[var(--color-text-tertiary)]"
              style={{ color: 'var(--color-text-secondary)' }}
            >
              {rule}
            </li>
          ))}
        </ul>
        <span className="text-[8px] leading-snug" style={{ color: 'var(--color-text-secondary)' }}>
          <b className="font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            Why:
          </b>{' '}
          wants a judgement, not the Street&apos;s consensus.
        </span>
      </div>
    </Appear>
  );
}

function Memory() {
  const t = useSceneTime();
  const { t: tr } = useTranslation();
  const overview = tr('toolArtifact:tool.companyOverview');
  return (
    <Camera shots={MEM_SHOTS} pointer={MEM_POINTER}>
      <ThreadPage
        title="AVGO earnings"
        stack="bottom"
        tabs={
          <>
            <PanelTab icon={FileText} label="notes.md" />
            <PanelTab icon={BookMarked} label={tr('filePanel:tabs.memory')} active />
          </>
        }
        ask={{ text: MEM.ask, at: MEM.typeAsk, send: MEM.sendAsk, cps: MEM.cps }}
        chat={
          <>
            <UserBubble at={PAST}>{MEM.close.ask}</UserBubble>
            <Reply text={MEM.close.answer} />
            <UserBubble at={PAST}>{MEM.date.ask}</UserBubble>
            <Reply text={MEM.date.answer} />
            <UserBubble at={PAST}>{MEM.earlier}</UserBubble>
            <Timeline>
              <ToolRow icon={Building2} settled={{ label: overview, pill: 'AVGO' }} />
            </Timeline>
            <Reply text={MEM.street} />
            <UserBubble at={MEM.sendAsk + 80} wrap>
              {MEM.ask}
            </UserBubble>
            <Timeline>
              <ToolRow
                icon={BookMarked}
                running={{
                  label: tr('toolArtifact:inProgress.addingMemoryTopic', { topic: MEM.topic }),
                }}
                settled={{ label: tr('toolArtifact:completed.addedMemory'), pill: MEM.topic }}
                at={MEM.save}
                done={MEM.saved}
              />
              {/* the index names no topic, so its row carries no pill */}
              <ToolRow
                icon={BookMarked}
                running={{ label: tr('toolArtifact:inProgress.updatingMemory') }}
                settled={{ label: tr('toolArtifact:completed.updatedMemory') }}
                at={MEM.index}
                done={MEM.indexed}
              />
            </Timeline>
            <Reply text={MEM.reply} at={MEM.replyAt} cps={110} />
          </>
        }
        panel={t >= MEM.open ? <MemoryViewer /> : <MemoryList />}
      />
    </Camera>
  );
}

export const threadScenes = {
  memory: { Scene: Memory, length: MEM.length, anchor: 'right' },
} satisfies Partial<Record<BaseIntroVisualId, IntroScene>>;
