import { useTranslation } from 'react-i18next';
import { TickerLabel } from '@/components/TickerLogo';
import { ArrowRight, CandlestickChart, ExternalLink, Menu, TextSelect } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import { fixed2, signedFixed2 } from '@/lib/format';
import { formatLayerAsOf } from '@/pages/MarketView/utils/layerDisplay';
import type { FinanceIntroVisualId } from './visuals';
import { CLOSE, Camera, REST, type Shot, VIEW, shot } from '@/pages/Onboarding/engine/introScenes/camera';
import { Candles, LayerLabel } from './candles';
import {
  ChartCommentTools,
  CommentBox,
  CommentCard,
  CommentPin,
  CommentReplyLine,
  DragArea,
  FoldedIntervals,
  ModeHint,
  PublishRow,
  QueuedDeck,
  SentComment,
  SpotOutline,
  ToolBtn,
  besidePin,
  dragBox,
  queueButton,
  useDeckPlaceholder,
  useRegionLabel,
} from './chartTools';
import { StockPriceCard } from '@/pages/Onboarding/engine/introScenes/charts';
import { PAST, useSceneTime } from '@/pages/Onboarding/engine/introScenes/clock';
import { Appear, Loader, Typed, UserBubble, pointerScript, signColor } from '@/pages/Onboarding/engine/introScenes/kit';
import {
  NVDA,
  NVDA_EVENTS,
  NVDA_LAST,
  NVDA_LAYER,
  NVDA_PREV,
  NVDA_QUOTE,
  chartScale,
} from './nvdaSeries';
import { PanelTab } from '@/pages/Onboarding/engine/introScenes/panelParts';
import { PANEL_W, ThreadPage } from '@/pages/Onboarding/engine/introScenes/threadParts';
import { HEADER_H } from '@/pages/Onboarding/engine/introScenes/transcriptParts';
import { Reply, Transcript } from '@/pages/Onboarding/engine/introScenes/transcriptParts';
import type { IntroScene } from '@/pages/Onboarding/engine/introScenes/types';

/* The thread intro's chart step: a chart tab in the file panel
   (`MarketChartSurface` in its compact form, as `ChartTab` hosts it). The
   user turns comment mode on, drags across the earnings gap and the fade,
   asks about it in the comment box and adds it to the queue, then sends it
   from the thread's composer; the agent publishes a layer labelling the news
   behind the move on the same chart, with the layer's card in the
   transcript, and answers under the comment. A camera follows the work
   across the page: the chart, the composer, the reply, then the chart
   again, where the comment's pin opens on the answer. */
/* eslint-disable react-refresh/only-export-components -- scene module:
   private scene components, one record export */

/* ── layout, in the page's px ──────────────────────────────────────────── */

/** The panel's left edge, past the chat column. */
const PANEL_X = VIEW.width - PANEL_W;
/** The chart card sits on the panel's ground, inset 4px top and 5px around. */
const CARD = {
  x: PANEL_X + 1 + 5,
  y: HEADER_H + 4,
  w: PANEL_W - 1 - 10,
  h: VIEW.height - HEADER_H - 4 - 5,
};
const TOOLBAR_H = 18;
const SUBROW_H = 19;
/** The chart inside the card, under its toolbar and the stats row. */
const CHART = {
  x: CARD.x + 1,
  y: CARD.y + 1 + TOOLBAR_H + SUBROW_H,
  w: CARD.w - 2,
  h: CARD.h - 2 - TOOLBAR_H - SUBROW_H,
};
const SCALE = chartScale(NVDA, CHART.w, CHART.h);
const toPage = (x: number, y: number) => ({ x: CHART.x + x, y: CHART.y + y });

/** The toolbar from its right end: the trail's two buttons, then the menu
    and Comment, before it has a count to its right. */
const COMMENT_BTN = {
  x: CARD.x + CARD.w - 1 - 5 - (11 + 2 + 11) - 4 - (11 + 2) - 5.5,
  y: CARD.y + 1 + TOOLBAR_H / 2,
};
/** The thread composer's send button. */
const SEND = { x: PANEL_X - 10 - 7 - 8, y: VIEW.height - 10 - 7 - 8 };

const { earnings: EARNINGS, exportRule: EXPORT_RULE } = NVDA_EVENTS;

/** The earnings gap and the slide that filled it, Aug 27 to Sep 11,
    dragged from its top left. Its pin's tail is where the drag was let go. */
const REGION = {
  x0: SCALE.x(EARNINGS.i) - SCALE.step / 2,
  y0: SCALE.y(187.6),
  x1: SCALE.x(20) + SCALE.step / 2,
  y1: SCALE.y(169.9),
};
const REGION_DATES = ['2026-08-27', '2026-09-11'] as const;
const BOX_W = 100;
const BOX = besidePin(SCALE, REGION.x1, REGION.y1, BOX_W);
const QUEUE = queueButton(BOX, BOX_W);
const CARD_W = 110;
const COMMENT_CARD = besidePin(SCALE, REGION.x1, REGION.y1, CARD_W);
/** On the pin, in page px. */
const ON_PIN = toPage(REGION.x1 + 5, REGION.y1 - 5);

const CH = {
  arm: 850,
  press: 1350,
  release: 2050,
  note: 2250,
  queue: 3450,
  /** The box closes on Add to queue, leaving the pin and the queue's row. */
  added: 3600,
  send: 5000,
  think: 5200,
  draw: 5500,
  drawn: 6300,
  answer: 6600,
  open: 8900,
  length: 10400,
};

const NOTE = 'Why did this fade?';
const ANSWER =
  'It faded on news: a **new export rule** on Sep 8 took 3% off in a day, and the slide ran through the gap to **170.60**.';

/** The camera: on the panel whole, the chart card from its toolbar to its
    volume and an edge of the chat beside it, as the region is taken and
    the comment written; across to the chat as it waits in the composer,
    held there as it goes and the reply comes in above it; then in on the
    chart as its labels land and the comment's pin opens on the answer. */
const SHOTS: [Shot, ...Shot[]] = [
  shot(0, 240, 132, REST),
  shot(4500, 160, 198, REST, 850),
  shot(8500, 267, 205, CLOSE, 900),
];

/** Comment on; the drag from the region's corner, pressed over the dwell,
    to its far corner and off it; Add to queue in the box; send in the
    composer; and the comment's pin, clicked to open its card. */
const POINTER = pointerScript(
  { at: 150, x: 352, y: 168 },
  {
    comment: { ...COMMENT_BTN, arrive: 650, click: CH.arm, leave: 1000 },
    anchor: { ...toPage(REGION.x0, REGION.y0), arrive: 1300, leave: 1400 },
    release: { ...toPage(REGION.x1, REGION.y1), arrive: 2050 },
    clear: { ...toPage(REGION.x1 - 6, REGION.y1 + 12), arrive: 2350 },
    queue: { ...toPage(QUEUE.x, QUEUE.y), arrive: 3300, click: CH.queue, leave: 3700 },
    send: { ...SEND, arrive: 4800, click: CH.send, leave: 5300 },
    pin: { ...ON_PIN, arrive: 8700, click: CH.open - 60 },
  }
);

/* ── the chart tab ─────────────────────────────────────────────────────── */

/** The ticker legend that leads the compact toolbar (`LegendLead`): symbol,
    price and currency, the change, and the feed's status. Cut short with an
    ellipsis when the row runs out, as the lead is the one thing that gives. */
function LegendLead() {
  const { t } = useTranslation();
  const locale = useLocale();
  const change = NVDA_LAST - NVDA_PREV;
  const tint = { color: signColor(change) };
  return (
    <span
      className="min-w-0 flex-1 overflow-hidden text-ellipsis whitespace-nowrap text-[5.5px] leading-none tabular-nums"
      style={{ color: 'var(--color-text-secondary)' }}
    >
      <span className="text-[6px] font-semibold" style={{ color: 'var(--color-text-primary)' }}>
        <TickerLabel symbol="NVDA" />
      </span>{' '}
      <span className="font-mono font-semibold" style={tint}>
        {fixed2(NVDA_LAST, locale)}
      </span>{' '}
      <span className="text-[4.8px]">USD</span>{' '}
      <span className="font-mono" style={tint}>
        {signedFixed2(change, locale)} ({signedFixed2((change / NVDA_PREV) * 100, locale)}%)
      </span>{' '}
      <span
        className="inline-block h-[3px] w-[3px] rounded-full align-middle"
        style={{ background: 'var(--color-profit)' }}
      />{' '}
      <span className="text-[5px]">{t('marketView:quote.live')}</span>
    </span>
  );
}

/** The day's figures under the toolbar (`LegendStats`), key then value. */
function LegendStats() {
  const { t } = useTranslation();
  const locale = useLocale();
  const q = NVDA_QUOTE;
  const pct = ((NVDA_LAST - q.prev) / q.prev) * 100;
  const stats: [string, string, string?][] = [
    [t('marketView:quote.open'), fixed2(q.open, locale)],
    [t('marketView:quote.high'), fixed2(q.high, locale)],
    [t('marketView:quote.low'), fixed2(q.low, locale)],
    [t('marketView:quote.close'), fixed2(NVDA_LAST, locale)],
    [t('marketView:quote.volume'), q.vol],
    [t('marketView:quote.prevClose'), fixed2(q.prev, locale)],
    [t('marketView:quote.range52w'), `${fixed2(q.lo52, locale)}–${fixed2(q.hi52, locale)}`],
    [t('marketView:quote.change'), `${signedFixed2(pct, locale)}%`, signColor(pct)],
  ];
  return (
    <div
      className="flex shrink-0 flex-wrap content-center gap-x-[5px] gap-y-[2px] border-b px-[5px] font-mono text-[5px] leading-none tabular-nums"
      style={{ height: SUBROW_H, borderColor: 'var(--color-border-default)' }}
    >
      {stats.map(([key, value, color]) => (
        <span key={key} className="whitespace-nowrap">
          <span style={{ color: 'var(--color-text-tertiary)' }}>{key}</span>{' '}
          <span style={{ color: color ?? 'var(--color-text-primary)' }}>{value}</span>
        </span>
      ))}
    </div>
  );
}

/** The compact chart in the panel: the legend and the folded interval
    picker, the comment tools and the menu, then the tab's own actions,
    add to context and open in MarketView. */
function PanelChart() {
  const t = useSceneTime();
  const place = useRegionLabel(...REGION_DATES);
  const drafting = t >= CH.release && t < CH.added;
  const answered = t >= CH.answer;
  const open = t >= CH.open;
  const pin = t < CH.send ? 'queued' : t < CH.think ? 'sent' : answered ? 'sent' : 'working';
  return (
    <div
      className="flex flex-1 flex-col px-[5px] pb-[5px] pt-1"
      style={{ background: 'var(--color-bg-page)' }}
    >
      <div
        className="flex flex-1 flex-col overflow-hidden rounded-[4px] border"
        style={{ borderColor: 'var(--color-border-default)', background: 'var(--color-bg-card)' }}
      >
        <div
          className="flex shrink-0 items-center gap-1 border-b px-[5px]"
          style={{ height: TOOLBAR_H, borderColor: 'var(--color-border-default)' }}
        >
          <LegendLead />
          <FoldedIntervals />
          <span className="flex items-center gap-[2px]">
            <ChartCommentTools
              on={t >= CH.arm}
              open={t >= CH.added ? 1 : 0}
              unread={answered && !open ? 1 : 0}
            />
            <ToolBtn icon={Menu} />
          </span>
          <span className="flex items-center gap-[2px]">
            <ToolBtn icon={TextSelect} />
            <ToolBtn icon={ExternalLink} />
          </span>
        </div>
        <LegendStats />
        <Candles series={NVDA} scale={SCALE}>
          {t >= CH.arm && <ModeHint at={CH.arm} />}
          <LayerLabel scale={SCALE} el={EARNINGS} at={CH.drawn} />
          <LayerLabel scale={SCALE} el={EXPORT_RULE} at={CH.drawn} />
          {t >= CH.press && t < CH.release && (
            <DragArea {...dragBox(REGION, POINTER.path, CHART, t, CH)} />
          )}
          {(drafting || open) && <SpotOutline picked={drafting} {...REGION} />}
          {drafting && (
            <>
              <CommentPin n={1} state="draft" left={REGION.x1} top={REGION.y1} />
              <CommentBox
                left={BOX.left}
                top={BOX.top}
                width={BOX_W}
                head={place}
                pressed={CH.queue}
                text={t >= CH.note ? <Typed text={NOTE} at={CH.note} cps={18} /> : undefined}
              />
            </>
          )}
          {t >= CH.added && (
            <CommentPin
              n={1}
              state={pin}
              unread={answered && !open}
              open={open}
              left={REGION.x1}
              top={REGION.y1}
            />
          )}
          {open && (
            <CommentCard
              left={COMMENT_CARD.left}
              top={COMMENT_CARD.top}
              width={CARD_W}
              n={1}
              words={NOTE}
              reply={ANSWER}
            />
          )}
        </Candles>
      </div>
    </div>
  );
}

/* ── the transcript ────────────────────────────────────────────────────── */

/** What the layer's card lists for it: its as-of (the last bar it was built
    on) and the agent's summary. */
const AS_OF = '2026-10-21';
const SUMMARY =
  'The Aug 27 gap faded on news: a new export rule on Sep 8 started the slide to 170.60.';

/** The layer's card in a thread (`InlineChartLayerCard` with no live chart
    beside it), right after the run that published it: the candle glyph, the
    chart and how many layers, and Open chart; then each layer with its as-of
    and summary. */
function LayerCard() {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <Appear at={CH.drawn} pop>
      <div
        className="overflow-hidden rounded-[6px] border"
        style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
      >
        <div
          className="flex items-center gap-[5px] border-b px-[7px] py-[5px]"
          style={{ borderColor: 'var(--color-border-muted)' }}
        >
          <CandlestickChart
            className="h-2 w-2 shrink-0"
            style={{ color: 'var(--color-text-tertiary)' }}
          />
          <span
            className="min-w-0 flex-1 truncate text-[6.5px] leading-none"
            style={{ color: 'var(--color-text-primary)' }}
          >
            <span className="font-semibold">NVDA</span>
            <span style={{ color: 'var(--color-text-tertiary)' }}>{' · 1D · '}</span>
            <span style={{ color: 'var(--color-text-secondary)' }}>
              {t('marketView:layers.count', { count: 1 })}
            </span>
          </span>
          <span
            className="flex shrink-0 items-center gap-[2px] rounded-[3px] border px-[5px] py-[2px] text-[6px] leading-none"
            style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}
          >
            {t('chatView:chat.chartLayerCard.open')}
            <ArrowRight className="h-[6px] w-[6px]" />
          </span>
        </div>
        <div className="flex flex-col gap-[3px] px-[7px] py-[6px]">
          <span className="flex items-baseline justify-between gap-[6px] leading-none">
            <span
              className="min-w-0 truncate text-[6.5px] font-medium"
              style={{ color: 'var(--color-text-primary)' }}
            >
              {NVDA_LAYER}
            </span>
            <span
              className="shrink-0 font-mono text-[5px] tabular-nums"
              style={{ color: 'var(--color-text-tertiary)' }}
            >
              {t('marketView:layers.asOf', { date: formatLayerAsOf(AS_OF, locale) })}
            </span>
          </span>
          <span
            className="text-[6px] leading-[1.55]"
            style={{ color: 'var(--color-text-secondary)' }}
          >
            {SUMMARY}
          </span>
        </div>
      </div>
    </Appear>
  );
}

/** The chat column: a thread with history, then the comment as it goes out
    and the turn that answers it. */
function Chat() {
  const t = useSceneTime();
  const place = useRegionLabel(...REGION_DATES);
  return (
    <>
      {/* a thread with history, scrolled to its newest lines, the oldest
          running off the top as the turn comes in */}
      <Transcript settled>
        <UserBubble at={PAST}>When did NVDA last report?</UserBubble>
        <Reply text="**Aug 26**, after the close. Data-center revenue beat, and guidance came in above estimates." />
        <UserBubble at={PAST}>Chart NVDA since earnings</UserBubble>
        <StockPriceCard
          sym="NVDA"
          price="$182.42"
          change={7.18}
          period="2026-08-13, 2026-10-21"
          series={NVDA.bars.map((b) => b.c)}
          high="$186.90"
          low="$170.60"
          vol="181.5M"
          at={PAST}
        />
        <Reply text="It gapped to **186.90** on Aug 27, then gave most of it back by mid-September." />
        <SentComment at={CH.send} words={NOTE} place={place} />
        {t >= CH.think && t < CH.draw && (
          <Loader color="var(--color-icon-muted)" className="text-[10px]" />
        )}
        <PublishRow at={CH.draw} done={CH.drawn} />
        {t >= CH.drawn && <LayerCard />}
        <CommentReplyLine at={CH.answer} read={CH.open} text={ANSWER} />
      </Transcript>
    </>
  );
}

function ChartPanel() {
  const t = useSceneTime();
  const placeholder = useDeckPlaceholder();
  const place = useRegionLabel(...REGION_DATES);
  const queued = t >= CH.added && t < CH.send;
  return (
    <Camera shots={SHOTS} pointer={POINTER}>
      <ThreadPage
        title="NVDA earnings"
        tabs={<PanelTab icon={CandlestickChart} label="NVDA" active />}
        chat={<Chat />}
        panel={<PanelChart />}
        dock={{
          chip: queued ? <QueuedDeck at={CH.added} words={NOTE} place={place} /> : undefined,
          placeholder: queued ? placeholder : undefined,
          ready: queued,
          sendAt: [CH.send],
        }}
      />
    </Camera>
  );
}

export const threadChartScenes = {
  chartPanel: { Scene: ChartPanel, length: CH.length, anchor: 'right' },
} satisfies Partial<Record<FinanceIntroVisualId, IntroScene>>;
