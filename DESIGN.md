# LangAlpha Web Design System — "Quiet Workspace"

The visual language of the web app (`web/`): a quiet, charcoal-and-paper research
workspace where **content is the interface** and color is reserved for meaning.
Tokens are the single source of truth — every value below lives in
`web/src/styles/tokens.css`, and every `var(--color-*)` referenced anywhere must
be declared there (enforced by `web/src/styles/__tests__/tokenRefs.test.ts`).

## Identity

- **Temperature**: dark charcoal layers / light plain gray, no tint. No decorative
  gradients anywhere.
- **Accent**: burnished amber — `#E9954A` (dark) / `#D07D33` (light). It is an
  **annotation color, not a brand fill** (see Accent discipline).
- **Radius**: soft, growing with the element. Pick from the scale, never a new value:
  4px inline code · 6px thumbnails · 8px (`--radius`) the default for rows, tables
  and most surfaces, and the user's avatar up to 36px · 12px transcript file cards
  and the 48px settings avatar · 16px the chat composer and the rows stacked on it ·
  pills (half the height) for chips, tags and agent avatars. A corner nested in
  another is the outer one less the gap between them.
  - **The composer stack follows the card style** (`--cs-composer-*` in
    `web/src/styles/cardStyle.css`): the composer, the todo tab tucked behind it
    and the rows with a surface above it (the error, the restore offer, the disk
    warning) share one corner. Balanced: 16, with an 8px send button 8px in from the
    right and bottom edges (16 - 8). Terminal: 6, with a 3px send button.
    Soft: 22, off the scale because its buttons are pills, so the send button
    is round and the rows' text sits 14px in to clear the corner. Change the
    composer's radius and the send button's radius or inset together, or the
    corner pinches.
- **Depth**: borders first, shadows second (`--shadow-card` is the only card
  shadow); never glows.

## Palette (both themes live in tokens.css)

| Role | Dark | Light |
|---|---|---|
| Page ground | `hsl(var(--background))` charcoal ~#191919 | white |
| Canvas for recessed wells (the PDF viewer); every page sits on the page ground | = page | `#F4F4F4` plain gray |
| Cards | `hsl(var(--card))` ~#202020 | white + `#E6E6E6` hairline |
| Elevated (menus, tooltips) | `#2A2B2E` | `#F6F6F6` |
| Primary text | `#E6E6E4` | `#1F1F1E` |
| Secondary, tertiary, quaternary text (each holds 4.5:1) | `#9B9FA6`, 62%, 55% of primary | `#5F5E5A`, `#716F6B`, `#767571` |
| Focus ring | = primary text | = primary text |
| Bright amber (update icon, navigation markers) | `#FFAA21` | `#FFAA21` |
| Progress fill | `#FFAA21` | `#BF6E00` |
| Accent (annotation) | `#E9954A` | `#D07D33` |
| Primary button | `#ECECEA` bg / `#1A1B1D` text | `#1F1D1A` bg / `#FAF9F7` text |
| Profit / loss | `#3FB950` / `#F85149` | `#1A7F37` / `#CF222E` |
| Pick, in a page's comment layer (`--color-info`) | `#6E9EF7` | `#4477D4` |
| Warning | `#D8B04C` | `#B45309` |

Background roles (`bg-page` → `bg-canvas` → `bg-card`/`bg-tool-card` →
`bg-elevated`, `bg-input`, `bg-popover`) are documented in the comment block
above the background group in `tokens.css` — pick by surface role, never by
matching a hex. Floating surfaces deliberately do not share one fill yet; don't
converge one of them in isolation.

## Typography

| Role | Face | How |
|---|---|---|
| Display / headings | **Sora** | `.title-font` (`--font-ui`, tracking −0.01em) |
| UI + body | **Geist** (+ Noto Sans SC for CJK) | `--font-ui` / `--font-content` |
| Data, numbers, kickers | **JetBrains Mono** | literal stack at call sites (`'JetBrains Mono', 'Menlo', monospace`) |

Tabular numerals (`font-variant-numeric: tabular-nums`) wherever digits align.

## Accent discipline (the rule that makes the system)

Use graphite for controls, selected rows, avatar placeholders and chips.
Pair `--color-graphite-soft` with `--color-graphite` for text and icons. The
light pair is `#EEEEEE` and `#363635`, the dark pair `#303134` and `#E6E6E4`.
Widgets retain `--color-accent-soft` as a translucent neutral overlay.
Focused fields take a graphite edge. A mark over text needs a translucent
background so the words remain visible.

Use bright amber (`--color-accent-bright`) behind an ink glyph or beside a
label that already conveys the state. The update arrow and navigation
markers use this shade. Pair `--color-progress-fill` with a
`--color-border-default` track so the bar clears 3:1 in both themes. Keep
`--color-accent-primary` for annotation strokes and standalone marks.

Keep button fills, focus rings and card borders neutral. Navigation can
mark selection at the edge of the sidebar, bottom bar or watchlist.

**A box you pick or open says it with its edge, never a grey fill.** The edge
is faint at rest, firmer under the pointer and full ink once picked, with the
filled mark where there is one. It stays on its own ground throughout: a grey
box reads as disabled, takes small text on it under 4.5:1, and vanishes on a
raised dialog in the dark theme. `choiceEdge` (`web/src/components/ui/choice-edge.ts`)
is that edge for choice cards, picked chips and drop zones; clickable cards
drawn in CSS use the same tokens. Grey (`--color-bg-hover`) is for what has no
edge of its own: a row, a menu item, a quiet or outline button. The picked half
of a segmented control keeps its fill, because the frame belongs to the whole.

Menus, pickers and autocomplete lists use `--color-bg-hover` for the row
under the pointer or highlighted by the keyboard. Keep the inset focus
outline on menu items and options for keyboard navigation.

The composer's suggestion lists (bots, files, commands) differ, because focus
stays in the text field and the row Enter will choose has no focus outline.
Its fill is the only mark, and `--color-bg-hover` barely shows on the raised
menu, so it takes 10% of `--color-text-primary`. It never takes an edge
stripe: those are for navigation.

The rule governs the product's own surfaces. Illustrations that *depict* the
product are not one of them: the onboarding intro panels draw a miniature of the
app rather than being part of it, and they carry the accent structurally, in
washes, glows and fills. A picture of a branded thing reads as brand, not as
state. The alternative is a picture whose color has to be kept in step with the
brand by hand, which is how that panel spent a rebrand still showing the old one.

**The sign-in page is exempt**, and the reason
is that the rule has nothing to bite on there. It carries no chrome, no
navigation and no data, so there is nothing for the accent to annotate. Amber
is its whole interaction vocabulary instead: the submit button has always taken the
fill on hover, and keyboard focus takes the same fill rather than inventing a
second language for the same "about to act" state. Focus is not left to hue
alone, since hue is what a color deficiency flattens: an underline by default, a
doubled edge on the boxed controls, an outline under forced colors. The exemption
is the `.login-page` surface itself, not the route it mounts on: the same build
serves the app from that route once someone is signed in.

Semantic color (profit/loss/warning/danger) is separate from the accent and
never substitutes for it.

**Blue is the comment layer's pick color**, and only that: on an HTML file in
comment mode, the outline and the word box showing what a click would
pick. It is a question, not a mark, so it never stays on anything; once a
comment exists, what it marks is amber. A neutral grey cannot do the job,
because the page under the layer keeps its own colors: a grey suited to the
app's theme vanishes over a page in the other, and passes for one of the
page's own borders in either.

## Status & liveness vocabulary

- **Live work** renders an amber liveness glyph beside text that says what is
  running, never a spinning lucide icon. The ascii `Loader`
  (`web/src/components/ui/loader.tsx`) marks running rows, chips and cards.
- **A turn shows one live mark at a time.** While a step runs, its row or the
  status line carries the glyph; while the answer types, the text is the sign.
  When neither has shown for a moment, a breathing dot
  (`web/src/components/ui/breathing-dot.tsx`) fades in under the reply, on the
  steps' icon column: the agent at work with nothing yet to show for it. It
  fades in place and never travels. Reduced motion slows the glyph and the dot
  rather than stopping them: a mark that changes in place is not movement
  across the screen. When the end of the turn is out of the reader's sight,
  below the view or under the composer, the jump-to-latest arrow carries the
  dot instead, so a view left above a reply still arriving does not read as a
  finished one.
- **A running label shimmers**, and it is the one looping text treatment:
  `TextShimmer` sweeps the title of a running tool call, the reasoning row's
  label while it streams, the reader's own message while it is still being
  delivered (pending, steering or queued), and a chart's loading label. It
  ends with the work, it stops under reduced motion, and nothing else loops on
  text.
- **Completed** on dense surfaces (nav subagent rows) renders **no glyph**:
  absence of the liveness glyph is the done state. Roomier surfaces (status
  bar) may keep a celebratory check.
- Exceptional terminal states keep informative glyphs (error = alert,
  cancelled = stop, spawned-idle = hollow circle).
- **A notice is as loud as what it needs from the reader.** At a glance it says
  what happened, whether it sorts itself out, and what to do now. Every one in a
  chat or in settings (a failure, a limit, a rule, a machine that is away) is
  `NoticePanel` (`web/src/components/ui/notice-panel.tsx`):
  - One look: a hairline on the page's surface, never a fill, with one size of
    text and button that the panel sets.
  - The filled button means it is the reader's turn. Where the work has
    stopped, the one button most likely to put it right is filled. Where it
    goes on by itself (a turn waiting for its computer), or nothing is held up,
    every button is outlined. Never two filled.
  - The glyph alone carries the tone: red for a failure (`CircleAlert`), amber
    for something the reader can put right, grey for information. One problem
    has one glyph wherever it shows: a machine that is away is `Unplug`, in
    amber.
  - The title says what happened and the words after it what to do, on one line
    where they fit.
  - Buttons sit beside the words. In a narrow panel two or more go under them,
    in line with the words, so the sentence keeps its width. On a phone they all
    do, across the whole panel.
- A running turn shows its tool calls on the status line: one line naming the
  current step under the counts of the finished ones, in the same glyphs and
  shimmer. Settings can switch it to a row per call
  (`other_preference.tool_call_layout: 'rows'`). A turn shows one line, on its
  newest activity. Between steps the line holds the step that last finished,
  settled, until the next one takes its place, and it stays while the reply
  types under it; it goes when the turn ends and folds its work away. The step
  a turn opens on, a thought or a call, runs where the counts will be, at their
  height, so nothing is held empty above the line: a reply finds it where it
  ran, and the next step turns it into the count in place, with the line coming
  in under it. The line's steps are drawn at that height too.
- Status/icon mappings live in one table per vocabulary
  (`web/src/pages/ChatAgent/components/taskStatusUi.tsx`); surfaces declare
  overrides there instead of restating ladders.

## Data cards

A tool call that returns data (a quote, a chart, a filing, an order) lands in
the transcript as a card and opens a detail panel in the same language
(`web/src/pages/ChatAgent/components/charts/TermCard.tsx`, `TermPanel.tsx`).
The reader picks one of three styles in Settings, saved to the account with
the theme, a copy in the browser painting the first frame
(`web/src/lib/cardStyle.ts`, stamped on `<html>` as `data-card-style`); the
dashboard's widgets and windows, and the rest of the app, follow it too:

- **Soft**: Terminal's frame, its title set into the top edge,
  with words in the text face, figures in mono and tags as pills. Data reads as
  data beside the filled cards a reply opens (files, dashboards).
- **Balanced**, the default: the same type and marks in the platform's own card,
  filled, its title inside, on the platform's grays, so cards change the app least.
- **Terminal**: the unfilled frame with mono throughout, bracket tags, dashed
  rules and dotted leaders, on a cool palette (the `--color-term-*` tokens) so
  a figure reads as data against the gray page.

Terminal is the cards' own stylesheets. Soft and Balanced live in
`charts/termCardStyles.css` and only take marks away, so all three share one
layout and one set of components. A new card takes its words from the kit's
classes (`term-label`, `term-caps`, `term-fill`; `term-code` for an identifier
that stays mono), never from an inline `text-transform`, or the two styles that drop the
brackets cannot reach it.

## Guide with the interface, not with text

A sentence is the last tool, not the first. Before writing one, take the
highest rung that does the job:

1. **Prevent it.** Pick the default, disable what cannot work, ask less.
2. **Show it on the thing itself**: an icon, a dot, a count, a bar. Status may
   be an icon alone if its shape carries the meaning and not only its color,
   with a label for a screen reader and a tooltip.
3. **Offer the action**: a button that names the way out (Reconnect, Choose from
   Drive). Actions are always visible and always labelled.
4. **Put the explanation one step away**: a tooltip, `InfoHint`, or a menu.
5. **A visible sentence**, only when the reader is blocked or could lose work or
   money. One, beside what it is about.

Say a thing once. A heading, a tag and a description that name the same thing
are two too many, and so is a breadcrumb that repeats the title under it.

## Layout

- **What was pressed stays put.** Opening, picking or saving never changes the
  height, padding or wrapping of the control that did it, nor of the row or
  heading it is in. The change happens below it or over the page.
- **A state replaces the one before it in place.** Loading, done, failed and
  offline are drawn in one box of one height; none adds a line.
- **Never hold blank space for something that might appear.** A held gap reads
  as a mistake on every day the thing does not appear. Swap the text already
  there, put the news beside the buttons, or float it over the page.
- **Load in the final shape.** A skeleton has the rows and heights of what
  replaces it, and a pane that will scroll has its lane from the start
  (`scrollbar-gutter: stable`, § Scrollbars).
- **Expand in place only what is short and already loaded.** A long or fetched
  detail opens in a side panel, so the list under the pointer does not move.
- **Design for the worst case first**: the longest name, Chinese, a big number,
  forty items, the error, a 1280 by 720 laptop. Truncate a name, never a number
  or an action.
- **A list has one left edge and one right edge.** Heading, icons, labels, lines
  and trailing marks keep to them. Only a hover background reaches past, by its
  own padding. A rounded row takes no underline.
- **Actions a row shows on hover take no room until then**, so nothing at rest
  explains an empty right end. They come in over the end of the row's text and
  never push it.
- **What arrives late goes last, or has its rows waiting.** A list from a second
  request that lands above other rows pushes them away from the pointer. Put it
  under everything else (an organization's pages in the Settings rail), or hold
  the few rows it is known to bring, only while they are on their way.
- **A warning waits for everything it depends on.** Drawn from the first of two
  answers, it shows, moves the page and is taken back.
- **When two columns stack, the settings come first.** The short choices of the
  side column go above the long content, or nobody on a narrow window finds them.
- **A page that can be framed or sit beside a panel measures its container**, not
  the window (`@container`): the window is wide while the page is not.
- **A bar that floats over a page has its height kept free at the page's end**,
  so it never covers the last row.
- **Pages of one kind share one frame**: the same width, title line, tabs and
  place for the main button (Drive and a knowledge base).
- **One spacing scale**: 2, 4, 6, 8, 10, 12, 16, 20, 24, 32, 40, 48. The gap
  inside a group is smaller than the gap between groups; when both look the same
  the grouping is gone.

Two browser checks hold what can be measured. `web/e2e/layout-stability.spec.js`
has the screens: nothing outside its box, nothing that moves as it is pressed.
`web/e2e/dialog-gallery.spec.js` has every dialog. Both use `expectFits` and
`expectStill` (`web/e2e/helpers/layout.js`); a new screen or state adds a case.

## Dialogs

- **The title and the buttons are always on screen.** Only the middle can scroll,
  and in a form or a confirmation it does not need to: at 1280 by 720, in either
  language, in its tallest state, a centred one fits whole.
- **Nothing scrolls inside it either.** A choice among things is one field that
  opens a menu (`ComputerSelect`), and a list shows a few rows with the rest a
  press away (`ShortList`). Only two things scroll in place: a folder being
  browsed, and a box to type or paste into.
- **It keeps its size from step to step.** The steps of one flow share one body
  height (a `min-h` on the smallest) and one dimming (`covered` and `stacked`),
  so asking, working and done do not jump or flash between them.
- **Dialog or drawer: does the reader still need the page behind it?** If they
  answer and carry on, it is a centred dialog: a confirmation, a short form,
  anything risky, since a panel at the side is easy to overlook. If they work
  beside the page, it is a side drawer: the details of one item in a list, read
  one after another (an order). The one exception is a form with no limit to its
  length, as a connector's headers and variables have none, which is a drawer
  because a centred one would grow with every row and then scroll. A choice
  about one control is a popover; a long task that needs nothing from the page
  is a page of its own.
- **Too tall is no reason for a drawer.** Cut it: put two short choices side by
  side, put a long list behind a press, say a thing once. A drawer that
  stands half empty, its buttons far from what they act on, was a dialog.
- **A drawer** is `ModalShell anchor="side"` or `DialogContent
  variant="drawer"`. Its middle scrolls under a fixed title and over fixed
  buttons.
- **The top edge does not move.** A dialog opens a little above the middle, on a
  tall window too, and then grows and shrinks from its bottom edge only, its
  buttons riding on that edge.
- **A refusal goes beside the buttons**, through the `message` of `ModalShell` or
  `DialogFooter`, where the reader is already looking. In the body it pushes the
  form and can land out of sight.
  A control at the footer's other end (Back, a test) goes in `footerStart`
  (`start`), so the refusal lands between the two and moves neither.
- **A dialog keeps the layout it opened in**, a phone's sheet or a centred panel,
  until it closes: swapped while it is open, a half-typed form was lost.
- Use one of those two shells, never a hand-built overlay, and `Button` in the
  footer. Each dialog is in the gallery in its tallest state,
  `web/src/components/ui/__preview__/dialogCases.tsx`: add yours, and the check
  above measures it.

## Arrows

An arrow says what a press will do, so it has three meanings and no others:

| Press | Arrow |
|---|---|
| Opens something here | `FoldArrow`: right while shut, turned down while open |
| Opens a menu | down, and it never turns |
| Goes to a page | right, at the row's end |

`FoldArrow` (`web/src/components/ui/fold-arrow.tsx`) is the one arrow that turns,
beside the `Disclosure` it opens. It stands beside the words it opens, and last in
the row only where the whole row opens and has no actions of its own. Turning a
chevron by hand fails lint.

## Buttons

Controls beside each other share one height, one shape and one text size, and an
icon lines up with the words of its row. The height is a `size` of `Button`,
never a class, which fails lint: `default` 40px, `sm` 36px in a form or dialog,
`compact` 32px beside a page or section title (`HeaderButton` is this size), `xs`
28px in a row.

## Motion

Motion says something changed: it arrived, left, opened, closed or was pressed.
Nothing moves for decoration. A loop says something is live: the vocabulary
above, a loading skeleton, a live-data dot, a microphone listening.

**One vocabulary**, `web/src/lib/motion.ts`, mirrored for CSS in `tokens.css`:

| Token | Value | For |
|---|---|---|
| `DURATION.press` · `--motion-press` | 100ms | the press scale |
| `DURATION.quick` · `--motion-quick` | 160ms | color and hover, a menu, tooltip or chip appearing |
| `DURATION.fold` · `--motion-fold` | 240ms | a section folding, a panel growing to fit |
| `DURATION.enter` · `--motion-enter` | 280ms | a dialog, sheet or card entering |
| `DURATION.exit` · `--motion-exit` | 140ms | anything leaving |
| `DURATION.reveal` · `--motion-reveal` | 360ms | streamed text fading in as it is typed |
| `STAGGER` · `--motion-stagger` | 40ms | between the items of a batch |

Curves: `EASE_OUT` (`--ease-out`), fast out with a long settle, for nearly
everything; `EASE_REVEAL` (`--ease-reveal`) for a fade that must not pop, such
as streamed text, which `EASE_OUT` has at half opacity a tenth of the way in;
`EASE_COLLAPSE` (`--ease-collapse`) for a tall box closing, so the content
under it does not leap. Springs: `SPRING_FOLD` (disclosures),
`SPRING_SNAPPY` (live rows), `SPRING_INDICATOR` (knobs, sliding markers) and
`SPRING_DRAG` (whatever a finger lets go of), each damped to at least 0.85 of
critical, so nothing overshoots. Tailwind's bare `transition` and
`transition-colors` already run `quick` on `EASE_OUT`, and `duration-*` and
`ease-*` take the token names.

- **Enter and settle; leave faster.** A small surface pops in at its anchor
  (`.pop-in`: menus, popovers, hover cards, tooltips), a dialog uses
  `.pop-in-center` and a sheet `.sheet-in`. One state replacing another in
  place crossfades rather than cutting, through `SwapCell`
  (`web/src/components/ui/crossfade.tsx`), which keeps the leaving state from
  screen readers and clicks.
- **Folds are measured.** A box changes height by tweening measured px, through
  the one fold, `Disclosure` (`web/src/components/ui/Disclosure.tsx`). Inside
  the chat scroller nothing hands framer `auto` or a `layout` prop: resolving
  one forces a layout that clamps the scroll offset.
- **Opacity and transform run on the browser's engine.** Give them to framer
  (a `motion` element, or `animate(el, …)`) or to `el.animate`, never paint them
  from an `onUpdate`: the page is often busy while a reply streams, and what a
  script paints freezes with it. A height the scroll follows is the exception.
- **Live rows open, then rise in.** A row of a running turn opens its space
  first, and its content rises a few px into it as it fades in once the space
  is open; leaving, the content fades and lifts first and the space
  closes after (`LiveRow`). A step that replaces another on the status line
  rises in as the old one lifts out (`SwapCell`'s `riseKey`). A box opening
  over content already showing drew every glyph top first, cut off at the
  bottom. The space opens over `fold` and is done before the content comes in,
  so what sits below never moves under text already on screen.
  When finished rows fold into their count, the count comes in over them as
  they fade and the two trade height on one clock: what sits below glides up
  once, never down and back.
- **A count the reader opens is one fold.** The rows a toggle of the count
  brings or sends away move together as one panel, the way `Disclosure` does:
  open on `SPRING_FOLD` with the content standing where it will rest and the
  edge passing down over it, shut on `EASE_COLLAPSE` with the content dimming
  as it goes (`countToggle.ts`). The step on the status line is on screen
  open or shut, so it changes rows with no fade and rides the panel's edge.
  Rows each opening on their own left a hole as tall as the list, filled a
  beat later.
- **Press, not hover.** A committing button scales to 0.97 (`PRESS_SCALE`,
  `--press-scale`) over `press`, through the shared `Button` or the `press`
  class, which carries its own transition list and so never sits beside a
  `transition-*` class. Hover changes color, background or border and never
  size. What moves on hover moves 2px at most: an arrow nudging toward where it
  leads, a chip or the sign-in buttons lifting 1px.
- **Stagger only a batch the reader asked for**, and only its first few items.
- **Reduced motion** is one block in `styles/animations.css` for every CSS
  transition and keyframe, plus framer's `MotionConfig` for transforms. What
  neither reaches (a framer opacity loop, an imperative `animate()`, a smooth
  scroll) asks `useMotionSafe()` or `scrollMotion()` in
  `web/src/lib/reducedMotion.ts`.
- **No literals.** A duration, curve or spring written outside `motion.ts`,
  `tokens.css` and `animations.css` fails lint for scripts and
  `styles/__tests__/motionTokens.test.ts` for CSS. A value no token names on
  purpose, such as a loop's period, takes an exemption with its reason.

**Pin your message, then stay put.** On send the reader's message holds near
the top of the transcript and the reply fills the room under it. Once the
reply outgrows that room the view stays where it is, since a reply arrives
faster than anyone reads it and following would move the line being read, and
the jump-to-latest arrow is offered instead. A reader who takes the jump, or
who chose to follow the reply in Settings, is carried from there: the view
glides after the reply's tail. One setting holds the three ways a view can
go, staying put, following, and following then returning to the start of the
finished reply
(`web/src/pages/ChatAgent/components/chatView/useChatScroll.ts`).

## Scrollbars

Use `overflow: auto` on the pane that scrolls. The app shows its thumb while
the pointer is over the pane, the pane has visible keyboard focus, or the
pane is moving, and for 900ms after its last scroll. With increased contrast
the thumb stays visible. In Chromium and WebKit, hovering or dragging the
thumb increases its contrast. Only its color changes. The 4px thumb keeps its
10px lane, with the browser choosing the geometry in Firefox and taking over
in forced colors.

`styles/tokens.css` owns the paint and `lib/trackScrollbars.ts` marks movement.
Use `scrollbar-gutter: stable` where alignment depends on the lane. Reserve
`scrollbar-none` for surfaces with another cue, such as a strip of tabs or
the transcript with its minimap. The editor draws its own slider. Widgets,
served HTML and filings have separate documents, so their default styles
mirror the inset and keep the thumb visible without the app's listener.

## Illustrations

The Computers dialog draws each machine a computer runs on
(`web/src/pages/ChatAgent/components/machineArt/`), and the New computer form
draws the one it will add, all of them front on. A Mac is drawn from Apple's
own shots, so a MacBook Pro, an iMac or a Mac Studio is recognisably that
machine; a laptop is drawn the way Apple draws its own (the `macbook` SF
Symbol), its base wider than the lid, since the true elevation, where the two
are one width, reads as a box on a box. A PC is no maker's product, because
nothing says which one it is: Windows is a squarer laptop with its camera in a
lip above the lid, Linux a monitor beside a tower with a slatted front. A
machine the user brings is kept smaller than a hosted box's stage, so the two
read at one scale. Until it has been reached and its model read, it is the two
it could be, a laptop and a Linux desk, in dashed outline with no fill or
shading, and the corner says it is drawn once reached.

A hosted computer is a plain box of our own with a mesh front, never a maker's
product, and its spec is its proportions rather than parts to count: the upper
mesh grows with the processors, the lower one with the memory, and the box
grows wider with the disk. So any mix is a believable machine, a large one is
as quiet as a small one, and changing the size is the same box growing. Every
size up to 16 vCPU, 32 GB and 200 GB stands on one shared scale, and a larger
one is drawn as that.

A drawing carries its own shading, from
the `--color-art-*` tokens: lit from the upper left, a top and four side
shades, hairlines in two weights that stay 0.6px at any scale, and a soft
contact shadow. No gradients and no glow. The one colour in a drawing is the
machine's light, which says what its status line says (success while it runs,
the accent while it gets ready or goes down), and its screen shows the app in
the reader's theme while it runs, under its own system's chrome: a Mac's menu
bar, Windows' taskbar. A Linux desk shows tiled terminal panes instead, dark in
either theme. While it gets ready (made, set up or
starting) its light flickers like a disk at work and its screen types a few
lines of setup at one corner, a line a beat, then waits on a cursor: small and
faint, to be glanced at rather than read. Both stop as it comes up, the app
fading in over the log; going down, the light holds still and the screen goes
dark. Reduced motion shows the log whole and the light steady. A laptop is
always drawn open: front on, a shut one is a slab the width of its base,
which the narrower lid of this drawing cannot become, so a new one boots on
its screen rather than opening.

## Alignment

- **A menu's rows share one leading column.** Every row starts with a glyph of
  one width, an item's icon or a computer's status dot centred in that width,
  so every label starts at one x. A row with nothing to show there gets an
  icon (All computers takes the server glyph), never an empty indent.
- **What trails a row sits flush with its right edge**: a badge, a count, a
  shortcut. Nothing holds an empty column for a mark only one row shows: the
  chosen row's check takes its room at its end, and only there, so the other
  rows' badges reach the edge (the computer filter). A menu of choices alone,
  where the labels must not move as the choice does (the sort menu), keeps
  its check column.
- **A page of only a few buttons is a menu.** An item that has to wait stays in
  it, dimmed, with why in a line under it (`ComputerMenu`).
- **Cards side by side say the same kind of thing** on the same line: all give
  the kind of machine, or none does. A tag never takes that line's place.
- **Drawings side by side share one floor**: each stands on the bottom of its
  frame (§ Illustrations), so a laptop and a box beside it line up.

## Empty states

An empty page starts the job itself: what will be here in a few words, and the
button that makes the first one. Never instructions for doing it somewhere else.

Dot-grid texture is reserved for empty states only, never behind content.

## Working rules

1. New colors enter through `tokens.css` (both themes, plus the role comment)
   — never a hex literal in a component. Canvas painters that can't read CSS
   variables go through `web/src/lib/themeTokens.ts`.
2. Style both themes in the same change; the light theme is a first-class
   surface, not an inversion.
3. Buttons are quiet: `--color-btn-primary-*` for primary, neutral borders for
   secondary. `--color-text-on-accent` exists solely for text sitting on an
   amber accent fill (rare, annotation-scale).
4. Liveness = glyph + text, per the vocabulary above; motion = the tokens in
   § Motion.
5. When in doubt, remove decoration rather than add it.
6. Check alignment by looking at it: a screenshot of the real surface, in both
   themes, at the widths it ships at. A reserved column or an edge a few px
   off reads fine in the markup and wrong on screen. Look at every state, not
   the one that loads first: empty, loading, long, failed, offline, in Chinese.
