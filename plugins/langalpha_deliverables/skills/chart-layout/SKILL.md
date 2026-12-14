---
name: chart-layout
description: Design, inspect or revise a reusable MarketView layout with chart panes, candle styles, volume overlays, live drawing rules and interactive panels.
---

# Personal MarketView layouts

A layout follows the user's account across workspaces and computers. A preview is private. The user chooses whether to save it or apply an update.

Layouts use daily candles. Live prices update the current candle. For intraday intervals, offer the single chart and use the chart-annotation skill for a fixed analysis on that timeframe. ChartKit layers and comments open the single chart. Put reusable rules in the layout's `draw` so they follow the ticker and new bars.

Panel clicks can select chart dates. Native candle clicks and other panels cannot drive a custom panel. Put clickable controls and their results together in one canvas panel using hit regions.

When asked what is possible, suggest two or three concrete changes tailored to the current view. Explain what a click would reveal. For a request outside the built-ins, consider a pane drawing, custom panel or selection rule before declaring it unsupported. Describe the result in the user's terms. Keep file formats and validator errors out of the reply unless asked.

When live inspection is available, run `la layouts inspect --current` and open the PNG with Read. The tab that sent the message must stay open. After a revision, compare the report's `updated_at` with the publish result. An older timestamp means the user still sees the previous version. If you can only render a draft, label it as a draft.

Only `inspect` accepts `--current`. When the visible data includes a `revision` (including 0), use its `id` with `la layouts get ID --json` for the editable layout. Without a revision, the chart is a built-in example or browser import. Use the visible settings for a new preview.

Before building or editing, read `.agents/skills/chart-layout/references/layouts.md` for the schema, drawing API, selection rules and preview commands. For a new calculation, graphic or control in a panel, also read `.agents/skills/chart-layout/references/custom-panels.md`.

Render and inspect the draft at the user's size before publishing. For an interactive panel, test a selection and inspect that image too. Keep manual zoom and requested dates when adjusting candle spacing. Return the private preview link for the user to review.
