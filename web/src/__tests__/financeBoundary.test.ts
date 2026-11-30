// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import path from 'node:path';

const SRC = path.resolve(__dirname, '..');

/**
 * Finance is one product area among several the same app can carry, so the
 * app shell and the chat should not import it: a build without finance must
 * not need to cut it out of shared files.
 *
 * That does not hold yet. CROSSINGS is today's imports of finance from
 * everything else, by file with exact counts, compared in both directions: a
 * new one fails until it is listed, and a repaired one fails until its row is
 * lowered or deleted, so the table only shrinks. Before adding a row, look for
 * the list or table the finance code could add itself to instead (the nav
 * items, the artifact card map, the settings sections).
 *
 * A finance file found later is claimed by adding it to the two lists below,
 * which turns the shared files importing it into crossings to list.
 */
const FINANCE_DIRS = [
  'components/chart',
  'components/orders',
  'components/trading',
  'lib/bars',
  'lib/dashboards',
  'lib/quotes',
  'pages/Dashboard',
  'pages/Detail',
  'pages/MarketView',
  'pages/Orders',
];

/** Single files, without their extension. */
const FINANCE_FILES = [
  'api/tradingPermission',
  'components/SymbolSearch',
  'components/TickerLogo',
  'components/charts/Sparkline',
  'hooks/useConnectedBrokerage',
  'hooks/useOrders',
  'hooks/useOrdersVisible',
  'hooks/useSymbolSearch',
  'hooks/useTradingPermission',
  'hooks/useTradingPermissionChoice',
  'lib/holdingCurrency',
  'lib/indices',
  'lib/marketUtils',
  'lib/priceMove',
  'lib/recentTickers',
  'lib/sparkline',
  'lib/tickerLogo',
  'lib/tradingPermission',
  'pages/ChatAgent/components/mcp/OrderReceiptCard',
  'pages/ChatAgent/components/mcp/useOrderReceipt',
  'pages/Settings/panels/InvestingProfilePanel',
  'pages/Settings/panels/TradingPermissionSection',
];

/** Shared file, relative to `src` -> imports of finance modules. */
const CROSSINGS: Record<string, number> = {
  'chartRender/ChartRenderApp.tsx': 3,
  'components/CommandPalette/PaletteRow.tsx': 2,
  'components/CommandPalette/PreviewPane.tsx': 5,
  'components/CommandPalette/ResultGroups.tsx': 1,
  'components/CommandPalette/ownTickers.ts': 2,
  'components/CommandPalette/rows.ts': 1,
  'components/CommandPalette/useLocalSources.ts': 1,
  'components/CommandPalette/useOwnTickers.ts': 2,
  'components/CommandPalette/useVerbs.ts': 1,
  'components/CommandPalette/useViewResult.ts': 3,
  'components/Main/Main.tsx': 4,
  'components/Sidebar/AccountMenu.tsx': 1,
  'components/nav/useNavItems.ts': 1,
  'components/ui/ContextOverflowPill.tsx': 1,
  'components/ui/chat-input.parts.tsx': 2,
  'components/ui/chat-input.tsx': 1,
  'components/ui/chat-input.types.ts': 1,
  'components/ui/move-mark.tsx': 1,
  'hooks/membershipQueries.ts': 1,
  'hooks/useLocaleChoice.ts': 1,
  'hooks/useModelName.ts': 1,
  'hooks/usePreferenceKey.ts': 1,
  'hooks/usePreferences.ts': 1,
  'hooks/useStoredPreferences.ts': 1,
  'hooks/useUpdatePreferences.ts': 2,
  'hooks/useUser.ts': 1,
  'lib/appBridge/AppBridge.tsx': 1,
  'lib/appBridge/StreamPump.tsx': 2,
  'lib/appBridge/methods.ts': 3,
  'lib/artifactTarget.ts': 2,
  'lib/contextBus.ts': 1,
  'lib/desktopMenuCommands/MenuCommandHandler.tsx': 1,
  'lib/desktopSettings.ts': 3,
  'lib/displayName.ts': 1,
  'lib/freshness.ts': 1,
  'pages/Automations/Automations.tsx': 1,
  'pages/Automations/components/PriceMeter.tsx': 1,
  'pages/Automations/components/TickerAutocomplete.tsx': 3,
  'pages/Automations/hooks/usePriceWatch.ts': 1,
  'pages/Automations/hooks/useWatchedReadings.ts': 1,
  'pages/Automations/utils/moments.ts': 1,
  'pages/Automations/utils/templates.ts': 1,
  'pages/ChatAgent/components/ChatView.tsx': 1,
  'pages/ChatAgent/components/RestoreOffer.tsx': 1,
  'pages/ChatAgent/components/StatusPanel.tsx': 3,
  'pages/ChatAgent/components/artifactComments/useOtherTimeframes.ts': 2,
  'pages/ChatAgent/components/chartLayerGrouping.ts': 3,
  'pages/ChatAgent/components/charts/CompanyCharts.tsx': 1,
  'pages/ChatAgent/components/charts/CompanyOverviewDetail.tsx': 1,
  'pages/ChatAgent/components/charts/InlineArtifactCards.tsx': 2,
  'pages/ChatAgent/components/charts/InlineChartLayerCard.tsx': 5,
  'pages/ChatAgent/components/charts/InlineCompanyOverviewCard.tsx': 2,
  'pages/ChatAgent/components/charts/InlineMarketMoversCard.tsx': 2,
  'pages/ChatAgent/components/charts/InlineOptionsChainCard.tsx': 1,
  'pages/ChatAgent/components/charts/InlinePreviewCard.tsx': 1,
  'pages/ChatAgent/components/charts/InlineQuoteCard.tsx': 3,
  'pages/ChatAgent/components/charts/InlineScreenerCard.tsx': 2,
  'pages/ChatAgent/components/charts/InlineStockPriceCard.tsx': 2,
  'pages/ChatAgent/components/charts/MarketOverviewParts.tsx': 1,
  'pages/ChatAgent/components/charts/OptionsMoversPanels.tsx': 1,
  'pages/ChatAgent/components/charts/PriceHero.tsx': 1,
  'pages/ChatAgent/components/charts/ScreenerPanel.tsx': 1,
  'pages/ChatAgent/components/charts/StockPricePanel.tsx': 2,
  'pages/ChatAgent/components/charts/TermCard.tsx': 3,
  'pages/ChatAgent/components/charts/canvasChart.ts': 1,
  'pages/ChatAgent/components/charts/cardReaders.ts': 2,
  'pages/ChatAgent/components/charts/cardWords.ts': 1,
  'pages/ChatAgent/components/charts/marketLinks.tsx': 4,
  'pages/ChatAgent/components/chatView/hostSendParts.ts': 1,
  'pages/ChatAgent/components/chatView/threadQuotes.tsx': 5,
  'pages/ChatAgent/components/chatView/threadQuotesContext.ts': 3,
  'pages/ChatAgent/components/chatView/trayFaces.tsx': 1,
  'pages/ChatAgent/components/chatView/trayGlyphs.tsx': 1,
  'pages/ChatAgent/components/chatView/types.ts': 2,
  'pages/ChatAgent/components/chatView/usePanelChart.ts': 3,
  'pages/ChatAgent/components/chatView/useRightPanel.ts': 2,
  'pages/ChatAgent/components/filePanel/ChartTab.tsx': 4,
  'pages/ChatAgent/components/filePanel/PinPageButton.tsx': 1,
  'pages/ChatAgent/components/filePanel/PreviewCrumbs.tsx': 1,
  'pages/ChatAgent/components/filePanel/panelWidths.ts': 1,
  'pages/ChatAgent/components/filePanel/useFileTabs.ts': 2,
  'pages/ChatAgent/components/filePanel/usePanelConfirm.tsx': 1,
  'pages/ChatAgent/components/filePanel/usePanelTarget.ts': 1,
  'pages/ChatAgent/components/mcp/OrderApprovalCard.tsx': 5,
  'pages/ChatAgent/components/mcp/OrderCard.tsx': 1,
  'pages/ChatAgent/components/mcp/OrderTicket.tsx': 3,
  'pages/ChatAgent/components/mcp/orderSummary.ts': 4,
  'pages/ChatAgent/components/messageList/WakeupRow.tsx': 1,
  'pages/ChatAgent/components/messageList/attachments.tsx': 2,
  'pages/ChatAgent/components/messageList/buildRenderBlocks.ts': 1,
  'pages/ChatAgent/components/messageList/contentProjection.ts': 1,
  'pages/ChatAgent/components/messageList/wakeupRowLabels.ts': 1,
  'pages/ChatAgent/components/toolDisplayConfig.ts': 1,
  'pages/ChatAgent/components/viewers/comments/chart/ChartComments.tsx': 1,
  'pages/ChatAgent/components/viewers/comments/chart/chartElements.ts': 1,
  'pages/ChatAgent/components/viewers/comments/chart/chartPictures.ts': 1,
  'pages/ChatAgent/components/viewers/comments/chart/chartPlane.ts': 7,
  'pages/ChatAgent/components/viewers/comments/chart/chartSpots.ts': 1,
  'pages/ChatAgent/hooks/utils/messageHelpers.ts': 1,
  'pages/ChatAgent/hooks/workspaceRowActions.ts': 1,
  'pages/ChatAgent/session/stream/autoRetry.ts': 1,
  'pages/ChatAgent/session/stream/processStreamEvent.ts': 1,
  'pages/ChatAgent/session/stream/sideChannelArtifact.ts': 2,
  'pages/ChatAgent/session/types.ts': 2,
  'pages/ChatAgent/utils/api/messages.ts': 1,
  'pages/ChatAgent/utils/fileUpload.ts': 1,
  'pages/ChatAgent/utils/selectionBounds.ts': 2,
  'pages/ChatAgent/utils/widgetPrompt.ts': 2,
  'pages/DesktopMenubar/LivenessBadge.tsx': 3,
  'pages/DesktopMenubar/MarketSection.tsx': 6,
  'pages/DesktopMenubar/MenubarPanel.tsx': 2,
  'pages/DesktopMenubar/PortfolioSection.tsx': 4,
  'pages/DesktopMenubar/WatchlistSection.tsx': 1,
  'pages/DesktopMenubar/glanceSummary.ts': 3,
  'pages/DesktopMenubar/panelContext.ts': 1,
  'pages/DesktopMenubar/primitives.tsx': 3,
  'pages/DesktopMenubar/trayText.ts': 1,
  'pages/DesktopMenubar/useGlanceData.ts': 4,
  'pages/DesktopMenubar/useTrayItems.ts': 4,
  'pages/Drive/DriveView.tsx': 1,
  'pages/Drive/components/DriveDialogs.tsx': 1,
  'pages/Drive/components/MemoMarkDialog.tsx': 1,
  'pages/Drive/components/MemoRecord.tsx': 1,
  'pages/Onboarding/OnboardingProvider.tsx': 1,
  'pages/Onboarding/engine/introScenes/charts.tsx': 1,
  'pages/Onboarding/engine/introScenes/dashboard.tsx': 2,
  'pages/Onboarding/engine/introScenes/dashboardPage.tsx': 2,
  'pages/Onboarding/engine/introScenes/dashboardParts.tsx': 2,
  'pages/Onboarding/engine/introScenes/marketParts.tsx': 1,
  'pages/Onboarding/engine/introScenes/threadChart.tsx': 2,
  'pages/Onboarding/welcome/Welcome.tsx': 1,
  'pages/Onboarding/welcome/marketBrief.ts': 3,
  'pages/Onboarding/welcome/steps/BrokerageStep.tsx': 3,
  'pages/Onboarding/welcome/steps/HoldingsEntry.tsx': 6,
  'pages/Plugins/components/ToolAccess.tsx': 2,
  'pages/Plugins/components/TradingPermissionBlock.tsx': 2,
  'pages/Settings/Settings.tsx': 2,
  'pages/Settings/panels/AccountPanel.tsx': 2,
  'pages/Settings/panels/DesktopLists.tsx': 1,
  'pages/Settings/panels/GeneralPanel.tsx': 1,
  'pages/Settings/sections.ts': 1,
  'pages/Setup/answers/addOwnComputer.ts': 1,
  'pages/Setup/steps/MethodStep.tsx': 1,
  'pages/SharedChat/SharedChatView.tsx': 1,
  'pages/ThisMac/ThisMacFirstRun.tsx': 1,
  'types/api.ts': 2,
  'types/chat.ts': 2,
};

const SOURCE = /\.(ts|tsx)$/;
const TEST_CODE = /(^|\/)(__tests__|__preview__|test)\/|\.test\.(ts|tsx)$|\.d\.ts$/;

function isFinance(modulePath: string): boolean {
  return (
    FINANCE_DIRS.some((dir) => modulePath === dir || modulePath.startsWith(`${dir}/`)) ||
    FINANCE_FILES.includes(modulePath)
  );
}

function sourceFiles(dir: string, out: string[] = []): string[] {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) sourceFiles(full, out);
    else if (SOURCE.test(entry.name)) out.push(path.relative(SRC, full).split(path.sep).join('/'));
  }
  return out;
}

// Static imports and re-exports, side-effect imports, and `import()`.
const SPECIFIER =
  /\bfrom\s*['"]([^'"]+)['"]|\bimport\s*\(\s*['"]([^'"]+)['"]|^\s*import\s*['"]([^'"]+)['"]/gm;

/** The module a specifier names, relative to `src` and without extension. */
function moduleOf(spec: string, fromFile: string): string | null {
  let target: string;
  if (spec.startsWith('@/')) target = spec.slice(2);
  else if (spec.startsWith('.')) target = path.posix.join(path.posix.dirname(fromFile), spec);
  else return null;
  return target.replace(/\.(ts|tsx|js|jsx)$/, '').replace(/\/index$/, '');
}

function financeImports(file: string): number {
  const text = readFileSync(path.join(SRC, file), 'utf8');
  let count = 0;
  for (const match of text.matchAll(SPECIFIER)) {
    const target = moduleOf(match[1] ?? match[2] ?? match[3], file);
    if (target && isFinance(target)) count += 1;
  }
  return count;
}

describe('what imports finance', () => {
  it('names finance paths that exist', () => {
    const missingDirs = FINANCE_DIRS.filter((dir) => {
      const full = path.join(SRC, dir);
      return !existsSync(full) || !statSync(full).isDirectory();
    });
    const missingFiles = FINANCE_FILES.filter(
      (file) => !['.ts', '.tsx'].some((ext) => existsSync(path.join(SRC, file + ext))),
    );
    expect([...missingDirs, ...missingFiles]).toEqual([]);
  });

  it('is only the files already listed, at the counts listed', () => {
    const found: Record<string, number> = {};
    for (const file of sourceFiles(SRC)) {
      if (TEST_CODE.test(file) || isFinance(file.replace(SOURCE, ''))) continue;
      const count = financeImports(file);
      if (count) found[file] = count;
    }

    const added = Object.entries(found)
      .filter(([file, count]) => count > (CROSSINGS[file] ?? 0))
      .map(([file, count]) => `${file}: ${count} (listed ${CROSSINGS[file] ?? 0})`);
    const repaired = Object.entries(CROSSINGS)
      .filter(([file, count]) => (found[file] ?? 0) < count)
      .map(([file, count]) => `${file}: ${found[file] ?? 0} (listed ${count})`);

    expect(added, 'new imports of finance from shared code').toEqual([]);
    expect(repaired, 'rows to lower or delete in CROSSINGS').toEqual([]);
  });
});
