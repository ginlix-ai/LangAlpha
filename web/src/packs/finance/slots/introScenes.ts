import { withCopy } from '@/i18n';
import type { IntroScenesPart, SceneMap } from '@/packs/slots/introScenes';
import type { FinanceIntroVisualId } from '../introScenes/visuals';

const threadChart = withCopy(() => import('../introScenes/threadChart').then((m): SceneMap => m.threadChartScenes), [
  'chatView', 'marketView', 'pageViewer', 'toolArtifact',
]);
const dashboard = withCopy(() => import('../introScenes/dashboard').then((m): SceneMap => m.dashboardScenes), ['chatView', 'dashboard']);
const market = withCopy(() => import('../introScenes/market').then((m): SceneMap => m.marketScenes), [
  'chatView', 'marketView', 'pageViewer', 'toolArtifact',
]);

const introScenes: IntroScenesPart = {
  scenes: {
    chartPanel: threadChart,
    dashboardGrid: dashboard,
    dashboardCustomize: dashboard,
    dashboardAttach: dashboard,
    marketAsk: market,
    marketDraw: market,
  } satisfies Record<FinanceIntroVisualId, () => Promise<SceneMap>>,
};

export default introScenes;
