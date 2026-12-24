import type { TFunction } from 'i18next';
import { anchorFacets } from '@/packs/slots/commentAnchors';
import type { ChartAnchor, ChartMark } from '@/types/artifacts';
import { markKey } from './chartMarks';
import { markHeading, markLabel } from './chartMarkLabels';

/** Marks on a chart: one by its heading, several by how many. */
function chartPhrase(t: TFunction, a: ChartAnchor): string {
  const [mark] = a.marks;
  return a.marks.length === 1 && mark ? markHeading(t, mark) : t('pageViewer:comments.partsTitle', { count: a.marks.length });
}

/**
 * Marks on a chart are named by where they are, which a line has room for,
 * and a shape by its layer and its own name; a region's picture shows the
 * rest.
 */
export const chartAnchorFacets = anchorFacets<ChartAnchor, ChartMark>({
  place: () => undefined,
  partEntries: (a) => a.marks,
  partKey: markKey,
  partLabels: (a, t) => a.marks.map((m) => markLabel(t, m)),
  heading: (t, a) => ({ label: chartPhrase(t, a), quote: null }),
  phrase: chartPhrase,
  outline: 'list',
});
