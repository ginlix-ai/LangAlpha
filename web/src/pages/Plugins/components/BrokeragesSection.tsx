import { Suspense, useEffect, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Navigate, useSearchParams } from 'react-router';
import { useShellGates } from '@/components/nav/useNavItems';
import { ListSkeleton } from '@/components/mcp/McpPrimitives';
import { AnimatedTabs } from '@/components/ui/animated-tabs';
import { useServerPacks } from '@/hooks/useServerPacks';
import { pluginPartsFor } from '../packParts';
import { CONNECTIONS_VIEW, parseDetail, VIEW_PARAM } from '../utils/detailParam';
import { Brokerages } from './Brokerages';

/** The longest a bare address waits for the packs before it opens on the connections. */
const LANDING_WAIT_MS = 3_000;

/**
 * The Brokerages section: the connections, and beside them the tabs packs add
 * for what those accounts did. With no tab on offer it is the connections
 * alone, with no strip above them.
 *
 * `?view=` names the tab, and one it names is shown whatever its gate says,
 * since a link to an order must open for someone who has since disconnected
 * the broker. Without one the section waits, briefly, for the packs to say where
 * it should open, and writes that to the address: what a tab adds to it is then a
 * link that opens on that tab again, and no answer moves a reader off the
 * connections once they are drawn.
 */
export function BrokeragesSection() {
  const { t } = useTranslation();
  const [params, setParams] = useSearchParams();
  const { brokerageTabs } = pluginPartsFor(useServerPacks());
  const gates = useShellGates();
  const settled = (pack: string, gate: string) => gates[pack]?.[gate] === true;

  const [waited, setWaited] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => setWaited(true), LANDING_WAIT_MS);
    return () => clearTimeout(timer);
  }, []);

  const [opened, setOpened] = useState<readonly string[]>([]);

  const asked = params.get(VIEW_PARAM);
  // A broker's own page takes the column over, and closes onto the cards.
  const brokerOpen = parseDetail(params)?.kind === 'brokerage';
  // Shown in the column's place, so the tabs kept behind it stay mounted.
  let settling: ReactNode = null;
  if (!asked && brokerageTabs.length > 0) {
    const landings = brokerOpen ? [] : brokerageTabs.flatMap(({ id, pack, landsOn }) => (landsOn ? [{ id, answer: gates[pack]?.[landsOn] }] : []));
    const landing = landings.find(({ answer }) => answer ?? !waited);
    const next = new URLSearchParams(params);
    next.set(VIEW_PARAM, landing?.id ?? CONNECTIONS_VIEW);
    settling = landing && landing.answer === undefined
      ? <ListSkeleton rows={5} />
      : <Navigate replace to={{ search: `?${next}` }} />;
  }
  const offered = brokerageTabs.filter((tab) => tab.id === asked || !tab.gate || settled(tab.pack, tab.gate));
  const current = brokerOpen ? undefined : offered.find((tab) => tab.id === asked);
  if (current?.keepMounted && !opened.includes(current.id)) setOpened([...opened, current.id]);

  return (
    <>
      {offered.length > 0 && !brokerOpen && !settling && (
        <div className="brokerages-tabs">
          <AnimatedTabs
            layoutId="brokerages-tabs"
            variant="underline"
            tabs={[
              ...offered.map((tab) => ({ id: tab.id, label: t(tab.labelKey) })),
              { id: CONNECTIONS_VIEW, label: t('plugins:brokerages.connections') },
            ]}
            value={current?.id ?? CONNECTIONS_VIEW}
            // A tab's filters and open item are its own, so none are carried over.
            onChange={(next) => setParams({ tab: 'brokerages', [VIEW_PARAM]: next }, { replace: true })}
          />
        </div>
      )}
      {brokerageTabs.map((tab) => (tab === current || (tab.keepMounted && opened.includes(tab.id))) && (
        <div key={tab.id} hidden={tab !== current}>
          <Suspense fallback={<ListSkeleton rows={5} />}>
            <tab.Body />
          </Suspense>
        </div>
      ))}
      {settling ?? (!current && <Brokerages />)}
    </>
  );
}
