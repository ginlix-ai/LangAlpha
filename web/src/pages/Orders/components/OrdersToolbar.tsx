import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Eye, EyeOff } from 'lucide-react';
import { ORDER_ASSET_CLASS_KEY } from '@/components/orders/labels';
import { ORDER_MODE_KEY } from '@/components/orders/mode';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { Select } from '@/components/ui/select';
import { useBrokerages } from '@/hooks/useMcpServers';
import {
  ORDER_STATES,
  type OrderFacets,
  type OrderFilters,
  type OrderState,
} from '@/pages/ChatAgent/utils/api';
import { ORDER_STATE_KEY } from '../utils/labels';

/** One facet, offered only where it would tell orders apart, or where it is already chosen. */
function Facet<T extends string>({
  label,
  all,
  values: known = [],
  chosen,
  name,
  onChange,
}: {
  label: string;
  all: string;
  values: readonly T[] | undefined;
  chosen: T | null | undefined;
  name: (value: T) => string;
  onChange: (value: T | null) => void;
}) {
  const values = chosen && !known.includes(chosen) ? [...known, chosen] : known;
  if (values.length < 2 && !chosen) return null;
  return (
    <Select
      aria-label={label}
      className="orders-facet"
      value={chosen ?? ''}
      onChange={(e) => onChange((values.find((value) => value === e.target.value) ?? null))}
    >
      <option value="">{all}</option>
      {values.map((value) => (
        <option key={value} value={value}>
          {name(value)}
        </option>
      ))}
    </Select>
  );
}

/**
 * What to show of the orders. Every choice is a server filter, not a view over
 * the loaded rows, so an empty result means there are none rather than that
 * this page has none.
 */
export function OrdersToolbar({
  filters,
  facets,
  valuesHidden,
  onChange,
  onToggleValues,
}: {
  filters: OrderFilters;
  facets: OrderFacets | undefined;
  valuesHidden: boolean;
  onChange: (next: OrderFilters) => void;
  onToggleValues: () => void;
}) {
  const { t } = useTranslation();
  const { data: brokerages } = useBrokerages();
  const handedOff = filters.state === 'handed_off' || facets?.handed_off;
  const states: { value: OrderState | 'all'; label: ReactNode }[] = [
    { value: 'all', label: t('orders:state.all') },
    // Only a broker that finishes orders in its own app ever hands one off.
    ...ORDER_STATES.filter((state) => state !== 'handed_off' || handedOff).map((state) => ({
      value: state,
      label: t(ORDER_STATE_KEY[state]),
    })),
  ];
  const Icon = valuesHidden ? EyeOff : Eye;

  return (
    <div className="orders-toolbar">
      <SegmentedControl
        label={t('orders:state.label')}
        value={filters.state ?? 'all'}
        options={states}
        onChange={(state) => onChange({ ...filters, state: state === 'all' ? null : state })}
      />
      <Facet
        label={t('orders:filter.vendor')}
        all={t('orders:filter.allVendors')}
        values={facets?.vendors}
        chosen={filters.vendor}
        name={(vendor) => brokerages?.find((b) => b.name === vendor)?.label ?? vendor}
        onChange={(vendor) => onChange({ ...filters, vendor })}
      />
      <Facet
        label={t('orders:filter.mode')}
        all={t('orders:filter.allModes')}
        values={facets?.modes}
        chosen={filters.mode}
        name={(mode) => t(ORDER_MODE_KEY[mode] ?? mode)}
        onChange={(mode) => onChange({ ...filters, mode })}
      />
      <Facet
        label={t('orders:filter.assetClass')}
        all={t('orders:filter.allAssetClasses')}
        values={facets?.asset_classes}
        chosen={filters.asset_class}
        name={(assetClass) => t(ORDER_ASSET_CLASS_KEY[assetClass] ?? assetClass)}
        onChange={(asset_class) => onChange({ ...filters, asset_class })}
      />
      <button
        type="button"
        className="orders-eye tap-target"
        aria-pressed={valuesHidden}
        aria-label={t(valuesHidden ? 'orders:showValues' : 'orders:hideValues')}
        title={t(valuesHidden ? 'orders:showValues' : 'orders:hideValues')}
        onClick={onToggleValues}
      >
        <Icon className="h-4 w-4" aria-hidden="true" />
      </button>
    </div>
  );
}
