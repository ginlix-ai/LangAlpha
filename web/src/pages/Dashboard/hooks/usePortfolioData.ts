import { useCallback, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useToast } from '@/components/ui/use-toast';
import {
  addPortfolioHolding,
  deletePortfolioHolding,
  updatePortfolioHolding,
} from '../utils/api';
import { portfolioHoldingsQuery } from '@/packs/finance/hooks/membershipQueries';
import { useQuotes, snapshotToStockPrice, type UseQuotesOptions } from '@/lib/quotes';
import { quotePlaces } from '@/lib/bars/currencyDisplay';
import type { PortfolioHoldingPayload, PortfolioHoldingUpdatePayload } from '../utils/portfolio';
import { costBasis } from '../utils/portfolioSummary';
import type { ExtendedSessionFields, StockPrice } from '@/types/market';

export interface PortfolioRow {
  user_portfolio_id?: string | number;
  symbol: string;
  quantity?: number | null;
  average_cost?: number | null;
  /** The currency its price and value are in: the quote's, else the holding's. */
  currency: string;
  /** The currency its average cost was entered in. */
  costCurrency: string;
  notes?: string;
  price: number;
  /** The day's move against the previous close, for the session's headline. */
  change?: number;
  changePercent?: number;
  marketValue?: number | null;
  unrealizedPlPercent?: number | null;
  isPositive?: boolean;
  quoteAvailable?: boolean;
  /** Places its prices print up to (lib/bars `quotePlaces`), from the quote's own currency and asset class, not the holding's. */
  places: number;
  session?: ExtendedSessionFields;
  [key: string]: unknown;
}

interface PortfolioEditForm {
  quantity: string;
  averageCost: string;
  notes: string;
}

/** The edit form as it opens on a holding. */
const openedForm = (row: PortfolioRow): PortfolioEditForm => ({
  quantity: row.quantity != null ? String(row.quantity) : '',
  averageCost: row.average_cost != null ? String(row.average_cost) : '',
  notes: row.notes ?? '',
});

/** What is wrong with a field of the edit form, in words, set when a save is refused. */
type PortfolioEditErrors = Partial<Record<'quantity' | 'averageCost', string>>;

export interface DeleteConfirmConfig {
  open: boolean;
  title: string;
  message: string;
  onConfirm: () => Promise<void>;
}

interface ApiError {
  response?: {
    status?: number;
    data?: {
      detail?: string;
      message?: string;
      [key: string]: unknown;
    };
  };
  message?: string;
}

/**
 * Shared hook for portfolio data fetching and CRUD operations.
 * Used by both Dashboard and MarketView sidebar.
 * Refactored to use TanStack Query for optimal polling and caching.
 */
export function usePortfolioData({ followTicks }: Pick<UseQuotesOptions, 'followTicks'> = {}) {
  const { t } = useTranslation();
  const { toast } = useToast();
  const queryClient = useQueryClient();

  const [editRow, setEditRow] = useState<PortfolioRow | null>(null);
  const [editForm, setForm] = useState<PortfolioEditForm>({ quantity: '', averageCost: '', notes: '' });
  const [editErrors, setEditErrors] = useState<PortfolioEditErrors>({});
  const setEditForm = useCallback((form: PortfolioEditForm) => {
    setForm(form);
    setEditErrors({});
  }, []);

  // Holdings membership is its own query (keyed ['portfolioData'] so CRUD
  // invalidation + polling are unchanged); per-symbol quotes come from the
  // shared quote layer so a symbol held here and watched elsewhere fetch once.
  const membership = useQuery({
    ...portfolioHoldingsQuery,
    refetchInterval: 60000,
    refetchIntervalInBackground: false,
  });

  const { data: holdings = [], isLoading: holdingsLoading } = membership;
  const symbols = useMemo(
    () => holdings.map((h) => String(h.symbol || '').trim().toUpperCase()).filter(Boolean),
    [holdings]
  );

  const { quotes, isLoading: quotesLoading } = useQuotes(symbols, {
    staleTime: 1000 * 30,
    refetchInterval: 60000,
    followTicks,
  });

  const rows = useMemo<PortfolioRow[]>(() => {
    if (!holdings.length) return [];
    const bySym: Record<string, StockPrice> = Object.fromEntries(
      symbols.map((s) => [s, snapshotToStockPrice(s, quotes[s])])
    );
    return holdings.map((h) => {
      const sym = String(h.symbol || '').trim().toUpperCase();
      const p = bySym[sym] || {} as Partial<StockPrice>;
      const q = Number(h.quantity || 0);
      const ac = h.average_cost != null ? Number(h.average_cost) : null;
      const quoteAvailable = p.quoteAvailable !== false && p.price != null;
      const price = quoteAvailable ? p.price ?? 0 : 0;
      const marketValue = quoteAvailable ? q * price : null;
      const costCurrency = h.currency ?? 'USD';
      const currency = p.currency ?? costCurrency;
      const basis = costBasis({ symbol: sym, average_cost: ac, quantity: q, currency, costCurrency });
      const plPct = marketValue != null && basis != null && basis > 0 ? ((marketValue - basis) / basis) * 100 : null;
      return {
        user_portfolio_id: h.user_portfolio_id,
        symbol: sym,
        quantity: q,
        average_cost: ac,
        currency,
        costCurrency,
        notes: h.notes ?? '',
        price,
        change: quoteAvailable ? p.change ?? 0 : 0,
        changePercent: quoteAvailable ? p.changePercent ?? 0 : 0,
        marketValue,
        quoteAvailable,
        unrealizedPlPercent: plPct,
        isPositive: quoteAvailable && plPct != null ? plPct >= 0 : true,
        session: p.session,
        places: p.places ?? quotePlaces(sym, {}),
      };
    });
  }, [holdings, symbols, quotes]);

  const hasRealHoldings = holdings.length > 0;
  const loading = holdingsLoading || (symbols.length > 0 && quotesLoading);

  const handleAdd = useCallback(
    async (payload: PortfolioHoldingPayload): Promise<boolean> => {
      try {
        await addPortfolioHolding(payload);
        queryClient.invalidateQueries({ queryKey: ['portfolioData'] });

        toast({
          title: t('dashboard:holdingToast.added'),
          description: t('dashboard:holdingToast.addedBody', { symbol: payload.symbol }),
        });
        return true;
      } catch (e: unknown) {
        const err = e as ApiError;
        console.error('Add portfolio holding failed:', err?.response?.status, err?.response?.data, err?.message);

        // A 422's detail is a list, not text; only a string can be shown or matched.
        const raw = err?.response?.data?.detail || err?.response?.data?.message;
        const msg = typeof raw === 'string' ? raw : '';

        if (msg.includes('NumericValueOutOfRange') || msg.includes('numeric overflow')) {
          toast({
            variant: 'destructive',
            title: t('dashboard:holdingToast.tooLarge'),
            description: t('dashboard:holdingToast.tooLargeBody'),
          });
        } else {
          toast({
            variant: 'destructive',
            title: t('dashboard:holdingToast.addFailed'),
            description: msg || t('dashboard:holdingToast.addFailedBody'),
          });
        }
        return false;
      }
    },
    [queryClient, toast, t]
  );

  const handleDelete = useCallback(
    (holdingId: string): DeleteConfirmConfig => {
      // Returns the confirm config so the caller can use a ConfirmDialog
      return {
        open: true,
        title: t('dashboard:holdingToast.removeTitle'),
        message: t('dashboard:holdingToast.removeBody'),
        onConfirm: async () => {
          try {
            await deletePortfolioHolding(holdingId);
            queryClient.invalidateQueries({ queryKey: ['portfolioData'] });
          } catch (e: unknown) {
            const err = e as ApiError;
            console.error('Delete portfolio holding failed:', err?.response?.status, err?.response?.data, err?.message);
            toast({
              variant: 'destructive',
              title: t('dashboard:holdingToast.removeFailed'),
              description: t('dashboard:holdingToast.removeFailedBody'),
            });
          }
        },
      };
    },
    [queryClient, toast, t]
  );

  const openEdit = useCallback((row: PortfolioRow | null) => {
    setEditRow(row);
    if (row) {
      setEditForm(openedForm(row));
    }
  }, [setEditForm]);

  /** `quantityUnreadable`, `costUnreadable`: the field holds text its browser reports as an empty value. */
  const handleUpdate = useCallback(async (
    { quantityUnreadable = false, costUnreadable = false }: { quantityUnreadable?: boolean; costUnreadable?: boolean } = {},
  ): Promise<void> => {
    if (!editRow?.user_portfolio_id) return;
    const q = Number(editForm.quantity);
    const ac = Number(editForm.averageCost);
    const errors: PortfolioEditErrors = {};
    if (!quantityUnreadable && !editForm.quantity.trim()) {
      errors.quantity = t('dashboard:addPortfolioDialog.alertQuantityMissing');
    } else if (!Number.isFinite(q) || q <= 0) {
      errors.quantity = t('dashboard:addPortfolioDialog.alertQuantityInvalid');
    }
    const costBlank = !costUnreadable && !editForm.averageCost.trim();
    // The server reads a missing cost as "unchanged", so a saved one cannot be cleared.
    if (costBlank && editRow.average_cost != null) {
      errors.averageCost = t('dashboard:addPortfolioDialog.alertAverageCostMissing');
    } else if (!costBlank && (!Number.isFinite(ac) || ac <= 0)) {
      errors.averageCost = t('dashboard:addPortfolioDialog.alertAverageCostInvalid');
    }
    setEditErrors(errors);
    if (errors.quantity || errors.averageCost) return;
    try {
      // Only what was edited: the server keeps a field left out, so a change
      // made elsewhere while the form was open stays. Emptied notes are sent.
      const opened = openedForm(editRow);
      const notes = editForm.notes.trim();
      const edits: PortfolioHoldingUpdatePayload = {
        ...(editForm.quantity !== opened.quantity && { quantity: q }),
        ...(!costBlank && editForm.averageCost !== opened.averageCost && { average_cost: ac }),
        ...(notes !== opened.notes.trim() && { notes }),
      };
      if (Object.keys(edits).length > 0) await updatePortfolioHolding(String(editRow.user_portfolio_id), edits);
      setEditRow(null);
      queryClient.invalidateQueries({ queryKey: ['portfolioData'] });
    } catch (e: unknown) {
      const err = e as ApiError;
      console.error('Update portfolio holding failed:', err?.response?.status, err?.response?.data, err?.message);

      const msg = err?.response?.data?.detail || err?.response?.data?.message || '';

      if (msg.includes('NumericValueOutOfRange')) {
        toast({
          variant: 'destructive',
          title: t('dashboard:holdingToast.tooLarge'),
          description: t('dashboard:holdingToast.tooLargeBody'),
        });
      } else {
        toast({
          variant: 'destructive',
          title: t('dashboard:holdingToast.updateFailed'),
          description: t('dashboard:holdingToast.updateFailedBody'),
        });
      }
    }
  }, [editRow, editForm, queryClient, toast, t]);

  return {
    rows,
    loading,
    // A failed refresh can leave usable holdings in the cache.
    loaded: membership.data !== undefined,
    hasRealHoldings,
    editRow,
    editForm,
    editErrors,
    setEditForm,
    openEdit,
    handleUpdate,
    handleAdd,
    handleDelete,
  };
}
