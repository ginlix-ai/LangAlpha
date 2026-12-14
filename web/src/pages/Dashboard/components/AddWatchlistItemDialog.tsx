import { useTranslation } from 'react-i18next';
import { ArrowLeft } from 'lucide-react';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '../../../components/ui/dialog';
import { Input } from '../../../components/ui/input';
import { TermKV } from '@/pages/ChatAgent/components/charts/TermCard';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { quoteKey, quoteQueryOptions, snapshotToStockPrice } from '@/lib/quotes';
import type { AddWatchlistItemPayload } from '../utils/watchlistItems';
import { FormCard } from './FormCard';
import { SymbolSearchCard } from './SymbolSearchCard';
import type { StockSearchHit } from '@/lib/marketUtils';
import { useSymbolDialog } from '../hooks/useSymbolDialog';
import { useLocale } from '@/hooks/useLocale';
import { formatMoney, quoteCurrency } from '@/lib/bars';

interface AddWatchlistItemDialogProps {
  open: boolean;
  onClose: () => void;
  onAdd: (payload: AddWatchlistItemPayload) => Promise<boolean>;
}

const emptyFields = { notes: '', priceAbove: '', priceBelow: '' };

function AddWatchlistItemDialog({ open, onClose, onAdd }: AddWatchlistItemDialogProps) {
  const { t } = useTranslation();
  const { draft, setDraft, search, back, close, submit, submitting, savePending } =
    useSymbolDialog(emptyFields, 50, onAdd, onClose);

  function handleAdd() {
    if (!draft) return;
    const { stock, notes, priceAbove, priceBelow } = draft;

    const priceAboveNum = priceAbove.trim() ? parseFloat(priceAbove) : null;
    const priceBelowNum = priceBelow.trim() ? parseFloat(priceBelow) : null;

    if (priceAboveNum != null && priceBelowNum != null && priceAboveNum <= priceBelowNum) {
      alert(t('dashboard:addWatchlistDialog.alertPriceAboveBelow'));
      return;
    }

    void submit({
      symbol: stock.symbol,
      instrument_type: 'stock',
      exchange: stock.exchangeShortName || '',
      name: stock.name || '',
      notes: notes.trim() || undefined,
      alert_settings: priceAboveNum != null || priceBelowNum != null
        ? {
            ...(priceAboveNum != null && { price_above: priceAboveNum }),
            ...(priceBelowNum != null && { price_below: priceBelowNum }),
          }
        : undefined,
    });
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && close()}>
      <DialogContent className="dash-form sm:max-w-md max-sm:min-h-[60dvh]">
        {!draft ? (
          <>
            <DialogHeader className="text-left">
              <DialogTitle className="title-font" style={{ color: 'var(--color-text-primary)' }}>
                {t('dashboard:addWatchlistDialog.titleSearch')}
              </DialogTitle>
            </DialogHeader>
            <SymbolSearchCard
              {...search}
              copy={{
                searching: t('dashboard:addWatchlistDialog.searching'),
                noResults: t('dashboard:addWatchlistDialog.noResults'),
                searchHint: t('dashboard:addWatchlistDialog.searchHint'),
                searchPlaceholder: t('dashboard:addWatchlistDialog.searchPlaceholder'),
              }}
            />
          </>
        ) : (
          <>
            <DialogHeader className="text-left">
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={back}
                  className="p-1.5 -ml-1 rounded-lg transition-colors hover:bg-(--color-bg-hover)"
                  style={{ color: 'var(--color-text-secondary)' }}
                  aria-label={t('dashboard:addWatchlistDialog.back')}
                >
                  <ArrowLeft className="h-4 w-4" />
                </button>
                <DialogTitle className="title-font" style={{ color: 'var(--color-text-primary)' }}>
                  {t('dashboard:addWatchlistDialog.titleDetails')}
                </DialogTitle>
              </div>
            </DialogHeader>
            <fieldset disabled={submitting} className="min-w-0 space-y-5">
              <FormCard
                title={<span className="term-code">{draft.stock.symbol}</span>}
                symbol={draft.stock.symbol}
                sub={draft.stock.exchangeShortName || draft.stock.stockExchange}
              >
                <div>
                  {draft.stock.name && <div className="term-word dash-form-name">{draft.stock.name}</div>}
                  <CurrentPrice stock={draft.stock} />
                </div>
                <label className="block">
                  <span className="term-label dash-form-label">{t('dashboard:addWatchlistDialog.notesLabel')}</span>
                  <Input
                    placeholder={t('dashboard:addWatchlistDialog.notesPlaceholder')}
                    value={draft.notes}
                    onChange={(e) => setDraft({ ...draft, notes: e.target.value })}
                    className="dash-form-input border"
                  />
                </label>
              </FormCard>

              <FormCard title={t('dashboard:addWatchlistDialog.priceAlertsLabel')}>
                <div className="grid grid-cols-2 gap-3">
                  <label className="block">
                    <span className="term-label dash-form-label">{t('dashboard:addWatchlistDialog.priceAboveLabel')}</span>
                    <Input
                      type="number"
                      step="0.01"
                      placeholder="200.00"
                      value={draft.priceAbove}
                      onChange={(e) => setDraft({ ...draft, priceAbove: e.target.value })}
                      className="dash-form-input dash-form-figure border"
                    />
                  </label>
                  <label className="block">
                    <span className="term-label dash-form-label">{t('dashboard:addWatchlistDialog.priceBelowLabel')}</span>
                    <Input
                      type="number"
                      step="0.01"
                      placeholder="150.00"
                      value={draft.priceBelow}
                      onChange={(e) => setDraft({ ...draft, priceBelow: e.target.value })}
                      className="dash-form-input dash-form-figure border"
                    />
                  </label>
                </div>
              </FormCard>

              <button
                type="button"
                onClick={handleAdd}
                disabled={savePending}
                className="w-full px-4 py-3 rounded-xl text-sm font-semibold hover:opacity-90 transition-opacity disabled:opacity-60"
                style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
              >
                {t('dashboard:addWatchlistDialog.addButton')}
              </button>
            </fieldset>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

function CurrentPrice({ stock }: { stock: StockSearchHit }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const client = useQueryClient();
  const quote = useQuery(quoteQueryOptions(client, quoteKey(stock.symbol)));
  // Keep the cached row for portfolio totals, but never present a failed refresh as current.
  const price = snapshotToStockPrice(stock.symbol, quote.data);
  const currency = quoteCurrency(price.currency || stock.currency, stock.symbol);
  const value = quote.isLoading ? (
    <span className="term-t3">...</span>
  ) : !quote.isError && price.quoteAvailable ? (
    <span className="term-code term-strong">{formatMoney(price.price, currency, locale)}</span>
  ) : (
    <span className="term-t3">{t('dashboard:addWatchlistDialog.priceNA')}</span>
  );
  return <TermKV cols={1} pairs={[[t('dashboard:addWatchlistDialog.currentPrice'), value]]} />;
}

export default AddWatchlistItemDialog;
