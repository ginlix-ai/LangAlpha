import { useTranslation } from 'react-i18next';
import { ArrowLeft } from 'lucide-react';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '../../../components/ui/dialog';
import { Input } from '../../../components/ui/input';
import { FormCard } from './FormCard';
import { SymbolSearchCard } from './SymbolSearchCard';
import { useSymbolDialog } from '../hooks/useSymbolDialog';
import { asksHoldingCurrency, holdingCurrency, isCurrencyCode, typedCurrencyCode } from '@/lib/holdingCurrency';
import type { PortfolioHoldingPayload } from '../utils/portfolio';
import { isMinorUnitListingInMajor } from '../utils/portfolioSummary';

interface AddPortfolioHoldingDialogProps {
  open: boolean;
  onClose: () => void;
  onAdd: (payload: PortfolioHoldingPayload) => Promise<boolean>;
}

const emptyFields = { quantity: '', averageCost: '', accountName: '', notes: '', typedCurrency: '' };

function AddPortfolioHoldingDialog({ open, onClose, onAdd }: AddPortfolioHoldingDialogProps) {
  const { t } = useTranslation();
  const { draft, setDraft, search, back, close, submit, submitting, savePending } =
    useSymbolDialog(emptyFields, 100, onAdd, onClose);
  const asksCurrency = draft && asksHoldingCurrency(draft.stock);
  const listedCurrency = draft ? holdingCurrency(draft.stock) : undefined;
  const costCurrency = asksCurrency ? typedCurrencyCode(draft.typedCurrency) : listedCurrency;

  function handleAdd() {
    if (!draft) return;
    const { stock, quantity, averageCost, accountName, notes } = draft;

    // Validate required fields
    if (!quantity.trim()) {
      alert(t('dashboard:addPortfolioDialog.alertQuantityMissing'));
      return;
    }
    if (!averageCost.trim()) {
      alert(t('dashboard:addPortfolioDialog.alertAverageCostMissing'));
      return;
    }

    const quantityNum = Number(quantity);
    const averageCostNum = Number(averageCost);

    if (!Number.isFinite(quantityNum) || quantityNum <= 0) {
      alert(t('dashboard:addPortfolioDialog.alertQuantityInvalid'));
      return;
    }

    if (!Number.isFinite(averageCostNum) || averageCostNum <= 0) {
      alert(t('dashboard:addPortfolioDialog.alertAverageCostInvalid'));
      return;
    }

    if (asksCurrency && !isCurrencyCode(costCurrency)) {
      alert(t('dashboard:addPortfolioDialog.alertCurrencyMissing'));
      return;
    }

    void submit({
      symbol: stock.symbol,
      instrument_type: 'stock',
      exchange: stock.exchangeShortName || '',
      name: stock.name || '',
      quantity: quantityNum,
      average_cost: averageCostNum,
      currency: costCurrency,
      account_name: accountName.trim() || undefined,
      notes: notes.trim() || undefined,
      first_purchased_at: new Date().toISOString(),
    });
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && close()}>
      <DialogContent className="dash-form sm:max-w-md max-sm:min-h-[60dvh]">
        {!draft ? (
          <>
            <DialogHeader className="text-left">
              <DialogTitle className="title-font" style={{ color: 'var(--color-text-primary)' }}>
                {t('dashboard:addPortfolioDialog.titleSearch')}
              </DialogTitle>
            </DialogHeader>
            <SymbolSearchCard
              {...search}
              copy={{
                searching: t('dashboard:addPortfolioDialog.searching'),
                noResults: t('dashboard:addPortfolioDialog.noResults'),
                searchHint: t('dashboard:addPortfolioDialog.searchHint'),
                searchPlaceholder: t('dashboard:addPortfolioDialog.searchPlaceholder'),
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
                  aria-label={t('dashboard:addPortfolioDialog.back')}
                >
                  <ArrowLeft className="h-4 w-4" />
                </button>
                <DialogTitle className="title-font" style={{ color: 'var(--color-text-primary)' }}>
                  {t('dashboard:addPortfolioDialog.titleDetails')}
                </DialogTitle>
              </div>
            </DialogHeader>
            <fieldset disabled={submitting} className="min-w-0 space-y-5">
              <FormCard
                title={<span className="term-code">{draft.stock.symbol}</span>}
                symbol={draft.stock.symbol}
                sub={draft.stock.exchangeShortName || draft.stock.stockExchange}
              >
                {draft.stock.name && <div className="term-word dash-form-name">{draft.stock.name}</div>}

                <div className="grid grid-cols-2 gap-3">
                  <label className="block">
                    <span className="term-label dash-form-label">
                      {t('dashboard:addPortfolioDialog.quantityLabel')} <span className="dash-form-required">*</span>
                    </span>
                    <Input
                      type="number"
                      min="0"
                      step="any"
                      placeholder={t('dashboard:addPortfolioDialog.quantityPlaceholder')}
                      value={draft.quantity}
                      onChange={(e) => setDraft({ ...draft, quantity: e.target.value })}
                      className="dash-form-input dash-form-figure border"
                    />
                  </label>
                  <label className="block">
                    <span className="term-label dash-form-label">
                      {costCurrency
                        ? t('dashboard:addPortfolioDialog.averageCostIn', { currency: costCurrency })
                        : t('dashboard:addPortfolioDialog.averageCostLabel')}{' '}
                      <span className="dash-form-required">*</span>
                    </span>
                    <Input
                      type="number"
                      min="0"
                      step="any"
                      placeholder={
                        isMinorUnitListingInMajor(draft.stock.symbol, costCurrency)
                          ? t('dashboard:addPortfolioDialog.averageCostPlaceholderMinorUnit')
                          : t('dashboard:addPortfolioDialog.averageCostPlaceholder')
                      }
                      value={draft.averageCost}
                      onChange={(e) => setDraft({ ...draft, averageCost: e.target.value })}
                      className="dash-form-input dash-form-figure border"
                    />
                  </label>
                </div>

                {asksCurrency && (
                  <label className="block">
                    <span className="term-label dash-form-label">
                      {t('dashboard:addPortfolioDialog.currencyLabel')} <span className="dash-form-required">*</span>
                    </span>
                    <Input
                      placeholder={t('dashboard:addPortfolioDialog.currencyPlaceholder')}
                      maxLength={3}
                      value={draft.typedCurrency}
                      onChange={(e) => setDraft({ ...draft, typedCurrency: e.target.value })}
                      className="dash-form-input border"
                    />
                  </label>
                )}

                <label className="block">
                  <span className="term-label dash-form-label">{t('dashboard:addPortfolioDialog.accountNameLabel')}</span>
                  <Input
                    placeholder={t('dashboard:addPortfolioDialog.accountNamePlaceholder')}
                    value={draft.accountName}
                    onChange={(e) => setDraft({ ...draft, accountName: e.target.value })}
                    className="dash-form-input border"
                  />
                </label>

                <label className="block">
                  <span className="term-label dash-form-label">{t('dashboard:addPortfolioDialog.notesLabel')}</span>
                  <Input
                    placeholder={t('dashboard:addPortfolioDialog.notesPlaceholder')}
                    value={draft.notes}
                    onChange={(e) => setDraft({ ...draft, notes: e.target.value })}
                    className="dash-form-input border"
                  />
                </label>
              </FormCard>

              <button
                type="button"
                onClick={handleAdd}
                disabled={savePending}
                className="w-full px-4 py-3 rounded-xl text-sm font-semibold hover:opacity-90 transition-opacity disabled:opacity-60"
                style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
              >
                {t('dashboard:addPortfolioDialog.addButton')}
              </button>
            </fieldset>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

export default AddPortfolioHoldingDialog;
