import { useRef, useState } from 'react';
import { useSymbolSearch } from '@/hooks/useSymbolSearch';
import type { StockSearchHit } from '@/lib/marketUtils';

/** Keep the draft above DialogContent, which swaps its children on a phone/desktop resize. */
export function useSymbolDialog<Fields, Payload>(
  initialFields: Fields,
  limit: number,
  onAdd: (payload: Payload) => Promise<boolean>,
  onClose: () => void,
) {
  type Draft = Fields & { stock: StockSearchHit };
  const [query, setQuery] = useState('');
  const [draft, setDraft] = useState<Draft | null>(null);
  const [pending, setPending] = useState<Draft[]>([]);
  const activeSave = useRef<Draft | null>(null);
  const saving = pending.find((item) => item.stock.symbol === draft?.stock.symbol);
  const { hits, loading } = useSymbolSearch(query, limit, { enabled: !draft });

  function back() {
    activeSave.current = null;
    setDraft(null);
  }

  function close() {
    back();
    setQuery('');
    onClose();
  }

  async function submit(payload: Payload) {
    if (!draft || saving || activeSave.current) return;
    activeSave.current = draft;
    setPending((items) => [...items, draft]);
    try {
      const saved = await onAdd(payload);
      if (saved && activeSave.current === draft) close();
    } finally {
      if (activeSave.current === draft) activeSave.current = null;
      setPending((items) => items.filter((item) => item !== draft));
    }
  }

  return {
    draft, setDraft, back, close, submit,
    // Back detaches the draft, but its request can still add shares. Allow
    // editing a new draft for that symbol without sending a second save.
    submitting: saving === draft,
    savePending: !!saving,
    search: {
      query, onQueryChange: setQuery, hits, loading,
      onSelect: (stock: StockSearchHit) => setDraft({ ...initialFields, stock }),
    },
  };
}
