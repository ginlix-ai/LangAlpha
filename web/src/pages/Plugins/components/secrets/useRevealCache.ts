import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { UserVaultSecret } from '@/pages/ChatAgent/utils/api';
import { revealError } from './secretErrors';

export type RevealCache = ReturnType<typeof useRevealCache>;

interface Revealed {
  value: string;
  at: string;
}

/**
 * Revealed values, by key name, fetched on demand. A value is dropped when its
 * key leaves the list or is saved again, settled in render like the open
 * form, so the row never shows a value the vault no longer holds.
 */
export function useRevealCache(
  onReveal: (name: string) => Promise<string>,
  secrets: readonly UserVaultSecret[],
) {
  const { t } = useTranslation();
  // Each value with the write it was read under (`updated_at`).
  const [shown, setShown] = useState<Readonly<Record<string, Revealed>>>({});
  const [revealing, setRevealing] = useState<string | null>(null);
  // A failed reveal is said under its own row, and only the latest one.
  const [failure, setFailure] = useState<{ name: string; message: string } | null>(null);
  // Bumped by every invalidation; a reveal resolving under an older epoch
  // discards its value instead of caching it.
  const epoch = useRef(0);

  // A value goes once its secret is gone or saved again, from anywhere: an
  // import, another tab, a computer's request answered in the app.
  const written = new Map(secrets.map((s) => [s.name, s.updated_at]));
  if (Object.entries(shown).some(([name, r]) => written.get(name) !== r.at)) {
    setShown(Object.fromEntries(Object.entries(shown).filter(([name, r]) => written.get(name) === r.at)));
  }
  const revealed: Readonly<Record<string, string>> = Object.fromEntries(
    Object.entries(shown).map(([name, r]) => [name, r.value]),
  );

  function forget(name: string) {
    setShown((prev) => Object.fromEntries(Object.entries(prev).filter(([key]) => key !== name)));
  }

  async function toggle(name: string) {
    if (shown[name] !== undefined) {
      forget(name);
      return;
    }
    setRevealing(name);
    setFailure(null);
    const at = epoch.current;
    const write = written.get(name);
    try {
      const value = await onReveal(name);
      if (epoch.current === at && write !== undefined) {
        setShown((prev) => ({ ...prev, [name]: { value, at: write } }));
      }
    } catch (err) {
      setFailure({ name, message: revealError(err, t) });
    }
    setRevealing(null);
  }

  /**
   * The key's value changed or it was deleted. Forgetting alone is not
   * enough: a reveal already in flight would cache the old plaintext when it
   * resolves, under a name a recreated key may take.
   */
  function invalidate(name: string) {
    epoch.current += 1;
    forget(name);
  }

  return { revealed, revealing, failure, toggle, invalidate };
}
