import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { refusalLine } from './rowParts';

/**
 * Saves a bot's settings row by row, and each row's own error. A row given
 * `onTaken` says a taken handle itself (`isTaken` reads one off the refusal).
 * Each save is answered on its own promise: a later save made meanwhile would
 * take over the mutation's per-call callbacks, and only the latest save of a
 * row may leave its error. `save` resolves whether it was saved.
 */
export function useRowSaves<P>(send: (patch: P) => Promise<unknown>, isTaken: (err: unknown) => boolean) {
  const { t } = useTranslation();
  const [rowErrors, setRowErrors] = useState<Readonly<Record<string, string>>>({});
  const setRowError = (row: string, message: string | null) => setRowErrors(({ [row]: _, ...rest }) => (
    message ? { ...rest, [row]: message } : rest
  ));
  const latest = useRef<Record<string, number>>({});
  const save = (row: string, patch: P, onTaken?: () => void): Promise<boolean> => {
    setRowError(row, null);
    const mine = (latest.current[row] ?? 0) + 1;
    latest.current[row] = mine;
    return send(patch).then(() => true, (err: unknown) => {
      // An older save's refusal says nothing of a row a newer save took over.
      if (latest.current[row] !== mine) return false;
      if (isTaken(err) && onTaken) onTaken();
      else setRowError(row, refusalLine(err, t));
      return false;
    });
  };
  const errorFor = (row: string) => rowErrors[row] ?? null;
  return { save, errorFor, setRowError };
}
