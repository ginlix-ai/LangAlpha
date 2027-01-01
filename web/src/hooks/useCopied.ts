import { useCallback, useEffect, useRef, useState } from 'react';

/** The "Copied" mark of a copy button, and what sets it: it holds for `ms` from
 *  the last copy. Set it once the write lands, since a write can be refused. */
export function useCopied(ms = 1500): [copied: boolean, mark: () => void] {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);
  const mark = useCallback(() => {
    setCopied(true);
    clearTimeout(timer.current);
    timer.current = setTimeout(() => setCopied(false), ms);
  }, [ms]);
  return [copied, mark];
}
