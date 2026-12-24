import { createContext, useContext, useEffect, type Dispatch, type RefObject, type SetStateAction } from 'react';

/** Takes the row a running turn ends on, where its live mark sits
 *  (TurnLiveMark), for a transcript whose jump pill carries the mark while
 *  that row is out of sight (useTurnEndBelowView). A transcript with no pill
 *  provides nothing, and the row goes untold. */
export const TurnEndContext = createContext<Dispatch<SetStateAction<HTMLElement | null>>>(() => {});

/** Tells the transcript that `ref`'s element is where its running turn ends,
 *  for as long as it is mounted. */
export function useTurnEndMark(ref: RefObject<HTMLElement | null>): void {
  const setTurnEnd = useContext(TurnEndContext);
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    setTurnEnd(el);
    // The next turn's mark may have taken over while this one closed.
    return () => setTurnEnd((current) => (current === el ? null : current));
  }, [setTurnEnd, ref]);
}
