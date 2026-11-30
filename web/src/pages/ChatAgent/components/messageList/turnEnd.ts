import { createContext, type Dispatch, type SetStateAction } from 'react';

/** Takes the row a running turn ends on, where its live mark sits
 *  (TurnLiveMark), for a transcript whose jump pill carries the mark while
 *  that row is out of sight (useTurnEndBelowView). A transcript with no pill
 *  provides nothing, and the row goes untold. */
export const TurnEndContext = createContext<Dispatch<SetStateAction<HTMLElement | null>>>(() => {});
