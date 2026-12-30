import { createContext, useContext } from 'react';

/**
 * Whether a share shows inside the app's shell (`/shared/<code>`) rather than
 * on its public page, which has to bring its own brand, size and event feed.
 */
export const ShareInAppContext = createContext(false);

export const useShareInApp = (): boolean => useContext(ShareInAppContext);
