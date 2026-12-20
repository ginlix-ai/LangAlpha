/**
 * The thread actions the nav panel holds, with their confirm and share
 * dialogs, for rows it draws through others: the Bots section leads the
 * panel's scroll as a node its host made, so it reaches them here rather
 * than through props.
 */
import { createContext, useContext } from 'react';
import type { ThreadTreeRowProps } from './navThreadRow';

export type NavThreadActions = Pick<
  ThreadTreeRowProps,
  'onArchiveThread' | 'onRenameThread' | 'onShareThread' | 'onDeleteThread'
>;

const NO_ACTIONS: NavThreadActions = {};

export const NavThreadActionsContext = createContext<NavThreadActions>(NO_ACTIONS);

export function useNavThreadActions(): NavThreadActions {
  return useContext(NavThreadActionsContext);
}
