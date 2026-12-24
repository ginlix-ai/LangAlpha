/**
 * A nav row's menu items are written once and drawn in either menu: its
 * options button's dropdown or its right-click menu. Radix ties an item to
 * its own menu's context, so each menu takes its own parts. The workspace
 * rows and the sidebar's bot rows both draw theirs so.
 */
import { ContextMenuItem, ContextMenuSeparator } from '@/components/ui/context-menu';
import { DropdownMenuItem, DropdownMenuSeparator } from '@/components/ui/dropdown-menu';

export const NAV_MENU_PARTS = {
  dropdown: { Item: DropdownMenuItem, Separator: DropdownMenuSeparator },
  context: { Item: ContextMenuItem, Separator: ContextMenuSeparator },
} as const;

export type NavMenu = keyof typeof NAV_MENU_PARTS;
