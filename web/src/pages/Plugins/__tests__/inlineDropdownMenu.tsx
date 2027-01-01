import type { ReactNode } from 'react';

/**
 * The Radix dropdown drawn inline, always open, since the real one needs the
 * portal and pointer machinery jsdom doesn't drive:
 * `vi.mock('@/components/ui/dropdown-menu', () => import('./inlineDropdownMenu'))`.
 */
interface ItemProps {
  children: ReactNode;
  onSelect?: (e?: { preventDefault: () => void }) => void;
  disabled?: boolean;
}

const itemProps = ({ children, onSelect, disabled }: ItemProps) => ({
  children,
  'aria-disabled': disabled ? ('true' as const) : undefined,
  onClick: () => { if (!disabled) onSelect?.({ preventDefault: () => {} }); },
});

const Plain = ({ children }: { children: ReactNode }) => <div>{children}</div>;

export const DropdownMenu = Plain;
export const DropdownMenuTrigger = ({ children }: { children: ReactNode }) => <>{children}</>;
export const DropdownMenuContent = ({ children }: { children: ReactNode }) => <div role="menu">{children}</div>;
export const DropdownMenuItem = (props: ItemProps) => <button role="menuitem" {...itemProps(props)} />;
export const DropdownMenuCheckboxItem = ({ checked, ...props }: ItemProps & { checked?: boolean }) => (
  <button role="menuitemcheckbox" aria-checked={checked} {...itemProps(props)} />
);
export const DropdownMenuLabel = Plain;
export const DropdownMenuSeparator = () => <hr />;
export const DropdownMenuSub = ({ children }: { children: ReactNode }) => <div data-testid="submenu">{children}</div>;
export const DropdownMenuSubTrigger = Plain;
export const DropdownMenuSubContent = Plain;
