import type { ReactNode } from 'react';
import { MoreHorizontal } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';

/** Render beside the clickable card so selecting a menu item never opens the workspace. */
export function CardMenu({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="absolute top-2.5 right-3 z-10 transition-opacity opacity-0 group-focus-within:opacity-100 group-hover:opacity-100 pointer-coarse:top-2 pointer-coarse:right-2 pointer-coarse:opacity-100 max-md:opacity-100">
      <DropdownMenu modal={false}>
        <DropdownMenuTrigger asChild>
          <button
            onPointerDown={(e) => e.stopPropagation()}
            onClick={(e) => e.stopPropagation()}
            className="h-7 w-7 rounded-md transition-colors flex items-center justify-center hover:bg-(--color-border-muted) pointer-coarse:h-8 pointer-coarse:w-8"
            style={{ color: 'var(--color-text-tertiary)' }}
            aria-label={label}
            data-testid="workspace-card-menu"
          >
            <MoreHorizontal className="h-4 w-4" />
          </button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" sideOffset={4}>
          {children}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}
